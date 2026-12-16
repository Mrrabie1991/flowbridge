"""REST API connectors with retries, auth and pagination."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from typing import Any, Literal

import requests
from pydantic import Field

from flowbridge.connectors.base import Options, Record, Sink, Source
from flowbridge.connectors.files import _json_default, dig
from flowbridge.errors import ConnectorError
from flowbridge.registry import register_sink, register_source

log = logging.getLogger("flowbridge.rest")

RETRY_STATUS = {429, 500, 502, 503, 504}


class AuthOptions(Options):
    type: Literal["bearer", "basic", "header", "query"] = "bearer"
    token: str | None = None
    username: str | None = None
    password: str | None = None
    name: str | None = None  # header or query parameter name
    value: str | None = None


class PaginationOptions(Options):
    """How to walk through pages.

    * ``page``   – increments ``page_param`` from ``start`` until a page is empty
    * ``offset`` – increments ``offset_param`` by ``size`` (``limit_param`` = size)
    * ``next``   – follow a URL found at ``next_path`` in the response body
    """

    type: Literal["page", "offset", "next"] = "page"
    page_param: str = "page"
    start: int = 1
    offset_param: str = "offset"
    limit_param: str = "limit"
    size: int = 100
    next_path: str = "next"
    max_pages: int = Field(default=1000, ge=1)


class HttpOptions(Options):
    url: str
    headers: dict[str, str] = Field(default_factory=dict)
    params: dict[str, Any] = Field(default_factory=dict)
    auth: AuthOptions | None = None
    timeout: float = 30.0
    retries: int = Field(default=3, ge=0, le=10)
    backoff: float = 1.0
    verify_ssl: bool = True


class HttpClient:
    """A thin wrapper around ``requests`` that adds auth, retries and backoff."""

    def __init__(self, opts: HttpOptions, session: requests.Session | None = None) -> None:
        self.opts = opts
        self.session = session or requests.Session()
        self.session.headers.update(opts.headers)
        auth = opts.auth
        self.extra_params: dict[str, Any] = {}
        if auth:
            if auth.type == "bearer":
                if not auth.token:
                    raise ConnectorError("auth.type=bearer needs auth.token")
                self.session.headers["Authorization"] = f"Bearer {auth.token}"
            elif auth.type == "basic":
                self.session.auth = (auth.username or "", auth.password or "")
            elif auth.type == "header":
                self.session.headers[auth.name or "X-API-Key"] = auth.value or ""
            elif auth.type == "query":
                self.extra_params[auth.name or "api_key"] = auth.value or ""

    def request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        params = {**self.extra_params, **(kwargs.pop("params", None) or {})}
        attempt = 0
        while True:
            try:
                resp = self.session.request(
                    method,
                    url,
                    params=params or None,
                    timeout=self.opts.timeout,
                    verify=self.opts.verify_ssl,
                    **kwargs,
                )
            except requests.RequestException as exc:
                if attempt >= self.opts.retries:
                    raise ConnectorError(f"{method} {url} failed: {exc}") from exc
                reason = str(exc)
            else:
                if resp.status_code not in RETRY_STATUS:
                    if resp.status_code >= 400:
                        raise ConnectorError(
                            f"{method} {url} returned HTTP {resp.status_code}: {resp.text[:200]}"
                        )
                    return resp
                if attempt >= self.opts.retries:
                    raise ConnectorError(
                        f"{method} {url} returned HTTP {resp.status_code} after "
                        f"{attempt + 1} attempts"
                    )
                reason = f"HTTP {resp.status_code}"
                retry_after = resp.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    time.sleep(min(int(retry_after), 60))
            delay = self.opts.backoff * (2**attempt)
            attempt += 1
            log.warning("%s %s: %s, retry %d in %.1fs", method, url, reason, attempt, delay)
            time.sleep(delay)


class RestSourceOptions(HttpOptions):
    method: Literal["GET", "POST"] = "GET"
    body: dict[str, Any] | None = None
    records_path: str | None = None
    pagination: PaginationOptions | None = None


@register_source("rest_api")
class RestApiSource(Source):
    """Read JSON records from an HTTP API, following pagination if configured."""

    Options = RestSourceOptions

    def __init__(self, options: dict[str, Any], pipeline: Any = None, session: Any = None) -> None:
        super().__init__(options, pipeline)
        self.client = HttpClient(self.opts, session)

    def _records(self, payload: Any) -> list[Record]:
        data = dig(payload, self.opts.records_path)
        if data is None:
            return []
        if isinstance(data, dict):
            return [data]
        if not isinstance(data, list):
            raise ConnectorError(
                f"records_path '{self.opts.records_path}' did not point to a list of records"
            )
        return data

    def _fetch(self, url: str, params: dict[str, Any]) -> Any:
        resp = self.client.request(self.opts.method, url, params=params, json=self.opts.body)
        try:
            return resp.json()
        except ValueError as exc:
            raise ConnectorError(f"{url} did not return JSON") from exc

    def read(self) -> Iterator[Record]:
        pg = self.opts.pagination
        params = dict(self.opts.params)
        if pg is None:
            yield from self._records(self._fetch(self.opts.url, params))
            return

        url: str | None = self.opts.url
        for i in range(pg.max_pages):
            if pg.type == "page":
                params[pg.page_param] = pg.start + i
            elif pg.type == "offset":
                params[pg.offset_param] = i * pg.size
                params[pg.limit_param] = pg.size
            assert url is not None
            payload = self._fetch(url, params)
            batch = self._records(payload)
            yield from batch
            if pg.type == "next":
                url = dig(payload, pg.next_path)
                params = {}
                if not url:
                    return
            elif not batch or (pg.type == "offset" and len(batch) < pg.size):
                return
        log.warning("Stopped after max_pages=%d", pg.max_pages)


class RestSinkOptions(HttpOptions):
    method: Literal["POST", "PUT", "PATCH"] = "POST"
    batch_size: int = Field(default=1, ge=1)
    wrap_key: str | None = None  # send {"<wrap_key>": [...]} instead of a bare list


@register_sink("rest_api")
class RestApiSink(Sink):
    """Send records to an HTTP endpoint, one per request or in batches."""

    Options = RestSinkOptions

    def __init__(self, options: dict[str, Any], pipeline: Any = None, session: Any = None) -> None:
        super().__init__(options, pipeline)
        self.client = HttpClient(self.opts, session)

    def write(self, records: list[Record]) -> int:
        import json

        size = self.opts.batch_size
        sent = 0
        for i in range(0, len(records), size):
            chunk = records[i : i + size]
            body: Any = chunk[0] if size == 1 else chunk
            if self.opts.wrap_key:
                body = {self.opts.wrap_key: body}
            self.client.request(
                self.opts.method,
                self.opts.url,
                params=self.opts.params,
                data=json.dumps(body, default=_json_default),
                headers={"Content-Type": "application/json"},
            )
            sent += len(chunk)
        return sent
