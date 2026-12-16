from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from flowbridge.config import parse_config
from flowbridge.pipeline import RunContext
from flowbridge.registry import load_builtins

load_builtins()

ROOT = Path(__file__).resolve().parents[1]
DEMO = ROOT / "examples" / "demo"


@pytest.fixture
def ctx(tmp_path: Path) -> RunContext:
    cfg = parse_config(
        {"name": "t", "source": {"type": "csv", "path": "x.csv"}, "sinks": [{"type": "console"}]},
        base_dir=tmp_path,
    )
    return RunContext(config=cfg)


class FakeResponse:
    def __init__(self, status: int = 200, payload: Any = None, headers: dict | None = None):
        self.status_code = status
        self._payload = payload
        self.headers = headers or {}
        self.text = "" if payload is None else str(payload)
        self.content = b"x" if payload is not None else b""

    def json(self) -> Any:
        if self._payload is None:
            raise ValueError("no json")
        return self._payload


class FakeSession:
    """Records every call and replays queued responses."""

    def __init__(self, responses: list[FakeResponse] | None = None):
        self.responses = list(responses or [])
        self.calls: list[dict[str, Any]] = []
        self.headers: dict[str, str] = {}
        self.auth = None

    def _next(self, **call: Any) -> FakeResponse:
        self.calls.append(call)
        return self.responses.pop(0) if self.responses else FakeResponse(200, {"ok": True})

    def request(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        return self._next(method=method, url=url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> FakeResponse:
        return self._next(method="POST", url=url, **kwargs)
