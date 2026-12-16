import json
from datetime import date

import pytest
from conftest import FakeResponse, FakeSession

from flowbridge.connectors.console import format_table
from flowbridge.connectors.files import (
    CsvSink,
    CsvSource,
    ExcelSink,
    ExcelSource,
    JsonSink,
    JsonSource,
)
from flowbridge.connectors.google_sheets import GoogleSheetsSink, GoogleSheetsSource
from flowbridge.connectors.rest_api import RestApiSink, RestApiSource
from flowbridge.connectors.sql import SqlSink, SqlSource
from flowbridge.errors import ConfigError, ConnectorError


# ----------------------------------------------------------------- files ----
def test_csv_roundtrip_and_append(tmp_path):
    p = tmp_path / "out" / "a.csv"
    CsvSink({"path": str(p)}).write([{"a": 1, "b": date(2026, 1, 2)}, {"a": 2, "c": "x"}])
    rows = list(CsvSource({"path": str(p)}).read())
    assert rows == [{"a": "1", "b": "2026-01-02", "c": None}, {"a": "2", "b": None, "c": "x"}]
    CsvSink({"path": str(p), "mode": "append"}).write([{"c": "y", "a": 3}])
    rows = list(CsvSource({"path": str(p)}).read())
    assert rows[-1] == {"a": "3", "b": None, "c": "y"}


def test_csv_skips_blank_rows_and_handles_bom(tmp_path):
    p = tmp_path / "a.csv"
    p.write_bytes("﻿id;name\n1;Ali\n;\n2; \n".encode())
    rows = list(CsvSource({"path": str(p), "delimiter": ";"}).read())
    assert rows == [{"id": "1", "name": "Ali"}, {"id": "2", "name": None}]


def test_missing_file(tmp_path):
    with pytest.raises(ConnectorError, match="not found"):
        list(CsvSource({"path": str(tmp_path / "nope.csv")}).read())


def test_unknown_option_is_a_config_error():
    with pytest.raises(ConfigError, match="pathh"):
        CsvSource({"pathh": "x"})


def test_json_formats(tmp_path):
    JsonSink({"path": str(tmp_path / "a.json")}).write([{"d": date(2026, 1, 1), "fa": "سلام"}])
    assert json.loads((tmp_path / "a.json").read_text()) == [{"d": "2026-01-01", "fa": "سلام"}]
    JsonSink({"path": str(tmp_path / "a.jsonl"), "lines": True}).write([{"x": 1}, {"x": 2}])
    assert list(JsonSource({"path": str(tmp_path / "a.jsonl")}).read()) == [{"x": 1}, {"x": 2}]
    (tmp_path / "n.json").write_text('{"data": {"items": [{"id": 1}]}}')
    src = JsonSource({"path": str(tmp_path / "n.json"), "records_path": "data.items"})
    assert list(src.read()) == [{"id": 1}]


def test_excel_roundtrip_and_replace_sheet(tmp_path):
    p = tmp_path / "book.xlsx"
    ExcelSink({"path": str(p), "sheet": "one"}).write([{"a": 1, "d": date(2026, 1, 1)}])
    ExcelSink({"path": str(p), "sheet": "two", "mode": "replace_sheet"}).write([{"b": "x"}])
    assert list(ExcelSource({"path": str(p), "sheet": "two"}).read()) == [{"b": "x"}]
    rows = list(ExcelSource({"path": str(p)}).read())
    assert rows[0]["a"] == 1 and rows[0]["d"].date() == date(2026, 1, 1)


# ------------------------------------------------------------------- sql ----
def test_sql_append_replace_upsert(tmp_path):
    url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    rows = [
        {"id": 1, "name": "a", "amount": 1.5, "ok": True, "d": date(2026, 1, 1)},
        {"id": 2, "name": "b", "amount": 2.0, "ok": False, "d": None},
    ]
    assert SqlSink({"url": url, "table": "t", "mode": "upsert", "key": "id"}).write(rows) == 2
    SqlSink({"url": url, "table": "t", "mode": "upsert", "key": ["id"]}).write(
        [
            {"id": 2, "name": "B", "amount": 3.0, "ok": True, "d": None},
            {"id": 3, "name": "c", "amount": 0.5, "ok": True, "d": None},
        ]
    )
    got = list(SqlSource({"url": url, "query": "SELECT id, name FROM t ORDER BY id"}).read())
    assert got == [{"id": 1, "name": "a"}, {"id": 2, "name": "B"}, {"id": 3, "name": "c"}]

    SqlSink({"url": url, "table": "t", "mode": "replace"}).write([rows[0]])
    got = list(SqlSource({"url": url, "table": "t"}).read())
    assert len(got) == 1 and got[0]["d"] == date(2026, 1, 1)

    q = {"url": url, "query": "SELECT * FROM t WHERE amount > :min", "params": {"min": 1}}
    assert len(list(SqlSource(q).read())) == 1


def test_sql_unknown_column_is_explained(tmp_path):
    url = f"sqlite:///{tmp_path / 'db.sqlite'}"
    SqlSink({"url": url, "table": "t"}).write([{"a": 1}])
    with pytest.raises(ConnectorError, match="not in table"):
        SqlSink({"url": url, "table": "t"}).write([{"a": 1, "extra": 2}])


def test_sql_option_validation():
    with pytest.raises(ConfigError, match="key"):
        SqlSink({"url": "sqlite://", "table": "t", "mode": "upsert"})
    with pytest.raises(ConfigError, match="exactly one"):
        SqlSource({"url": "sqlite://"})


# ------------------------------------------------------------------ rest ----
def test_rest_page_pagination_and_bearer():
    s = FakeSession(
        [
            FakeResponse(200, {"data": [{"id": 1}, {"id": 2}]}),
            FakeResponse(200, {"data": [{"id": 3}]}),
            FakeResponse(200, {"data": []}),
        ]
    )
    src = RestApiSource(
        {
            "url": "https://api.test/items",
            "records_path": "data",
            "auth": {"type": "bearer", "token": "T"},
            "pagination": {"type": "page"},
        },
        session=s,
    )
    assert [r["id"] for r in src.read()] == [1, 2, 3]
    assert s.headers["Authorization"] == "Bearer T"
    assert [c["params"]["page"] for c in s.calls] == [1, 2, 3]


def test_rest_offset_and_next_pagination():
    s = FakeSession([FakeResponse(200, [{"i": 1}, {"i": 2}]), FakeResponse(200, [{"i": 3}])])
    src = RestApiSource(
        {"url": "https://x", "pagination": {"type": "offset", "size": 2}}, session=s
    )
    assert len(list(src.read())) == 3
    assert [c["params"]["offset"] for c in s.calls] == [0, 2]

    s = FakeSession(
        [
            FakeResponse(200, {"results": [{"i": 1}], "next": "https://x?p=2"}),
            FakeResponse(200, {"results": [{"i": 2}], "next": None}),
        ]
    )
    src = RestApiSource(
        {"url": "https://x", "records_path": "results", "pagination": {"type": "next"}}, session=s
    )
    assert len(list(src.read())) == 2
    assert s.calls[1]["url"] == "https://x?p=2"


def test_rest_retries_then_succeeds(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda _: None)
    s = FakeSession(
        [
            FakeResponse(503, {}),
            FakeResponse(429, {}, {"Retry-After": "1"}),
            FakeResponse(200, [{"ok": 1}]),
        ]
    )
    src = RestApiSource({"url": "https://x", "retries": 3}, session=s)
    assert list(src.read()) == [{"ok": 1}]
    assert len(s.calls) == 3


def test_rest_gives_up_and_client_errors(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda _: None)
    s = FakeSession([FakeResponse(500, {})] * 3)
    with pytest.raises(ConnectorError, match="after 3 attempts"):
        list(RestApiSource({"url": "https://x", "retries": 2}, session=s).read())
    s = FakeSession([FakeResponse(404, {"e": 1})])
    with pytest.raises(ConnectorError, match="404"):
        list(RestApiSource({"url": "https://x"}, session=s).read())


def test_rest_sink_batches_and_query_auth():
    s = FakeSession()
    sink = RestApiSink(
        {
            "url": "https://x/in",
            "batch_size": 2,
            "wrap_key": "items",
            "auth": {"type": "query", "name": "key", "value": "K"},
        },
        session=s,
    )
    assert sink.write([{"a": 1}, {"a": 2}, {"a": 3}]) == 3
    assert len(s.calls) == 2
    assert json.loads(s.calls[0]["data"]) == {"items": [{"a": 1}, {"a": 2}]}
    assert s.calls[0]["params"]["key"] == "K"


# --------------------------------------------------------- google sheets ----
class FakeWorksheet:
    def __init__(self):
        self.rows = [["id", "name"], [1, "Ali"], [2, ""]]

    def get_all_records(self):
        h = self.rows[0]
        return [dict(zip(h, r, strict=False)) for r in self.rows[1:]]

    def clear(self):
        self.rows = []

    def update(self, values, start):
        self.rows = values

    def row_values(self, n):
        return self.rows[n - 1] if self.rows else []

    def append_row(self, row):
        self.rows.append(row)

    def append_rows(self, rows, value_input_option=None):
        self.rows.extend(rows)


class FakeClient:
    def __init__(self):
        self.ws = FakeWorksheet()

    def open_by_key(self, key):
        return self

    def open_by_url(self, url):
        return self

    def get_worksheet(self, i):
        return self.ws

    def worksheet(self, name):
        return self.ws


def test_google_sheets_read_write():
    client = FakeClient()
    src = GoogleSheetsSource({"spreadsheet": "abc"}, client=client)
    assert list(src.read()) == [{"id": 1, "name": "Ali"}, {"id": 2, "name": None}]
    sink = GoogleSheetsSink(
        {"spreadsheet": "https://docs.google.com/x", "worksheet": "S", "mode": "append"},
        client=client,
    )
    sink.write([{"name": "Sara", "id": 3}])
    assert client.ws.rows[-1] == [3, "Sara"]
    GoogleSheetsSink({"spreadsheet": "abc"}, client=client).write([{"x": None}])
    assert client.ws.rows == [["x"], [""]]


def test_console_table():
    text = format_table([{"a": 1, "b": "x" * 40}] * 3, limit=2, max_width=10)
    assert "… " in text or "…" in text
    assert "1 more" in text
    assert format_table([]) == "(no records)"


def test_rest_against_real_local_server():
    """End-to-end over real HTTP (no mocks) using a throwaway local server."""
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer

    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            page = int(self.path.split("page=")[-1]) if "page=" in self.path else 1
            body = json.dumps({"items": [{"id": page}] if page <= 2 else []}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):  # noqa: N802
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(201)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/api"
    try:
        src = RestApiSource({"url": url, "records_path": "items", "pagination": {"type": "page"}})
        rows = list(src.read())
        assert rows == [{"id": 1}, {"id": 2}]
        assert RestApiSink({"url": url, "batch_size": 10}).write(rows) == 2
        assert received == [[{"id": 1}, {"id": 2}]]
    finally:
        server.shutdown()
