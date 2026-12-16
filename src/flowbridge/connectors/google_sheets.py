"""Google Sheets connectors (``pip install flowbridge[gsheets]``).

Authentication uses a Google Cloud service account: share the spreadsheet
with the service account's e-mail, then point ``credentials`` at its JSON key
file (or put the path in ``GOOGLE_APPLICATION_CREDENTIALS``).
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any, Literal

from flowbridge.connectors.base import Options, Record, Sink, Source, columns_of
from flowbridge.connectors.files import _plain
from flowbridge.errors import ConnectorError
from flowbridge.registry import register_sink, register_source


class SheetOptions(Options):
    spreadsheet: str  # spreadsheet key or full URL
    worksheet: str | int = 0
    credentials: str | None = None


def open_worksheet(opts: SheetOptions, base_path: Any, client: Any = None) -> Any:
    if client is None:
        try:
            import gspread
        except ImportError as exc:  # pragma: no cover - depends on environment
            raise ConnectorError(
                "Google Sheets support needs gspread: pip install 'flowbridge[gsheets]'"
            ) from exc
        cred = opts.credentials or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        if not cred:
            raise ConnectorError("Set 'credentials' or GOOGLE_APPLICATION_CREDENTIALS")
        client = gspread.service_account(filename=str(base_path(cred)))
    key = opts.spreadsheet
    sh = client.open_by_url(key) if key.startswith("http") else client.open_by_key(key)
    ws = opts.worksheet
    return sh.get_worksheet(ws) if isinstance(ws, int) else sh.worksheet(ws)


@register_source("google_sheets")
class GoogleSheetsSource(Source):
    Options = SheetOptions

    def __init__(self, options: dict[str, Any], pipeline: Any = None, client: Any = None) -> None:
        super().__init__(options, pipeline)
        self.client = client

    def read(self) -> Iterator[Record]:
        ws = open_worksheet(self.opts, self.path, self.client)
        for row in ws.get_all_records():
            yield {k: (None if v == "" else v) for k, v in row.items()}


class SheetSinkOptions(SheetOptions):
    mode: Literal["replace", "append"] = "replace"


@register_sink("google_sheets")
class GoogleSheetsSink(Sink):
    """``replace`` clears the sheet and writes header + rows; ``append`` adds rows."""

    Options = SheetSinkOptions

    def __init__(self, options: dict[str, Any], pipeline: Any = None, client: Any = None) -> None:
        super().__init__(options, pipeline)
        self.client = client

    def write(self, records: list[Record]) -> int:
        ws = open_worksheet(self.opts, self.path, self.client)
        columns = columns_of(records)
        rows = [["" if r.get(c) is None else _plain(r.get(c)) for c in columns] for r in records]
        if self.opts.mode == "replace":
            ws.clear()
            ws.update([columns, *rows], "A1")
        else:
            existing = ws.row_values(1)
            if existing:
                rows = [
                    ["" if r.get(c) is None else _plain(r.get(c)) for c in existing]
                    for r in records
                ]
            else:
                ws.append_row(columns)
            ws.append_rows(rows, value_input_option="USER_ENTERED")
        return len(records)
