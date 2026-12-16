"""File connectors: CSV, JSON / JSON Lines and Excel."""

from __future__ import annotations

import csv
import json
from collections.abc import Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from flowbridge.connectors.base import Options, Record, Sink, Source, columns_of
from flowbridge.errors import ConnectorError
from flowbridge.registry import register_sink, register_source

WriteMode = Literal["overwrite", "append"]


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _plain(value: Any) -> Any:
    """Make a value safe for CSV/Excel cells."""
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return _json_default(value)


def _require_file(path: Path) -> None:
    if not path.is_file():
        raise ConnectorError(f"File not found: {path}")


# --------------------------------------------------------------------------- #
# CSV
# --------------------------------------------------------------------------- #
class CsvSourceOptions(Options):
    path: str
    delimiter: str = ","
    encoding: str = "utf-8-sig"
    skip_blank_rows: bool = True
    empty_as_null: bool = True


@register_source("csv")
class CsvSource(Source):
    """Read a CSV file with a header row. Empty cells become ``None``."""

    Options = CsvSourceOptions

    def read(self) -> Iterator[Record]:
        path = self.path(self.opts.path)
        _require_file(path)
        with path.open(newline="", encoding=self.opts.encoding) as fh:
            for row in csv.DictReader(fh, delimiter=self.opts.delimiter):
                row.pop(None, None)  # type: ignore[call-overload] - extra cells
                if self.opts.skip_blank_rows and not any((v or "").strip() for v in row.values()):
                    continue
                if self.opts.empty_as_null:
                    row = {k: (None if v is None or v.strip() == "" else v) for k, v in row.items()}
                yield row


class CsvSinkOptions(Options):
    path: str
    delimiter: str = ","
    encoding: str = "utf-8"
    mode: WriteMode = "overwrite"
    columns: list[str] | None = None


@register_sink("csv")
class CsvSink(Sink):
    """Write records to CSV. ``mode: append`` keeps existing rows."""

    Options = CsvSinkOptions

    def write(self, records: list[Record]) -> int:
        path = self.path(self.opts.path)
        path.parent.mkdir(parents=True, exist_ok=True)
        columns = self.opts.columns or columns_of(records)
        append = self.opts.mode == "append" and path.is_file() and path.stat().st_size > 0
        if append:
            with path.open(newline="", encoding=self.opts.encoding) as fh:
                header = next(csv.reader(fh, delimiter=self.opts.delimiter), None)
            if header:
                columns = header
        with path.open("a" if append else "w", newline="", encoding=self.opts.encoding) as fh:
            writer = csv.DictWriter(
                fh, fieldnames=columns, delimiter=self.opts.delimiter, extrasaction="ignore"
            )
            if not append:
                writer.writeheader()
            for r in records:
                writer.writerow({k: _plain(v) for k, v in r.items()})
        return len(records)


# --------------------------------------------------------------------------- #
# JSON
# --------------------------------------------------------------------------- #
class JsonSourceOptions(Options):
    path: str
    records_path: str | None = None  # e.g. "data.items" for nested payloads
    encoding: str = "utf-8"


def dig(payload: Any, dotted: str | None) -> Any:
    """Follow ``a.b.0.c`` into nested dicts/lists."""
    if not dotted:
        return payload
    for part in dotted.split("."):
        if isinstance(payload, list) and part.isdigit():
            payload = payload[int(part)]
        elif isinstance(payload, dict):
            payload = payload.get(part)
        else:
            return None
    return payload


@register_source("json")
class JsonSource(Source):
    """Read a JSON array, a nested array (``records_path``) or JSON Lines."""

    Options = JsonSourceOptions

    def read(self) -> Iterator[Record]:
        path = self.path(self.opts.path)
        _require_file(path)
        text = path.read_text(encoding=self.opts.encoding)
        if path.suffix.lower() in {".jsonl", ".ndjson"}:
            for line in text.splitlines():
                if line.strip():
                    yield json.loads(line)
            return
        data = dig(json.loads(text), self.opts.records_path)
        if isinstance(data, dict):
            data = [data]
        if not isinstance(data, list):
            raise ConnectorError(f"Expected a list of records in {path}")
        yield from data


class JsonSinkOptions(Options):
    path: str
    lines: bool = False
    indent: int | None = 2
    encoding: str = "utf-8"


@register_sink("json")
class JsonSink(Sink):
    Options = JsonSinkOptions

    def write(self, records: list[Record]) -> int:
        path = self.path(self.opts.path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding=self.opts.encoding) as fh:
            if self.opts.lines:
                for r in records:
                    fh.write(json.dumps(r, default=_json_default, ensure_ascii=False) + "\n")
            else:
                json.dump(
                    records, fh, default=_json_default, ensure_ascii=False, indent=self.opts.indent
                )
        return len(records)


# --------------------------------------------------------------------------- #
# Excel
# --------------------------------------------------------------------------- #
class ExcelSourceOptions(Options):
    path: str
    sheet: str | int | None = None
    header_row: int = 1


@register_source("excel")
class ExcelSource(Source):
    """Read one sheet of an ``.xlsx`` workbook (first sheet by default)."""

    Options = ExcelSourceOptions

    def read(self) -> Iterator[Record]:
        from openpyxl import load_workbook

        path = self.path(self.opts.path)
        _require_file(path)
        wb = load_workbook(path, read_only=True, data_only=True)
        try:
            sheet = self.opts.sheet
            if sheet is None:
                ws = wb.worksheets[0]
            elif isinstance(sheet, int):
                ws = wb.worksheets[sheet]
            else:
                ws = wb[sheet]
            rows = ws.iter_rows(min_row=self.opts.header_row, values_only=True)
            header = next(rows, None)
            if header is None:
                return
            names = [
                str(h).strip() if h is not None else f"column_{i + 1}" for i, h in enumerate(header)
            ]
            for values in rows:
                if all(v is None or str(v).strip() == "" for v in values):
                    continue
                yield dict(zip(names, values, strict=False))
        finally:
            wb.close()


class ExcelSinkOptions(Options):
    path: str
    sheet: str = "data"
    mode: Literal["overwrite", "replace_sheet"] = "overwrite"
    autofit: bool = True
    freeze_header: bool = True


@register_sink("excel")
class ExcelSink(Sink):
    """Write a styled sheet. ``replace_sheet`` keeps other sheets in the workbook."""

    Options = ExcelSinkOptions

    def write(self, records: list[Record]) -> int:
        from openpyxl import Workbook, load_workbook
        from openpyxl.styles import Font, PatternFill

        path = self.path(self.opts.path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if self.opts.mode == "replace_sheet" and path.is_file():
            wb = load_workbook(path)
            if self.opts.sheet in wb.sheetnames:
                del wb[self.opts.sheet]
            ws = wb.create_sheet(self.opts.sheet)
        else:
            wb = Workbook()
            ws = wb.active
            ws.title = self.opts.sheet

        columns = columns_of(records)
        ws.append(columns)
        for cell in ws[1]:
            cell.font = Font(bold=True, color="FFFFFF")
            cell.fill = PatternFill("solid", fgColor="2F5597")
        for r in records:
            ws.append(
                [
                    v if isinstance(v, (date, datetime)) else _plain(v)
                    for v in (r.get(c) for c in columns)
                ]
            )
        if self.opts.freeze_header:
            ws.freeze_panes = "A2"
        if self.opts.autofit:
            for idx, col in enumerate(columns, start=1):
                width = max([len(str(col))] + [len(str(r.get(col) or "")) for r in records[:500]])
                ws.column_dimensions[ws.cell(row=1, column=idx).column_letter].width = min(
                    width + 2, 60
                )
        wb.save(path)
        return len(records)
