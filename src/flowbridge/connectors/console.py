"""A sink that prints a table to the terminal: handy while building a pipeline."""

from __future__ import annotations

from flowbridge.connectors.base import Options, Record, Sink, columns_of
from flowbridge.registry import register_sink


class ConsoleOptions(Options):
    limit: int = 20
    max_width: int = 24


def format_table(records: list[Record], limit: int = 20, max_width: int = 24) -> str:
    rows = records[:limit]
    cols = columns_of(rows)
    if not cols:
        return "(no records)"

    def cell(v: object) -> str:
        s = "" if v is None else str(v)
        return s if len(s) <= max_width else s[: max_width - 1] + "…"

    widths = {c: max(len(c), *(len(cell(r.get(c))) for r in rows)) for c in cols}
    line = "+".join("-" * (widths[c] + 2) for c in cols)
    out = [line, "|".join(f" {c.ljust(widths[c])} " for c in cols), line]
    out += ["|".join(f" {cell(r.get(c)).ljust(widths[c])} " for c in cols) for r in rows]
    out.append(line)
    if len(records) > limit:
        out.append(f"... {len(records) - limit} more")
    return "\n".join(out)


@register_sink("console")
class ConsoleSink(Sink):
    Options = ConsoleOptions

    def write(self, records: list[Record]) -> int:
        print(format_table(records, self.opts.limit, self.opts.max_width))
        return len(records)
