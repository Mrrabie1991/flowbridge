"""SQL connectors built on SQLAlchemy (SQLite, PostgreSQL, MySQL, SQL Server, ...)."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date, datetime
from typing import Any, Literal

from pydantic import Field, model_validator
from sqlalchemy import (
    Boolean,
    Column,
    Date,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    inspect,
    text,
    tuple_,
)
from sqlalchemy.engine import Engine

from flowbridge.connectors.base import Options, Record, Sink, Source, columns_of
from flowbridge.errors import ConnectorError
from flowbridge.registry import register_sink, register_source

_ENGINES: dict[str, Engine] = {}


def get_engine(url: str, base_dir: str | None = None) -> Engine:
    """Create (and cache) an engine. Relative SQLite paths follow the config file."""
    if url.startswith("sqlite:///") and not url.startswith("sqlite:////") and base_dir:
        from pathlib import Path

        rel = url.removeprefix("sqlite:///")
        if rel and rel != ":memory:":
            path = Path(base_dir) / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            url = f"sqlite:///{path}"
    if url not in _ENGINES:
        _ENGINES[url] = create_engine(url, future=True)
    return _ENGINES[url]


class SqlSourceOptions(Options):
    url: str
    query: str | None = None
    table: str | None = None
    params: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _one_of(self) -> SqlSourceOptions:
        if bool(self.query) == bool(self.table):
            raise ValueError("give exactly one of 'query' or 'table'")
        return self


@register_source("sql")
class SqlSource(Source):
    """Run a query (with bound ``:params``) or read a whole table."""

    Options = SqlSourceOptions

    def read(self) -> Iterator[Record]:
        engine = get_engine(self.opts.url, self.pipeline.base_dir if self.pipeline else None)
        if self.opts.table:
            table = Table(self.opts.table, MetaData(), autoload_with=engine)
            stmt: Any = table.select()
        else:
            stmt = text(self.opts.query or "")
        with engine.connect() as conn:
            result = conn.execute(stmt, self.opts.params if self.opts.query else {})
            for row in result.mappings():
                yield dict(row)


def _infer_type(values: list[Any]) -> Any:
    sample = [v for v in values if v is not None][:500]
    if not sample:
        return Text
    if all(isinstance(v, bool) for v in sample):
        return Boolean
    if all(isinstance(v, int) and not isinstance(v, bool) for v in sample):
        return Integer
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in sample):
        return Float
    if all(isinstance(v, datetime) for v in sample):
        return DateTime
    if all(isinstance(v, date) for v in sample):
        return Date
    longest = max(len(str(v)) for v in sample)
    return String(255) if longest <= 200 else Text


class SqlSinkOptions(Options):
    url: str
    table: str
    mode: Literal["append", "replace", "upsert"] = "append"
    key: list[str] | None = None
    create_table: bool = True
    chunk_size: int = Field(default=1000, ge=1)

    @model_validator(mode="before")
    @classmethod
    def _key_list(cls, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(data.get("key"), str):
            data = {**data, "key": [data["key"]]}
        return data

    @model_validator(mode="after")
    def _upsert_needs_key(self) -> SqlSinkOptions:
        if self.mode == "upsert" and not self.key:
            raise ValueError("mode 'upsert' needs a 'key' (column or list of columns)")
        return self


@register_sink("sql")
class SqlSink(Sink):
    """Write to a table.

    * ``append``  – insert all rows
    * ``replace`` – empty the table, then insert
    * ``upsert``  – delete rows whose ``key`` matches, then insert (portable
      across every database, done inside one transaction)
    """

    Options = SqlSinkOptions

    def _table(self, engine: Engine, records: list[Record]) -> Table:
        meta = MetaData()
        if inspect(engine).has_table(self.opts.table):
            return Table(self.opts.table, meta, autoload_with=engine)
        if not self.opts.create_table:
            raise ConnectorError(f"Table '{self.opts.table}' does not exist")
        cols = []
        keys = set(self.opts.key or [])
        for name in columns_of(records):
            col_type = _infer_type([r.get(name) for r in records])
            if name in keys and col_type is Text:
                col_type = String(255)
            cols.append(Column(name, col_type, primary_key=name in keys))
        table = Table(self.opts.table, meta, *cols)
        meta.create_all(engine)
        return table

    def write(self, records: list[Record]) -> int:
        engine = get_engine(self.opts.url, self.pipeline.base_dir if self.pipeline else None)
        if not records:
            return 0
        table = self._table(engine, records)
        known = set(table.columns.keys())
        missing = [c for c in columns_of(records) if c not in known]
        if missing:
            raise ConnectorError(
                f"Columns {missing} are not in table '{self.opts.table}'. "
                "Add them to the table or drop them with a 'select' step."
            )
        rows = [{c: r.get(c) for c in known} for r in records]
        if self.opts.mode == "upsert":
            # The last record for a key wins, as it would with a real UPSERT.
            by_key = {tuple(r[k] for k in self.opts.key or []): r for r in rows}
            rows = list(by_key.values())
        with engine.begin() as conn:
            if self.opts.mode == "replace":
                conn.execute(table.delete())
            elif self.opts.mode == "upsert":
                key_cols = [table.c[k] for k in self.opts.key or []]
                for i in range(0, len(rows), self.opts.chunk_size):
                    chunk = rows[i : i + self.opts.chunk_size]
                    if len(key_cols) == 1:
                        cond = key_cols[0].in_([r[key_cols[0].name] for r in chunk])
                    else:
                        cond = tuple_(*key_cols).in_(
                            [tuple(r[c.name] for c in key_cols) for r in chunk]
                        )
                    conn.execute(table.delete().where(cond))
            for i in range(0, len(rows), self.opts.chunk_size):
                conn.execute(table.insert(), rows[i : i + self.opts.chunk_size])
        return len(rows)
