"""The built-in transform library.

Steps (YAML name → purpose):

=============  ==========================================================
rename         rename fields                ``{old: new}``
select         keep (and order) fields      ``[a, b, c]``
drop           remove fields                ``[a, b]``
strip          trim whitespace              ``true`` or ``[fields]``
defaults       fill empty values            ``{field: value}``
map_values     replace values               ``{field: {from: to}}``
cast           convert types                ``{field: int|float|bool|date:%d/%m/%Y}``
compute        add computed fields          ``{field: expression}``
filter         keep rows matching           ``expression``
validate       reject rows breaking rules   ``{field: {required, regex, min, ...}}``
dedupe         remove duplicates            ``{keys: [...], keep: first|last}``
join           enrich from a lookup         ``{with: name, on: key, fields: [...]}``
sort           order rows                   ``[field, -other]``
limit          keep first N rows            ``100``
aggregate      group and summarise          ``{group_by: [...], metrics: {...}}``
=============  ==========================================================
"""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from flowbridge.errors import ConfigError, TransformError
from flowbridge.expressions import compile_expression, evaluate
from flowbridge.registry import register_transform

Record = dict[str, Any]
StepFn = Callable[[list[Record], Any, str], list[Record]]


def _need(cond: bool, step: str, message: str) -> None:
    if not cond:
        raise ConfigError(f"Step '{step}': {message}")


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


# --------------------------------------------------------------------------- #
# Shape
# --------------------------------------------------------------------------- #
@register_transform("rename")
def rename(options: Any) -> StepFn:
    _need(isinstance(options, dict) and options, "rename", "expects a mapping {old: new}")

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        return [{options.get(k, k): v for k, v in r.items()} for r in records]

    return run


@register_transform("select")
def select(options: Any) -> StepFn:
    fields = _as_list(options)
    _need(bool(fields), "select", "expects a list of field names")

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        return [{f: r.get(f) for f in fields} for r in records]

    return run


@register_transform("drop")
def drop(options: Any) -> StepFn:
    fields = set(_as_list(options))
    _need(bool(fields), "drop", "expects a list of field names")

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        return [{k: v for k, v in r.items() if k not in fields} for r in records]

    return run


@register_transform("strip")
def strip(options: Any) -> StepFn:
    only = None if options in (None, True, "all") else set(_as_list(options))

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        out = []
        for r in records:
            new = {}
            for k, v in r.items():
                if isinstance(v, str) and (only is None or k in only):
                    v = re.sub(r"\s+", " ", v).strip() or None
                new[k] = v
            out.append(new)
        return out

    return run


@register_transform("defaults")
def defaults(options: Any) -> StepFn:
    _need(isinstance(options, dict) and options, "defaults", "expects {field: value}")

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        out = []
        for r in records:
            new = dict(r)
            for k, v in options.items():
                if new.get(k) in (None, ""):
                    new[k] = v
            out.append(new)
        return out

    return run


@register_transform("map_values")
def map_values(options: Any) -> StepFn:
    _need(isinstance(options, dict) and options, "map_values", "expects {field: {from: to}}")
    # Matching is case-insensitive for strings so "Paid", "PAID" and "paid" all map.
    tables = {
        f: {(str(k).lower() if isinstance(k, str) else k): v for k, v in m.items()}
        for f, m in options.items()
    }

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        out = []
        for r in records:
            new = dict(r)
            for f, table in tables.items():
                v = new.get(f)
                key = v.lower() if isinstance(v, str) else v
                if key in table:
                    new[f] = table[key]
            out.append(new)
        return out

    return run


# --------------------------------------------------------------------------- #
# Types
# --------------------------------------------------------------------------- #
_TRUE = {"true", "1", "yes", "y", "on", "t"}
_FALSE = {"false", "0", "no", "n", "off", "f"}
_DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%Y/%m/%d", "%d.%m.%Y", "%d-%m-%Y")


def _to_number(value: Any) -> Decimal:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return Decimal(str(value))
    text = str(value).strip().replace(",", "").replace("$", "").replace("€", "")
    text = text.replace("٬", "").translate(str.maketrans("۰۱۲۳۴۵۶۷۸۹٠١٢٣٤٥٦٧٨٩", "0123456789" * 2))
    try:
        return Decimal(text)
    except InvalidOperation:
        raise ValueError(f"not a number: {value!r}") from None


def _parse_date(value: Any, fmt: str | None, want_datetime: bool) -> date | datetime:
    if isinstance(value, datetime):
        return value if want_datetime else value.date()
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day) if want_datetime else value
    text = str(value).strip()
    formats = [fmt] if fmt else []
    if not fmt:
        try:
            parsed = datetime.fromisoformat(text)
            return parsed if want_datetime else parsed.date()
        except ValueError:
            formats = list(_DATE_FORMATS)
    for f in formats:
        try:
            parsed = datetime.strptime(text, f)
            return parsed if want_datetime else parsed.date()
        except ValueError:
            continue
    raise ValueError(f"not a date: {value!r}")


def make_caster(spec: str) -> Callable[[Any], Any]:
    """Build a converter from a spec like ``int``, ``float:2`` or ``date:%d/%m/%Y``."""
    kind, _, arg = spec.partition(":")
    kind = kind.strip().lower()
    if kind == "int":

        def cast_int(v: Any) -> int:
            n = _to_number(v)
            if n != n.to_integral_value():
                raise ValueError(f"not a whole number: {v!r}")
            return int(n)

        return cast_int
    if kind in {"float", "decimal", "number"}:
        places = int(arg) if arg else None
        return lambda v: (
            round(float(_to_number(v)), places) if places is not None else float(_to_number(v))
        )
    if kind in {"str", "string"}:
        return lambda v: str(v)
    if kind == "bool":

        def cast_bool(v: Any) -> bool:
            if isinstance(v, bool):
                return v
            s = str(v).strip().lower()
            if s in _TRUE:
                return True
            if s in _FALSE:
                return False
            raise ValueError(f"not a boolean: {v!r}")

        return cast_bool
    if kind in {"date", "datetime"}:
        fmt = arg or None
        return lambda v: _parse_date(v, fmt, kind == "datetime")
    raise ConfigError(f"Step 'cast': unknown type '{spec}'")


@register_transform("cast")
def cast(options: Any) -> StepFn:
    """Convert field types. A value that cannot be converted rejects the row."""
    _need(isinstance(options, dict) and options, "cast", "expects {field: type}")
    casters = {f: make_caster(str(t)) for f, t in options.items()}

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        out = []
        for r in records:
            new = dict(r)
            error = None
            for f, fn in casters.items():
                v = new.get(f)
                if v is None or v == "":
                    new[f] = None
                    continue
                try:
                    new[f] = fn(v)
                except (ValueError, TypeError) as exc:
                    error = f"{f}: {exc}"
                    break
            if error:
                ctx.reject(label, error, r)
            else:
                out.append(new)
        return out

    return run


# --------------------------------------------------------------------------- #
# Logic
# --------------------------------------------------------------------------- #
@register_transform("compute")
def compute(options: Any) -> StepFn:
    """Add or overwrite fields from expressions, in order (later ones see earlier ones)."""
    _need(isinstance(options, dict) and options, "compute", "expects {field: expression}")
    for expr in options.values():
        compile_expression(str(expr))

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        out = []
        for r in records:
            new = dict(r)
            try:
                for f, expr in options.items():
                    new[f] = evaluate(str(expr), new)
            except Exception as exc:  # noqa: BLE001
                ctx.reject(label, str(exc).split(": ", 1)[-1], r)
                continue
            out.append(new)
        return out

    return run


@register_transform("filter")
def filter_(options: Any) -> StepFn:
    """Keep rows where the expression is truthy. Dropped rows are not rejects."""
    expr = options.get("where") if isinstance(options, dict) else options
    _need(isinstance(expr, str), "filter", "expects an expression string")
    compile_expression(expr)

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        return [r for r in records if evaluate(expr, r)]

    return run


_EMAIL = r"^[^@\s]+@[^@\s]+\.[A-Za-z]{2,}$"
_KNOWN_RULES = {
    "required",
    "regex",
    "email",
    "min",
    "max",
    "in",
    "min_length",
    "max_length",
    "unique",
    "expr",
}


@register_transform("validate")
def validate(options: Any) -> StepFn:
    """Reject rows that break any rule. Every reject records which rule failed.

    Rules per field: ``required``, ``regex``, ``email``, ``min``, ``max``,
    ``in``, ``min_length``, ``max_length``, ``unique``; plus row-level
    ``_expr: [expressions]`` that must all be true.
    """
    _need(isinstance(options, dict) and options, "validate", "expects {field: {rule: value}}")
    row_rules = _as_list(options.get("_expr"))
    for e in row_rules:
        compile_expression(e)
    fields = {k: v for k, v in options.items() if k != "_expr"}
    for f, rules in fields.items():
        _need(isinstance(rules, dict), "validate", f"rules for '{f}' must be a mapping")
        unknown = set(rules) - _KNOWN_RULES
        _need(not unknown, "validate", f"unknown rule(s) for '{f}': {sorted(unknown)}")
    patterns = {f: re.compile(r["regex"]) for f, r in fields.items() if "regex" in r}

    def check(r: Record, seen: dict[str, set[Any]]) -> str | None:
        for f, rules in fields.items():
            v = r.get(f)
            empty = v is None or v == ""
            if empty:
                if rules.get("required"):
                    return f"{f}: is required"
                continue
            if f in patterns and not patterns[f].search(str(v)):
                return f"{f}: does not match pattern"
            if rules.get("email") and not re.match(_EMAIL, str(v)):
                return f"{f}: invalid email"
            try:
                if "min" in rules and v < rules["min"]:
                    return f"{f}: below minimum {rules['min']}"
                if "max" in rules and v > rules["max"]:
                    return f"{f}: above maximum {rules['max']}"
            except TypeError:
                return f"{f}: not comparable with min/max (cast it first)"
            if "in" in rules and v not in rules["in"]:
                return f"{f}: not an allowed value"
            if "min_length" in rules and len(str(v)) < rules["min_length"]:
                return f"{f}: shorter than {rules['min_length']}"
            if "max_length" in rules and len(str(v)) > rules["max_length"]:
                return f"{f}: longer than {rules['max_length']}"
            if rules.get("unique"):
                bucket = seen.setdefault(f, set())
                if v in bucket:
                    return f"{f}: duplicate value"
                bucket.add(v)
        for e in row_rules:
            if not evaluate(e, r):
                return f"rule failed: {e}"
        return None

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        seen: dict[str, set[Any]] = {}
        out = []
        for r in records:
            problem = check(r, seen)
            if problem:
                ctx.reject(label, problem, r)
            else:
                out.append(r)
        return out

    return run


@register_transform("dedupe")
def dedupe(options: Any) -> StepFn:
    if isinstance(options, (list, str)):
        options = {"keys": options}
    options = options or {}
    keys = _as_list(options.get("keys"))
    keep = options.get("keep", "first")
    _need(keep in {"first", "last"}, "dedupe", "keep must be 'first' or 'last'")
    report = bool(options.get("report", False))

    def key_of(r: Record) -> Any:
        if keys:
            return tuple(r.get(k) for k in keys)
        return tuple(sorted((k, repr(v)) for k, v in r.items()))

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        chosen: dict[Any, int] = {}
        for i, r in enumerate(records):
            k = key_of(r)
            if keep == "last" or k not in chosen:
                chosen[k] = i
        winners = set(chosen.values())
        if report:
            for i, r in enumerate(records):
                if i not in winners:
                    ctx.reject(label, "duplicate", r)
        return [r for i, r in enumerate(records) if i in winners]

    return run


@register_transform("join")
def join(options: Any) -> StepFn:
    """Enrich rows with fields from a lookup source (a left join by default).

    ``on`` may be a field name shared by both sides, or ``{left: right}``.
    ``how: inner`` rejects rows that have no match.
    """
    _need(isinstance(options, dict), "join", "expects a mapping")
    name = options.get("with")
    _need(bool(name), "join", "needs 'with: <lookup name>'")
    # YAML 1.1 reads a bare `on:` key as the boolean True, so accept both.
    on = options.get("on", options.get(True))
    _need(bool(on), "join", "needs 'on'")
    left_key, right_key = next(iter(on.items())) if isinstance(on, dict) else (on, on)
    fields = _as_list(options.get("fields"))
    prefix = options.get("prefix", "")
    how = options.get("how", "left")
    _need(how in {"left", "inner"}, "join", "how must be 'left' or 'inner'")

    def norm(v: Any) -> Any:
        return str(v).strip().lower() if v is not None else None

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        if name not in ctx.lookups:
            raise TransformError(f"join: no lookup named '{name}' (define it under 'lookups')")
        index = {norm(row.get(right_key)): row for row in ctx.lookups[name]}
        take = fields or [
            k for k in (ctx.lookups[name][0] if ctx.lookups[name] else {}) if k != right_key
        ]
        out = []
        for r in records:
            match = index.get(norm(r.get(left_key)))
            if match is None and how == "inner":
                ctx.reject(label, f"no match in '{name}' for {left_key}={r.get(left_key)!r}", r)
                continue
            new = dict(r)
            for f in take:
                new[f"{prefix}{f}"] = match.get(f) if match else None
            out.append(new)
        return out

    return run


@register_transform("sort")
def sort(options: Any) -> StepFn:
    keys = _as_list(options)
    _need(bool(keys), "sort", "expects a list of fields (prefix '-' for descending)")

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        out = list(records)
        for key in reversed(keys):
            desc = key.startswith("-")
            f = key.lstrip("-")
            # None always sorts last, whatever the direction.
            present = [r for r in out if r.get(f) is not None]
            missing = [r for r in out if r.get(f) is None]
            present.sort(key=lambda r, f=f: r[f], reverse=desc)
            out = present + missing
        return out

    return run


@register_transform("limit")
def limit(options: Any) -> StepFn:
    _need(isinstance(options, int) and options >= 0, "limit", "expects a non-negative integer")

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        return records[:options]

    return run


_METRIC = re.compile(
    r"^\s*(sum|avg|min|max|count|count_distinct|first|last)\s*\(\s*([^)]*)\s*\)\s*$"
)


@register_transform("aggregate")
def aggregate(options: Any) -> StepFn:
    """Group rows and compute metrics like ``sum(total)``, ``count()``, ``avg(price)``."""
    _need(isinstance(options, dict), "aggregate", "expects {group_by, metrics}")
    group_by = _as_list(options.get("group_by"))
    metrics = options.get("metrics") or {}
    _need(bool(metrics), "aggregate", "needs at least one metric")
    parsed = {}
    for out_name, spec in metrics.items():
        m = _METRIC.match(str(spec))
        _need(bool(m), "aggregate", f"bad metric {spec!r}; use e.g. sum(field) or count()")
        parsed[out_name] = (m.group(1), m.group(2).strip())  # type: ignore[union-attr]

    def run(records: list[Record], ctx: Any, label: str) -> list[Record]:
        groups: dict[tuple[Any, ...], list[Record]] = {}
        for r in records:
            groups.setdefault(tuple(r.get(g) for g in group_by), []).append(r)
        out = []
        for key, rows in groups.items():
            row = dict(zip(group_by, key, strict=True))
            for out_name, (fn, field) in parsed.items():
                values = [r.get(field) for r in rows if r.get(field) is not None] if field else rows
                if fn == "count":
                    row[out_name] = len(values)
                elif fn == "count_distinct":
                    row[out_name] = len({repr(v) for v in values})
                elif not values:
                    row[out_name] = None
                elif fn == "sum":
                    row[out_name] = round(sum(values), 6)
                elif fn == "avg":
                    row[out_name] = round(sum(values) / len(values), 6)
                elif fn == "min":
                    row[out_name] = min(values)
                elif fn == "max":
                    row[out_name] = max(values)
                elif fn == "first":
                    row[out_name] = values[0]
                elif fn == "last":
                    row[out_name] = values[-1]
            out.append(row)
        return out

    return run
