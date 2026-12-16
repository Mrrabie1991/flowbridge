"""A small, safe expression language for filters and computed fields.

Expressions look like Python but are evaluated by walking the AST with a strict
allow-list, so a config file can never run arbitrary code::

    amount > 0 and status in ['paid', 'shipped']
    round(quantity * unit_price * (1 - discount), 2)
    upper(strip(country)) if country else 'UNKNOWN'

Field names are bare identifiers. A field whose name is not a valid
identifier can be read with ``field('Order Date')``. Missing fields are
``None`` rather than an error, which keeps messy input data from crashing
a run.
"""

from __future__ import annotations

import ast
import math
import operator
import re
from collections.abc import Callable, Mapping
from datetime import date, datetime
from functools import lru_cache
from typing import Any

from flowbridge.errors import ExpressionError

_BIN_OPS: dict[type[ast.operator], Callable[[Any, Any], Any]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
_UNARY_OPS: dict[type[ast.unaryop], Callable[[Any], Any]] = {
    ast.Not: operator.not_,
    ast.USub: operator.neg,
    ast.UAdd: operator.pos,
}
_CMP_OPS: dict[type[ast.cmpop], Callable[[Any, Any], bool]] = {
    ast.Eq: operator.eq,
    ast.NotEq: operator.ne,
    ast.Lt: operator.lt,
    ast.LtE: operator.le,
    ast.Gt: operator.gt,
    ast.GtE: operator.ge,
    ast.In: lambda a, b: a in b,
    ast.NotIn: lambda a, b: a not in b,
    ast.Is: operator.is_,
    ast.IsNot: operator.is_not,
}


def _coalesce(*values: Any) -> Any:
    for v in values:
        if v is not None and v != "":
            return v
    return None


def _to_date(value: Any, fmt: str | None = None) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value).strip()
    return datetime.strptime(text, fmt).date() if fmt else date.fromisoformat(text[:10])


def _safe_str(fn: Callable[[str], Any]) -> Callable[[Any], Any]:
    def wrapper(value: Any) -> Any:
        return None if value is None else fn(str(value))

    return wrapper


FUNCTIONS: dict[str, Callable[..., Any]] = {
    # type conversion
    "int": int,
    "float": float,
    "str": str,
    "bool": bool,
    # numbers
    "abs": abs,
    "round": round,
    "min": min,
    "max": max,
    "floor": math.floor,
    "ceil": math.ceil,
    # strings
    "len": len,
    "lower": _safe_str(str.lower),
    "upper": _safe_str(str.upper),
    "strip": _safe_str(str.strip),
    "title": _safe_str(str.title),
    "replace": lambda s, old, new: None if s is None else str(s).replace(old, new),
    "contains": lambda s, sub: s is not None and str(sub).lower() in str(s).lower(),
    "startswith": lambda s, p: s is not None and str(s).startswith(p),
    "endswith": lambda s, p: s is not None and str(s).endswith(p),
    "matches": lambda s, pattern: s is not None and re.search(pattern, str(s)) is not None,
    "concat": lambda *parts: "".join("" if p is None else str(p) for p in parts),
    # nulls
    "coalesce": _coalesce,
    "is_null": lambda v: v is None or v == "",
    # dates
    "date": _to_date,
    "today": date.today,
    "now": datetime.now,
    "days_between": lambda a, b: (_to_date(b) - _to_date(a)).days,  # type: ignore[operator]
}


class _Evaluator:
    def __init__(self, row: Mapping[str, Any], extra: Mapping[str, Any] | None = None) -> None:
        self.row = row
        self.extra = extra or {}

    def eval(self, node: ast.AST) -> Any:
        method = getattr(self, f"_{type(node).__name__}", None)
        if method is None:
            raise ExpressionError(f"Unsupported syntax: {type(node).__name__}")
        return method(node)

    def _Expression(self, node: ast.Expression) -> Any:
        return self.eval(node.body)

    def _Constant(self, node: ast.Constant) -> Any:
        return node.value

    def _Name(self, node: ast.Name) -> Any:
        lowered = node.id.lower()
        if lowered in {"true", "false", "null", "none"}:
            return {"true": True, "false": False}.get(lowered)
        if node.id in self.extra:
            return self.extra[node.id]
        return self.row.get(node.id)

    def _List(self, node: ast.List) -> list[Any]:
        return [self.eval(e) for e in node.elts]

    def _Tuple(self, node: ast.Tuple) -> tuple[Any, ...]:
        return tuple(self.eval(e) for e in node.elts)

    def _BoolOp(self, node: ast.BoolOp) -> Any:
        if isinstance(node.op, ast.And):
            result: Any = True
            for value in node.values:
                result = self.eval(value)
                if not result:
                    return result
            return result
        result = False
        for value in node.values:
            result = self.eval(value)
            if result:
                return result
        return result

    def _BinOp(self, node: ast.BinOp) -> Any:
        op = _BIN_OPS.get(type(node.op))
        if op is None:
            raise ExpressionError(f"Operator not allowed: {type(node.op).__name__}")
        left, right = self.eval(node.left), self.eval(node.right)
        if left is None or right is None:
            return None
        if isinstance(node.op, ast.Pow) and abs(right) > 100:
            raise ExpressionError("Exponent too large")
        return op(left, right)

    def _UnaryOp(self, node: ast.UnaryOp) -> Any:
        operand = self.eval(node.operand)
        if operand is None and not isinstance(node.op, ast.Not):
            return None
        return _UNARY_OPS[type(node.op)](operand)

    def _Compare(self, node: ast.Compare) -> bool:
        left = self.eval(node.left)
        for op_node, comparator in zip(node.ops, node.comparators, strict=True):
            right = self.eval(comparator)
            op = _CMP_OPS[type(op_node)]
            try:
                ok = op(left, right)
            except TypeError:
                # Comparing None (or mixed types) with < or > is simply false.
                ok = False
            if not ok:
                return False
            left = right
        return True

    def _IfExp(self, node: ast.IfExp) -> Any:
        return self.eval(node.body) if self.eval(node.test) else self.eval(node.orelse)

    def _Call(self, node: ast.Call) -> Any:
        if not isinstance(node.func, ast.Name):
            raise ExpressionError("Only plain function calls are allowed, e.g. lower(name)")
        if node.keywords:
            raise ExpressionError("Keyword arguments are not supported in expressions")
        name = node.func.id
        args = [self.eval(a) for a in node.args]
        if name == "field":
            if len(args) != 1:
                raise ExpressionError("field() takes exactly one argument")
            return self.row.get(args[0])
        fn = FUNCTIONS.get(name)
        if fn is None:
            raise ExpressionError(
                f"Unknown function '{name}'. Available: field, {', '.join(sorted(FUNCTIONS))}"
            )
        return fn(*args)


@lru_cache(maxsize=512)
def compile_expression(source: str) -> ast.Expression:
    """Parse and validate an expression once; the result is cached."""
    if not isinstance(source, str) or not source.strip():
        raise ExpressionError("Expression must be a non-empty string")
    try:
        tree = ast.parse(source.strip(), mode="eval")
    except SyntaxError as exc:
        raise ExpressionError(f"Invalid expression {source!r}: {exc.msg}") from None
    for node in ast.walk(tree):
        if isinstance(node, (ast.Attribute, ast.Subscript, ast.Lambda, ast.NamedExpr)):
            raise ExpressionError(
                f"Unsupported syntax in {source!r}: {type(node).__name__} is not allowed"
            )
    return tree


def evaluate(source: str, row: Mapping[str, Any], extra: Mapping[str, Any] | None = None) -> Any:
    """Evaluate ``source`` against one record."""
    tree = compile_expression(source)
    try:
        return _Evaluator(row, extra).eval(tree)
    except ExpressionError:
        raise
    except Exception as exc:  # noqa: BLE001 - surface any runtime error with context
        raise ExpressionError(f"Error evaluating {source!r}: {exc}") from exc
