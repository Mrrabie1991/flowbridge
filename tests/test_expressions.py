from datetime import date

import pytest

from flowbridge.errors import ExpressionError
from flowbridge.expressions import evaluate

ROW = {
    "amount": 10,
    "qty": 3,
    "status": "Paid",
    "name": "  ali  ",
    "empty": None,
    "Order Date": "2026-12-01",
}


@pytest.mark.parametrize(
    "expr, expected",
    [
        ("amount * qty", 30),
        ("amount > 5 and qty < 5", True),
        ("lower(status) in ['paid', 'shipped']", True),
        ("upper(strip(name))", "ALI"),
        ("coalesce(empty, 'n/a')", "n/a"),
        ("empty is None", True),
        ("amount + empty", None),
        ("'big' if amount >= 10 else 'small'", "big"),
        ("field('Order Date')", "2026-12-01"),
        ("date(field('Order Date'))", date(2026, 12, 1)),
        ("missing_field", None),
        ("empty > 3", False),
        ("contains(status, 'AI')", True),
        ("round(amount / qty, 2)", 3.33),
        ("concat(status, '-', qty)", "Paid-3"),
        ("matches(status, '^P')", True),
        ("not empty", True),
        ("true and not false", True),
        ("days_between('2026-12-01', '2026-12-11')", 10),
    ],
)
def test_evaluate(expr, expected):
    assert evaluate(expr, ROW) == expected


@pytest.mark.parametrize(
    "expr",
    [
        "__import__('os')",
        "amount.__class__",
        "ROW['x']",
        "(lambda: 1)()",
        "open('/etc/passwd')",
        "2 ** 1000",
        "[x for x in [1]]",
    ],
)
def test_unsafe_expressions_are_blocked(expr):
    with pytest.raises(ExpressionError):
        evaluate(expr, ROW)


def test_syntax_error_message():
    with pytest.raises(ExpressionError, match="Invalid expression"):
        evaluate("amount >", ROW)
