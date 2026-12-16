from datetime import date

import pytest

from flowbridge.errors import ConfigError, TransformError
from flowbridge.registry import TRANSFORMS


def run(name, options, records, ctx):
    return TRANSFORMS.get(name)(options)(records, ctx, name)


def test_rename_select_drop(ctx):
    rows = [{"a": 1, "b": 2, "c": 3}]
    assert run("rename", {"a": "x"}, rows, ctx) == [{"x": 1, "b": 2, "c": 3}]
    assert run("select", ["c", "a", "zz"], rows, ctx) == [{"c": 3, "a": 1, "zz": None}]
    assert run("drop", ["b"], rows, ctx) == [{"a": 1, "c": 3}]


def test_strip_collapses_whitespace_and_empties(ctx):
    rows = [{"a": "  hello   world ", "b": "   ", "n": 5}]
    assert run("strip", True, rows, ctx) == [{"a": "hello world", "b": None, "n": 5}]
    assert run("strip", ["b"], rows, ctx)[0]["a"] == "  hello   world "


def test_defaults_and_map_values(ctx):
    rows = [{"s": "PAID", "d": None}, {"s": "Unknown", "d": 5}]
    out = run("defaults", {"d": 0}, rows, ctx)
    assert [r["d"] for r in out] == [0, 5]
    out = run("map_values", {"s": {"paid": "P"}}, rows, ctx)
    assert [r["s"] for r in out] == ["P", "Unknown"]


def test_cast_types_and_rejects(ctx):
    rows = [
        {"i": "1,200", "f": "3.14159", "b": "yes", "d": "05/12/2026", "dt": "2026-12-01T10:00"},
        {"i": "۴۲", "f": None, "b": "0", "d": "2026-12-01", "dt": None},
        {"i": "abc", "f": "1", "b": "y", "d": "2026-12-01", "dt": None},
        {"i": "1.5", "f": "1", "b": "y", "d": "2026-12-01", "dt": None},
    ]
    out = run(
        "cast", {"i": "int", "f": "float:2", "b": "bool", "d": "date", "dt": "datetime"}, rows, ctx
    )
    assert out[0] == {"i": 1200, "f": 3.14, "b": True, "d": date(2026, 12, 5), "dt": out[0]["dt"]}
    assert out[0]["dt"].hour == 10
    assert out[1]["i"] == 42 and out[1]["b"] is False and out[1]["f"] is None
    assert len(out) == 2
    assert [r.reason.split(":")[0] for r in ctx.rejects] == ["i", "i"]


def test_cast_with_explicit_date_format(ctx):
    out = run("cast", {"d": "date:%d.%m.%Y"}, [{"d": "31.12.2026"}], ctx)
    assert out[0]["d"] == date(2026, 12, 31)


def test_cast_unknown_type():
    with pytest.raises(ConfigError, match="unknown type"):
        TRANSFORMS.get("cast")({"x": "money"})


def test_compute_chain_and_reject(ctx):
    rows = [{"q": 2, "p": 5.0}, {"q": "x", "p": 2.5}]
    out = run("compute", {"total": "q * p", "big": "total > 8"}, rows, ctx)
    assert out == [{"q": 2, "p": 5.0, "total": 10.0, "big": True}]
    assert len(ctx.rejects) == 1


def test_filter(ctx):
    rows = [{"n": 1}, {"n": 5}, {"n": None}]
    assert run("filter", "n > 2", rows, ctx) == [{"n": 5}]
    assert run("filter", {"where": "n is None"}, rows, ctx) == [{"n": None}]
    assert ctx.rejects == []


def test_validate_rules(ctx):
    rows = [
        {"id": "A1", "email": "a@b.co", "n": 5, "s": "x"},
        {"id": None, "email": "a@b.co", "n": 5, "s": "x"},
        {"id": "A2", "email": "bad", "n": 5, "s": "x"},
        {"id": "A3", "email": None, "n": 500, "s": "x"},
        {"id": "A4", "email": None, "n": 5, "s": "q"},
        {"id": "A1", "email": None, "n": 5, "s": "x"},
        {"id": "B5", "email": None, "n": 5, "s": "x"},
        {"id": "A6", "email": None, "n": 1, "s": "x"},
    ]
    out = run(
        "validate",
        {
            "id": {"required": True, "unique": True, "regex": "^A"},
            "email": {"email": True},
            "n": {"min": 1, "max": 100},
            "s": {"in": ["x"]},
            "_expr": ["n > 1"],
        },
        rows,
        ctx,
    )
    assert [r["id"] for r in out] == ["A1"]
    reasons = [r.reason for r in ctx.rejects]
    assert reasons == [
        "id: is required",
        "email: invalid email",
        "n: above maximum 100",
        "s: not an allowed value",
        "id: duplicate value",
        "id: does not match pattern",
        "rule failed: n > 1",
    ]


def test_validate_unknown_rule():
    with pytest.raises(ConfigError, match="unknown rule"):
        TRANSFORMS.get("validate")({"x": {"requird": True}})


def test_dedupe_first_last_and_report(ctx):
    rows = [{"k": 1, "v": "a"}, {"k": 2, "v": "b"}, {"k": 1, "v": "c"}]
    assert [r["v"] for r in run("dedupe", ["k"], rows, ctx)] == ["a", "b"]
    assert [r["v"] for r in run("dedupe", {"keys": ["k"], "keep": "last"}, rows, ctx)] == ["b", "c"]
    run("dedupe", {"keys": "k", "report": True}, rows, ctx)
    assert ctx.rejects[0].reason == "duplicate"
    assert len(run("dedupe", None, [{"a": 1}, {"a": 1}], ctx)) == 1


def test_join_left_inner_and_prefix(ctx):
    ctx.lookups["c"] = [{"cid": "C1", "name": "Ali", "city": "Tehran"}]
    rows = [{"customer": " c1 "}, {"customer": "C9"}]
    out = run("join", {"with": "c", "on": {"customer": "cid"}}, rows, ctx)
    assert out[0]["name"] == "Ali" and out[1]["name"] is None
    out = run(
        "join",
        {
            "with": "c",
            True: {"customer": "cid"},
            "how": "inner",
            "fields": ["city"],
            "prefix": "c_",
        },
        rows,
        ctx,
    )
    assert out == [{"customer": " c1 ", "c_city": "Tehran"}]
    assert "no match" in ctx.rejects[0].reason


def test_join_unknown_lookup(ctx):
    with pytest.raises(TransformError, match="no lookup"):
        run("join", {"with": "nope", "on": "id"}, [{"id": 1}], ctx)


def test_sort_and_limit(ctx):
    rows = [{"a": 2, "b": "x"}, {"a": None, "b": "y"}, {"a": 1, "b": "y"}, {"a": 3, "b": "x"}]
    assert [r["a"] for r in run("sort", ["a"], rows, ctx)] == [1, 2, 3, None]
    assert [r["a"] for r in run("sort", ["-a"], rows, ctx)] == [3, 2, 1, None]
    assert [(r["b"], r["a"]) for r in run("sort", ["b", "-a"], rows, ctx)] == [
        ("x", 3),
        ("x", 2),
        ("y", 1),
        ("y", None),
    ]
    assert run("limit", 1, rows, ctx) == rows[:1]


def test_aggregate(ctx):
    rows = [
        {"c": "T", "v": 10, "u": "a"},
        {"c": "T", "v": 5, "u": "b"},
        {"c": "M", "v": None, "u": "a"},
    ]
    out = run(
        "aggregate",
        {
            "group_by": ["c"],
            "metrics": {
                "n": "count()",
                "total": "sum(v)",
                "avg": "avg(v)",
                "hi": "max(v)",
                "users": "count_distinct(u)",
                "first_u": "first(u)",
            },
        },
        rows,
        ctx,
    )
    assert out == [
        {"c": "T", "n": 2, "total": 15, "avg": 7.5, "hi": 10, "users": 2, "first_u": "a"},
        {"c": "M", "n": 1, "total": None, "avg": None, "hi": None, "users": 1, "first_u": "a"},
    ]


def test_aggregate_bad_metric():
    with pytest.raises(ConfigError, match="bad metric"):
        TRANSFORMS.get("aggregate")({"metrics": {"x": "median(v)"}})


@pytest.mark.parametrize(
    "name, options",
    [
        ("rename", None),
        ("select", []),
        ("limit", -1),
        ("filter", 5),
        ("join", {"on": "x"}),
    ],
)
def test_bad_options_fail_fast(name, options):
    with pytest.raises(ConfigError):
        TRANSFORMS.get(name)(options)
