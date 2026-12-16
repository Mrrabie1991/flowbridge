import pytest

from flowbridge.config import load_config, load_env_file, parse_config, substitute_env
from flowbridge.errors import ConfigError

BASE = {
    "name": "p",
    "source": {"type": "csv", "path": "in.csv"},
    "sinks": [{"type": "csv", "path": "out.csv"}],
}


def test_short_and_long_step_forms():
    cfg = parse_config(
        {
            **BASE,
            "transforms": [
                {"rename": {"a": "b"}},
                {"type": "limit", "options": 5},
                {"name": "only paid", "filter": "status == 'paid'"},
                "strip",
            ],
        }
    )
    assert [s.type for s in cfg.transforms] == ["rename", "limit", "filter", "strip"]
    assert cfg.transforms[2].label == "only paid"
    assert cfg.transforms[1].options == 5


def test_connector_options_are_collected():
    cfg = parse_config(BASE)
    assert cfg.source.type == "csv"
    assert cfg.source.options == {"path": "in.csv"}


def test_step_with_two_keys_is_rejected():
    with pytest.raises(ConfigError, match="exactly one key"):
        parse_config({**BASE, "transforms": [{"rename": {}, "drop": []}]})


def test_missing_sinks_error_is_readable():
    with pytest.raises(ConfigError, match="sinks"):
        parse_config({"name": "p", "source": {"type": "csv"}})


def test_env_substitution_with_default(monkeypatch):
    monkeypatch.setenv("TOKEN", "abc")
    data = {"a": "${TOKEN}", "b": ["x-${MISSING:-def}"], "c": 3}
    assert substitute_env(data) == {"a": "abc", "b": ["x-def"], "c": 3}


def test_env_missing_without_default_fails(monkeypatch):
    monkeypatch.delenv("NOPE", raising=False)
    with pytest.raises(ConfigError, match="NOPE"):
        substitute_env("${NOPE}")


def test_env_file(tmp_path, monkeypatch):
    monkeypatch.delenv("FB_TEST_KEY", raising=False)
    (tmp_path / ".env").write_text("# comment\nexport FB_TEST_KEY='hello'\nBROKEN\n")
    assert load_env_file(tmp_path / ".env") == {"FB_TEST_KEY": "hello"}
    import os

    assert os.environ["FB_TEST_KEY"] == "hello"


def test_load_config_resolves_paths(tmp_path):
    (tmp_path / "p.yml").write_text(
        "name: x\nsource: {type: csv, path: data/a.csv}\nsinks: [{type: console}]\n"
    )
    cfg = load_config(tmp_path / "p.yml")
    assert cfg.resolve_path("data/a.csv") == tmp_path / "data" / "a.csv"


def test_load_config_yaml_error(tmp_path):
    (tmp_path / "bad.yml").write_text("name: [unclosed\n")
    with pytest.raises(ConfigError, match="YAML syntax"):
        load_config(tmp_path / "bad.yml")


def test_schedule_needs_exactly_one_mode():
    with pytest.raises(ConfigError, match="exactly one"):
        parse_config({**BASE, "schedule": {"every": "5m", "at": "08:00"}})
    cfg = parse_config({**BASE, "schedule": {"at": "08:00"}})
    assert cfg.schedule.at == ["08:00"]


def test_report_notify_on_validated():
    with pytest.raises(ConfigError, match="notify_on"):
        parse_config({**BASE, "report": {"notify_on": "sometimes"}})
