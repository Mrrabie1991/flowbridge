import json
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path

import pytest
from conftest import DEMO, FakeResponse, FakeSession

from flowbridge.cli import main
from flowbridge.config import ScheduleConfig, load_config, parse_config
from flowbridge.errors import ConfigError
from flowbridge.pipeline import Pipeline
from flowbridge.reporting.notifiers import TelegramNotifier, WebhookNotifier, summary_lines
from flowbridge.reporting.report import notify, should_notify, write_reports
from flowbridge.scheduler import Scheduler, next_run, parse_interval


@pytest.fixture
def demo(tmp_path):
    """A private copy of the demo so tests never touch the real example output."""
    dst = tmp_path / "demo"
    shutil.copytree(DEMO, dst, ignore=shutil.ignore_patterns("output", ".env"))
    return dst


def test_demo_end_to_end(demo, monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    cfg = load_config(demo / "orders_pipeline.yml")
    pipe = Pipeline(cfg)
    result = pipe.run()
    assert result.status == "success", result.error
    assert result.records_read == 182
    assert result.rejects_total == 5
    assert result.records_written == {"reporting-db": 156, "accounting-csv": 156}
    reasons = " | ".join(result.reject_reasons)
    for expected in ("not a number", "not a date", "below minimum", "invalid email", "no match"):
        assert expected in reasons

    con = sqlite3.connect(demo / "output" / "shop.db")
    # Persian digits were parsed, duplicates collapsed to the latest version.
    assert con.execute("select quantity from orders where order_id='ORD-1051'").fetchone() == (3,)
    assert con.execute("select quantity from orders where order_id='ORD-1016'").fetchone() == (4,)
    assert con.execute("select count(*) from orders where note like '%TEST%'").fetchone() == (0,)

    # Re-running is idempotent thanks to upsert.
    Pipeline(cfg).run()
    assert con.execute("select count(*) from orders").fetchone() == (156,)

    files = write_reports(result, cfg, pipe.all_rejects)
    html = Path(files["html"]).read_text(encoding="utf-8")
    assert "shop-orders-sync" in html and "invalid email" in html
    assert json.loads(Path(files["json"]).read_text())["records_read"] == 182
    assert Path(files["rejects"]).read_text().count("\n") == 6

    summary = load_config(demo / "daily_summary.yml")
    res2 = Pipeline(summary).run()
    assert res2.ok and res2.records_written["excel"] > 0


def test_dry_run_writes_nothing(demo):
    res = Pipeline(load_config(demo / "orders_pipeline.yml")).run(dry_run=True)
    assert res.ok and res.records_written == {}
    assert all(s.status == "skipped" for s in res.steps if s.kind == "sink")
    assert not (demo / "output" / "shop.db").exists()


def _cfg(tmp_path, **extra):
    (tmp_path / "in.csv").write_text("id,v\n1,a\n2,b\n")
    data = {
        "name": "t",
        "source": {"type": "csv", "path": "in.csv"},
        "sinks": [{"type": "json", "path": "out.json"}],
        **extra,
    }
    return parse_config(data, base_dir=tmp_path)


def test_partial_failure_keeps_other_sinks(tmp_path):
    cfg = _cfg(
        tmp_path,
        sinks=[
            {"type": "json", "path": "ok.json"},
            {
                "type": "sql",
                "name": "broken",
                "url": "sqlite:///db.sqlite",
                "table": "t",
                "create_table": False,
            },
        ],
    )
    res = Pipeline(cfg).run()
    assert res.status == "partial"
    assert (tmp_path / "ok.json").exists()
    assert "broken" in res.error


def test_source_failure_is_reported(tmp_path):
    cfg = parse_config(
        {
            "name": "t",
            "source": {"type": "csv", "path": "missing.csv"},
            "sinks": [{"type": "console"}],
        },
        base_dir=tmp_path,
    )
    res = Pipeline(cfg).run()
    assert res.status == "failed" and "not found" in res.error


def test_fail_on_rejects(tmp_path):
    cfg = _cfg(tmp_path, fail_on_rejects=True, transforms=[{"cast": {"v": "int"}}])
    res = Pipeline(cfg).run()
    assert res.status == "failed" and res.rejects_total == 2


def test_unknown_component_fails_at_build(tmp_path):
    with pytest.raises(KeyError, match="Unknown transform"):
        Pipeline(_cfg(tmp_path, transforms=[{"explode": {}}]))
    with pytest.raises(ConfigError):
        Pipeline(_cfg(tmp_path, sinks=[{"type": "csv"}]))  # path missing


def test_report_pruning(tmp_path):
    cfg = _cfg(tmp_path, report={"keep_last": 2})
    for _ in range(4):
        res = Pipeline(cfg).run()
        res.run_id = datetime.now().strftime("%H%M%S%f")
        write_reports(res, cfg)
    assert len(list((tmp_path / "reports").glob("run-*.json"))) == 2
    assert (tmp_path / "reports" / "latest.html").exists()


# ------------------------------------------------------------- notifiers ----
def test_telegram_sends_message_and_report(tmp_path):
    cfg = _cfg(tmp_path)
    res = Pipeline(cfg).run()
    write_reports(res, cfg)
    s = FakeSession([FakeResponse(200, {"ok": True}), FakeResponse(200, {"ok": True})])
    TelegramNotifier({"bot_token": "123:ABC", "chat_id": 42}, session=s).send(res)
    assert s.calls[0]["url"].endswith("/bot123:ABC/sendMessage")
    assert "SUCCESS" in s.calls[0]["data"]["text"]
    assert s.calls[1]["url"].endswith("/sendDocument")


def test_telegram_skips_when_not_configured():
    s = FakeSession()
    assert TelegramNotifier({"bot_token": "", "chat_id": ""}, session=s).send(None) is False
    assert s.calls == []


def test_notify_never_raises(tmp_path):
    cfg = _cfg(
        tmp_path,
        report={"notify": [{"type": "webhook", "url": "http://127.0.0.1:9/x", "timeout": 0.5}]},
    )
    res = Pipeline(cfg).run()
    errors = notify(res, cfg)
    assert len(errors) == 1


def test_webhook_payload(tmp_path):
    res = Pipeline(_cfg(tmp_path)).run()
    s = FakeSession([FakeResponse(200, {})])
    WebhookNotifier(
        {"url": "https://hooks/x", "text_key": "content", "include_result": True}, session=s
    ).send(res)
    body = s.calls[0]["json"]
    assert "t: SUCCESS" in body["content"] and body["result"]["records_read"] == 2


def test_should_notify_modes(tmp_path):
    res = Pipeline(_cfg(tmp_path)).run()
    assert should_notify(res, "always") and not should_notify(res, "failure")
    assert not should_notify(res, "issues")
    res.rejects_total = 1
    assert should_notify(res, "issues")
    assert any("Rejected" in line for line in summary_lines(res))


# ------------------------------------------------------------- scheduler ----
def test_parse_interval():
    assert parse_interval("90s").total_seconds() == 90
    assert parse_interval("1h30m").total_seconds() == 5400
    for bad in ("", "5x", "m5", "0s"):
        with pytest.raises(ConfigError):
            parse_interval(bad)


def test_next_run_daily_times_and_weekdays():
    cfg = ScheduleConfig(at=["08:00", "20:00"], weekdays=["mon"])
    # 2026-12-16 is a Wednesday -> next Monday 08:00
    assert next_run(cfg, datetime(2026, 12, 16, 9, 0)) == datetime(2026, 12, 21, 8, 0)
    cfg = ScheduleConfig(at=["08:00", "20:00"])
    assert next_run(cfg, datetime(2026, 12, 16, 9, 0)) == datetime(2026, 12, 16, 20, 0)
    assert next_run(cfg, datetime(2026, 12, 16, 20, 0)) == datetime(2026, 12, 17, 8, 0)
    cfg = ScheduleConfig(every="15m")
    assert next_run(cfg, datetime(2026, 12, 16, 9, 0)) == datetime(2026, 12, 16, 9, 15)


def test_scheduler_loop_with_fake_clock():
    now = [datetime(2026, 12, 16, 9, 0)]

    def sleep(seconds):
        from datetime import timedelta

        now[0] += timedelta(seconds=seconds)

    calls = []

    def job():
        calls.append(now[0])
        if len(calls) == 2:
            raise RuntimeError("boom")  # must not stop the scheduler

    sched = Scheduler(
        ScheduleConfig(every="10m", max_runs=3),
        job,
        run_immediately=True,
        clock=lambda: now[0],
        sleep=sleep,
    )
    assert sched.start() == 3
    assert [c.strftime("%H:%M") for c in calls] == ["09:00", "09:10", "09:20"]


# ------------------------------------------------------------------- cli ----
def test_cli_commands(demo, tmp_path, capsys, monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    cfg = str(demo / "orders_pipeline.yml")
    assert main(["validate", cfg]) == 0
    assert "is valid" in capsys.readouterr().out
    assert main(["run", cfg, "--no-notify", "--report-dir", str(tmp_path / "r")]) == 0
    assert "SUCCESS" in capsys.readouterr().out
    assert main(["plugins"]) == 0
    assert "google_sheets" in capsys.readouterr().out
    starter = tmp_path / "new.yml"
    assert main(["init", str(starter)]) == 0
    assert main(["init", str(starter)]) == 2
    assert main(["validate", str(starter)]) == 0
    assert main(["validate", str(tmp_path / "missing.yml")]) == 2
    bad = tmp_path / "bad.yml"
    bad.write_text("name: x\nsource: {type: nosuch}\nsinks: [{type: console}]\n")
    assert main(["validate", str(bad)]) == 2
    assert "Unknown source" in capsys.readouterr().err
