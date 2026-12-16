"""Write the run report files and send notifications."""

from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any

from jinja2 import Environment, PackageLoader, select_autoescape

from flowbridge.config import PipelineConfig
from flowbridge.connectors.files import _json_default, _plain
from flowbridge.pipeline import Reject, RunResult
from flowbridge.registry import NOTIFIERS, load_builtins

log = logging.getLogger("flowbridge.report")

_env = Environment(
    loader=PackageLoader("flowbridge.reporting", "templates"),
    autoescape=select_autoescape(["html", "j2"]),
    trim_blocks=True,
    lstrip_blocks=True,
)
_env.filters["num"] = lambda v: f"{v:,}" if isinstance(v, int) else v


def render_html(result: RunResult, description: str = "") -> str:
    max_step = max(
        [s.records_in for s in result.steps] + [s.records_out for s in result.steps] + [1]
    )
    return _env.get_template("report.html.j2").render(
        r=result, description=description, max_step=max_step
    )


def _write_rejects(path: Path, rejects: list[Reject]) -> None:
    fields: dict[str, None] = {}
    for rj in rejects:
        for k in rj.record:
            fields.setdefault(k, None)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["_step", "_reason", *fields])
        for rj in rejects:
            writer.writerow([rj.step, rj.reason, *(_plain(rj.record.get(k)) for k in fields)])


def _prune(folder: Path, keep: int) -> None:
    runs = sorted(folder.glob("run-*.json"))
    for old in runs[:-keep]:
        stem = old.stem
        for f in folder.glob(f"{stem}*"):
            f.unlink(missing_ok=True)


def write_reports(
    result: RunResult,
    config: PipelineConfig,
    all_rejects: list[Reject] | None = None,
    output_dir: str | Path | None = None,
) -> dict[str, str]:
    """Write HTML / JSON / rejects files, update ``latest.html`` and return their paths."""
    rc = config.report
    folder = Path(output_dir) if output_dir else config.resolve_path(rc.output_dir)
    folder.mkdir(parents=True, exist_ok=True)
    stem = f"run-{result.run_id}"
    rejects = all_rejects if all_rejects is not None else result.rejects_sample

    if rc.rejects_file and rejects:
        p = folder / f"{stem}-rejects.csv"
        _write_rejects(p, rejects)
        result.artifacts["rejects"] = str(p)
    if rc.html:
        html = render_html(result, config.description)
        p = folder / f"{stem}.html"
        p.write_text(html, encoding="utf-8")
        (folder / "latest.html").write_text(html, encoding="utf-8")
        result.artifacts["html"] = str(p)
    if rc.json_report:
        p = folder / f"{stem}.json"
        result.artifacts["json"] = str(p)
        p.write_text(
            json.dumps(result.to_dict(), default=_json_default, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    if rc.keep_last:
        _prune(folder, rc.keep_last)
    return dict(result.artifacts)


def should_notify(result: RunResult, notify_on: str) -> bool:
    if notify_on == "always":
        return True
    if notify_on == "failure":
        return result.status != "success"
    return result.has_issues  # "issues"


def notify(result: RunResult, config: PipelineConfig, **kwargs: Any) -> list[str]:
    """Send the summary to every configured notifier. Returns errors (never raises)."""
    load_builtins()
    errors = []
    if not should_notify(result, config.report.notify_on):
        return errors
    for n in config.report.notify:
        try:
            notifier = NOTIFIERS.get(n.type)(n.options, config, **kwargs)
            if notifier.send(result) is not False:
                log.info("Notification sent via %s", n.label)
        except Exception as exc:  # noqa: BLE001 - a notifier must never break a run
            log.error("Notifier %s failed: %s", n.label, exc)
            errors.append(f"{n.label}: {exc}")
    return errors
