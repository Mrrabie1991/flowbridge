"""Command-line interface.

    flowbridge run pipeline.yml [--dry-run] [--report-dir DIR]
    flowbridge validate pipeline.yml
    flowbridge schedule pipeline.yml [--now]
    flowbridge plugins
    flowbridge init my_pipeline.yml

Exit codes: 0 success, 1 run failed or partial, 2 configuration error.
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from flowbridge import __version__
from flowbridge.config import load_config
from flowbridge.errors import FlowBridgeError
from flowbridge.logging_setup import setup_logging
from flowbridge.pipeline import Pipeline, RunResult
from flowbridge.registry import NOTIFIERS, SINKS, SOURCES, TRANSFORMS, load_builtins

log = logging.getLogger("flowbridge.cli")

STARTER = """\
# FlowBridge pipeline. Docs: https://github.com/<you>/flowbridge#configuration
name: my-pipeline
description: Copy and clean records from a CSV file into SQLite.

source:
  type: csv
  path: data/input.csv

transforms:
  - strip: true
  - rename: {Email Address: email}
  - cast: {amount: float}
  - validate:
      email: {required: true, email: true}
  - dedupe: {keys: [email], keep: last}

sinks:
  - type: sql
    url: sqlite:///output/data.db
    table: records
    mode: upsert
    key: email

report:
  output_dir: reports
  notify_on: issues
  notify:
    - type: telegram
      bot_token: ${TELEGRAM_BOT_TOKEN:-}
      chat_id: ${TELEGRAM_CHAT_ID:-}

# schedule:
#   every: 15m
"""


def run_once(config_path: str, args: argparse.Namespace) -> RunResult:
    from flowbridge.reporting.report import notify, write_reports

    cfg = load_config(config_path, env_file=args.env_file)
    pipeline = Pipeline(cfg)
    result = pipeline.run(dry_run=args.dry_run)
    artifacts = write_reports(result, cfg, pipeline.all_rejects, output_dir=args.report_dir)
    if not args.no_notify:
        notify(result, cfg)
    print(_summary(result, artifacts))
    return result


def _summary(result: RunResult, artifacts: dict[str, str]) -> str:
    from flowbridge.reporting.notifiers import summary_lines

    lines = summary_lines(result)
    for kind, path in artifacts.items():
        lines.append(f"{kind.upper() if kind != 'rejects' else 'Rejects'} report: {path}")
    return "\n".join(lines)


def cmd_run(args: argparse.Namespace) -> int:
    result = run_once(args.config, args)
    return 0 if result.ok else 1


def cmd_validate(args: argparse.Namespace) -> int:
    cfg = load_config(args.config, env_file=args.env_file)
    Pipeline(cfg)  # builds every component, so option errors surface here
    steps = ", ".join(s.label for s in cfg.transforms) or "none"
    sinks = ", ".join(s.label for s in cfg.sinks)
    print(
        f"✓ '{cfg.name}' is valid\n  source: {cfg.source.label}\n  steps:  {steps}\n"
        f"  sinks:  {sinks}"
    )
    return 0


def cmd_schedule(args: argparse.Namespace) -> int:
    from flowbridge.scheduler import Scheduler

    cfg = load_config(args.config, env_file=args.env_file)
    if cfg.schedule is None:
        raise FlowBridgeError("The config has no 'schedule' section")
    Pipeline(cfg)
    log.info("Scheduler started for '%s' (Ctrl+C to stop)", cfg.name)
    # The config is re-read before every run so edits apply without a restart.
    Scheduler(cfg.schedule, lambda: run_once(args.config, args), run_immediately=args.now).start()
    return 0


def cmd_plugins(_: argparse.Namespace) -> int:
    load_builtins()
    for title, reg in (
        ("Sources", SOURCES),
        ("Sinks", SINKS),
        ("Transforms", TRANSFORMS),
        ("Notifiers", NOTIFIERS),
    ):
        print(f"{title}: {', '.join(reg.names())}")
    return 0


def cmd_init(args: argparse.Namespace) -> int:
    path = Path(args.path)
    if path.exists() and not args.force:
        print(f"{path} already exists (use --force to overwrite)", file=sys.stderr)
        return 2
    path.write_text(STARTER, encoding="utf-8")
    print(f"Created {path}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="flowbridge", description="Config-driven data pipeline bot."
    )
    parser.add_argument("--version", action="version", version=f"flowbridge {__version__}")
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    parser.add_argument("--log-file", help="also write JSON logs to this file (rotated)")
    parser.add_argument("--log-json", action="store_true", help="JSON logs on the console")
    sub = parser.add_subparsers(dest="command", required=True)

    def with_config(p: argparse.ArgumentParser) -> argparse.ArgumentParser:
        p.add_argument("config", help="path to the pipeline YAML file")
        p.add_argument(
            "--env-file", help="read variables from this file (default: .env next to the config)"
        )
        return p

    p = with_config(sub.add_parser("run", help="run the pipeline once"))
    p.add_argument("--dry-run", action="store_true", help="read and transform, write nothing")
    p.add_argument("--report-dir", help="override report.output_dir")
    p.add_argument("--no-notify", action="store_true", help="skip notifications")
    p.set_defaults(func=cmd_run)

    p = with_config(sub.add_parser("validate", help="check the config without running"))
    p.set_defaults(func=cmd_validate)

    p = with_config(sub.add_parser("schedule", help="run on the config's schedule"))
    p.add_argument("--now", action="store_true", help="also run once at start")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--report-dir")
    p.add_argument("--no-notify", action="store_true")
    p.set_defaults(func=cmd_schedule)

    sub.add_parser("plugins", help="list available components").set_defaults(func=cmd_plugins)

    p = sub.add_parser("init", help="write a starter pipeline file")
    p.add_argument("path", nargs="?", default="pipeline.yml")
    p.add_argument("--force", action="store_true")
    p.set_defaults(func=cmd_init)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    setup_logging(args.log_level, args.log_file, args.log_json)
    try:
        return args.func(args)
    except FlowBridgeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    except KeyError as exc:  # unknown component type from a registry
        print(f"Error: {exc.args[0]}", file=sys.stderr)
        return 2


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
