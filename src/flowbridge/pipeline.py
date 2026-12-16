"""The pipeline runner: extract, transform, load, then report.

The runner is deliberately boring: it builds each component from the
registries, moves a list of records through the steps, measures everything,
and never lets one failing sink hide the results of the others.
"""

from __future__ import annotations

import logging
import time
import traceback
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

from flowbridge.config import ComponentConfig, PipelineConfig
from flowbridge.registry import SINKS, SOURCES, TRANSFORMS, load_builtins

Record = dict[str, Any]
log = logging.getLogger("flowbridge.pipeline")

REJECT_SAMPLE_SIZE = 50


@dataclass
class Reject:
    """A record a step refused, with the reason it was refused."""

    step: str
    reason: str
    record: Record


@dataclass
class StepStats:
    name: str
    kind: str  # "source", "transform" or "sink"
    records_in: int = 0
    records_out: int = 0
    rejected: int = 0
    seconds: float = 0.0
    status: str = "ok"  # ok | failed | skipped
    detail: str = ""


@dataclass
class RunContext:
    """Shared state handed to every transform."""

    config: PipelineConfig
    lookups: dict[str, list[Record]] = field(default_factory=dict)
    rejects: list[Reject] = field(default_factory=list)
    dry_run: bool = False

    def reject(self, step: str, reason: str, record: Record) -> None:
        self.rejects.append(Reject(step=step, reason=reason, record=dict(record)))


@dataclass
class RunResult:
    """Everything that happened during one run, ready for reporting."""

    pipeline: str
    run_id: str
    started_at: str
    finished_at: str = ""
    seconds: float = 0.0
    status: str = "running"  # success | partial | failed
    dry_run: bool = False
    records_read: int = 0
    records_written: dict[str, int] = field(default_factory=dict)
    steps: list[StepStats] = field(default_factory=list)
    rejects_total: int = 0
    rejects_sample: list[Reject] = field(default_factory=list)
    reject_reasons: dict[str, int] = field(default_factory=dict)
    preview: list[Record] = field(default_factory=list)
    columns: list[str] = field(default_factory=list)
    error: str | None = None
    artifacts: dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.status == "success"

    @property
    def has_issues(self) -> bool:
        return self.status != "success" or self.rejects_total > 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _now() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def build_source(cfg: ComponentConfig, pipeline: PipelineConfig) -> Any:
    cls = SOURCES.get(cfg.type)
    return cls(cfg.options, pipeline)


def build_sink(cfg: ComponentConfig, pipeline: PipelineConfig) -> Any:
    cls = SINKS.get(cfg.type)
    return cls(cfg.options, pipeline)


class Pipeline:
    """Run a validated :class:`PipelineConfig`.

    >>> result = Pipeline(load_config("pipeline.yml")).run()
    >>> result.status
    'success'
    """

    def __init__(self, config: PipelineConfig) -> None:
        load_builtins()
        self.config = config
        # Build every component up front so config mistakes fail fast,
        # before anything is read or written.
        self.source = build_source(config.source, config)
        self.lookup_sources = {n: build_source(c, config) for n, c in config.lookups.items()}
        self.steps = []
        for step in config.transforms:
            factory = TRANSFORMS.get(step.type)
            self.steps.append((step, factory(step.options)))
        self.sinks = [(c, build_sink(c, config)) for c in config.sinks]

    # ------------------------------------------------------------------ #
    def run(self, dry_run: bool = False) -> RunResult:
        cfg = self.config
        result = RunResult(
            pipeline=cfg.name,
            run_id=datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6],
            started_at=_now(),
            dry_run=dry_run,
        )
        ctx = RunContext(config=cfg, dry_run=dry_run)
        t0 = time.perf_counter()
        log.info("Run %s started for pipeline '%s'", result.run_id, cfg.name)

        try:
            records = self._extract(ctx, result)
            records = self._transform(records, ctx, result)
            self._load(records, result, dry_run)
        except Exception as exc:  # noqa: BLE001 - recorded in the report
            result.status = "failed"
            result.error = f"{type(exc).__name__}: {exc}"
            log.error("Run failed: %s", result.error)
            log.debug("%s", traceback.format_exc())
        else:
            failed_sinks = [s for s in result.steps if s.kind == "sink" and s.status == "failed"]
            if failed_sinks:
                result.status = "failed" if len(failed_sinks) == len(self.sinks) else "partial"
                result.error = "; ".join(f"{s.name}: {s.detail}" for s in failed_sinks)
            elif cfg.fail_on_rejects and ctx.rejects:
                result.status = "failed"
                result.error = f"{len(ctx.rejects)} record(s) rejected and fail_on_rejects is on"
            else:
                result.status = "success"

        result.rejects_total = len(ctx.rejects)
        result.rejects_sample = ctx.rejects[:REJECT_SAMPLE_SIZE]
        for r in ctx.rejects:
            result.reject_reasons[r.reason] = result.reject_reasons.get(r.reason, 0) + 1
        self._all_rejects = ctx.rejects
        result.seconds = round(time.perf_counter() - t0, 3)
        result.finished_at = _now()
        log.info(
            "Run %s finished: %s in %.2fs (read=%d, rejected=%d, written=%s)",
            result.run_id,
            result.status,
            result.seconds,
            result.records_read,
            result.rejects_total,
            result.records_written,
        )
        return result

    @property
    def all_rejects(self) -> list[Reject]:
        """Every reject from the last run (the result only keeps a sample)."""
        return getattr(self, "_all_rejects", [])

    # ------------------------------------------------------------------ #
    def _extract(self, ctx: RunContext, result: RunResult) -> list[Record]:
        for name, src in self.lookup_sources.items():
            stats = StepStats(name=f"lookup:{name}", kind="source")
            t = time.perf_counter()
            ctx.lookups[name] = list(src.read())
            stats.records_out = len(ctx.lookups[name])
            stats.seconds = round(time.perf_counter() - t, 3)
            result.steps.append(stats)
            log.info("Loaded lookup '%s': %d records", name, stats.records_out)

        stats = StepStats(name=self.config.source.label, kind="source")
        t = time.perf_counter()
        try:
            records = [dict(r) for r in self.source.read()]
        except Exception as exc:
            stats.status, stats.detail = "failed", str(exc)
            result.steps.append(stats)
            raise
        stats.records_out = len(records)
        stats.seconds = round(time.perf_counter() - t, 3)
        result.steps.append(stats)
        result.records_read = len(records)
        log.info("Read %d records from %s", len(records), self.config.source.label)
        return records

    def _transform(self, records: list[Record], ctx: RunContext, result: RunResult) -> list[Record]:
        for step_cfg, fn in self.steps:
            stats = StepStats(name=step_cfg.label, kind="transform", records_in=len(records))
            before = len(ctx.rejects)
            t = time.perf_counter()
            try:
                records = list(fn(records, ctx, step_cfg.label))
            except Exception as exc:
                stats.status, stats.detail = "failed", str(exc)
                result.steps.append(stats)
                raise
            stats.records_out = len(records)
            stats.rejected = len(ctx.rejects) - before
            stats.seconds = round(time.perf_counter() - t, 3)
            result.steps.append(stats)
            log.debug(
                "Step %-18s in=%d out=%d rejected=%d",
                step_cfg.label,
                stats.records_in,
                stats.records_out,
                stats.rejected,
            )
        result.preview = records[:10]
        seen: dict[str, None] = {}
        for r in records[:200]:
            for k in r:
                seen.setdefault(k, None)
        result.columns = list(seen)
        return records

    def _load(self, records: list[Record], result: RunResult, dry_run: bool) -> None:
        for sink_cfg, sink in self.sinks:
            stats = StepStats(name=sink_cfg.label, kind="sink", records_in=len(records))
            if dry_run:
                stats.status, stats.detail = "skipped", "dry run"
                result.steps.append(stats)
                continue
            t = time.perf_counter()
            try:
                written = sink.write(records)
                stats.records_out = written
                result.records_written[sink_cfg.label] = written
                log.info("Wrote %d records to %s", written, sink_cfg.label)
            except Exception as exc:  # noqa: BLE001 - one sink failing must not stop others
                stats.status, stats.detail = "failed", f"{type(exc).__name__}: {exc}"
                log.error("Sink %s failed: %s", sink_cfg.label, exc)
            stats.seconds = round(time.perf_counter() - t, 3)
            result.steps.append(stats)
