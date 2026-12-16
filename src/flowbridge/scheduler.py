"""A small, dependency-free scheduler for ``flowbridge schedule``.

Supports fixed intervals (``every: 15m``) and daily times
(``at: ["08:00", "18:30"]``), optionally restricted to weekdays. It sleeps in
short slices so Ctrl+C / SIGTERM stop it promptly, and an overrunning job never
causes a burst of catch-up runs.
"""

from __future__ import annotations

import contextlib
import logging
import re
import signal
import time
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

from flowbridge.config import ScheduleConfig
from flowbridge.errors import ConfigError

log = logging.getLogger("flowbridge.scheduler")

_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
_WEEKDAYS = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


def parse_interval(text: str) -> timedelta:
    """``"90s"``, ``"15m"``, ``"2h"``, ``"1d"`` or ``"1h30m"`` → timedelta."""
    parts = re.findall(r"(\d+)\s*([smhd])", text.strip().lower())
    if not parts or "".join(n + u for n, u in parts) != re.sub(r"\s+", "", text.lower()):
        raise ConfigError(f"Invalid interval {text!r}; use e.g. 30s, 15m, 2h, 1d")
    seconds = sum(int(n) * _UNITS[u] for n, u in parts)
    if seconds <= 0:
        raise ConfigError("Interval must be positive")
    return timedelta(seconds=seconds)


def _tz(cfg: ScheduleConfig) -> Any:
    if not cfg.timezone:
        return None
    from zoneinfo import ZoneInfo

    return ZoneInfo(cfg.timezone)


def _allowed_days(cfg: ScheduleConfig) -> set[int]:
    if not cfg.weekdays:
        return set(range(7))
    days = set()
    for d in cfg.weekdays:
        key = d.strip().lower()[:3]
        if key not in _WEEKDAYS:
            raise ConfigError(f"Unknown weekday {d!r}")
        days.add(_WEEKDAYS.index(key))
    return days


def next_run(cfg: ScheduleConfig, after: datetime) -> datetime:
    """The first scheduled time strictly after ``after``."""
    days = _allowed_days(cfg)
    if cfg.every:
        candidate = after + parse_interval(cfg.every)
        for _ in range(8 * 24 * 60):
            if candidate.weekday() in days:
                return candidate
            candidate = (candidate + timedelta(days=1)).replace(hour=0, minute=0, second=0)
        raise ConfigError("No valid run time found")  # pragma: no cover
    times = []
    for t in cfg.at or []:
        m = re.fullmatch(r"([01]?\d|2[0-3]):([0-5]\d)", t.strip())
        if not m:
            raise ConfigError(f"Invalid time {t!r}; use HH:MM")
        times.append((int(m.group(1)), int(m.group(2))))
    for offset in range(8):
        day = after + timedelta(days=offset)
        if day.weekday() not in days:
            continue
        for h, mnt in sorted(times):
            candidate = day.replace(hour=h, minute=mnt, second=0, microsecond=0)
            if candidate > after:
                return candidate
    raise ConfigError("No valid run time found")  # pragma: no cover


class Scheduler:
    def __init__(
        self,
        cfg: ScheduleConfig,
        job: Callable[[], Any],
        run_immediately: bool = False,
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.cfg = cfg
        self.job = job
        self.run_immediately = run_immediately
        tz = _tz(cfg)
        self.clock = clock or (lambda: datetime.now(tz))
        self.sleep = sleep
        self.runs = 0
        self._stop = False

    def stop(self, *_: Any) -> None:
        log.info("Stop requested; finishing after the current run")
        self._stop = True

    def _install_signals(self) -> None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            # signal() only works in the main thread; elsewhere (tests) just skip it.
            with contextlib.suppress(ValueError):
                signal.signal(sig, self.stop)

    def _run_once(self) -> None:
        self.runs += 1
        try:
            self.job()
        except Exception:  # noqa: BLE001 - keep the scheduler alive
            log.exception("Scheduled run failed")

    def start(self) -> int:
        self._install_signals()
        if self.run_immediately:
            self._run_once()
        while not self._stop and (self.cfg.max_runs is None or self.runs < self.cfg.max_runs):
            due = next_run(self.cfg, self.clock())
            log.info("Next run at %s", due.isoformat(timespec="seconds"))
            while not self._stop:
                remaining = (due - self.clock()).total_seconds()
                if remaining <= 0:
                    break
                self.sleep(min(remaining, 1.0))
            if self._stop:
                break
            self._run_once()
        return self.runs
