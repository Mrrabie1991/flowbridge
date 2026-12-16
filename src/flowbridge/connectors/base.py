"""Base classes for connectors.

A connector declares its options as a pydantic model, so a typo in the YAML
produces a clear error message instead of a silent misbehaviour.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Any, ClassVar

from pydantic import BaseModel, ConfigDict, ValidationError

from flowbridge.config import PipelineConfig
from flowbridge.errors import ConfigError

Record = dict[str, Any]


class Options(BaseModel):
    """Base for connector option models: unknown keys are an error."""

    model_config = ConfigDict(extra="forbid")


class Connector:
    Options: ClassVar[type[Options]] = Options
    type_name: ClassVar[str] = "connector"

    def __init__(self, options: dict[str, Any], pipeline: PipelineConfig | None = None) -> None:
        self.pipeline = pipeline
        try:
            self.opts = self.Options.model_validate(options or {})
        except ValidationError as exc:
            problems = "; ".join(
                f"{'.'.join(map(str, e['loc'])) or '(options)'}: {e['msg']}" for e in exc.errors()
            )
            raise ConfigError(f"{type(self).__name__}: {problems}") from None

    def path(self, value: str) -> Path:
        if self.pipeline is None:
            return Path(value)
        return self.pipeline.resolve_path(value)


class Source(Connector):
    """Reads records. Implement :meth:`read`."""

    def read(self) -> Iterable[Record]:  # pragma: no cover - interface
        raise NotImplementedError


class Sink(Connector):
    """Writes records. Implement :meth:`write` and return how many were written."""

    def write(self, records: list[Record]) -> int:  # pragma: no cover - interface
        raise NotImplementedError


def columns_of(records: list[Record]) -> list[str]:
    """Union of keys across records, in first-seen order."""
    seen: dict[str, None] = {}
    for r in records:
        for k in r:
            seen.setdefault(k, None)
    return list(seen)
