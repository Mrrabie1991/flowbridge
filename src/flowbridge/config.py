"""Load and validate pipeline configuration files.

A pipeline is described in YAML. Secrets never live in the file itself:
any string may reference environment variables as ``${NAME}`` or
``${NAME:-default}``, and an optional ``.env`` file is read before
substitution.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from flowbridge.errors import ConfigError

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


# --------------------------------------------------------------------------- #
# Environment handling
# --------------------------------------------------------------------------- #
def load_env_file(path: str | Path, override: bool = False) -> dict[str, str]:
    """Read a simple ``KEY=value`` file into ``os.environ``.

    Lines starting with ``#`` and blank lines are ignored; surrounding quotes
    are stripped. Existing variables win unless ``override`` is true.
    """
    path = Path(path)
    loaded: dict[str, str] = {}
    if not path.is_file():
        return loaded
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip().removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        loaded[key] = value
        if override or key not in os.environ:
            os.environ[key] = value
    return loaded


def substitute_env(value: Any, env: dict[str, str] | None = None) -> Any:
    """Recursively replace ``${VAR}`` / ``${VAR:-default}`` in strings."""
    env = os.environ if env is None else env

    def replace(match: re.Match[str]) -> str:
        name, default = match.group(1), match.group(2)
        if name in env:
            return env[name]
        if default is not None:
            return default
        raise ConfigError(f"Environment variable '{name}' is not set and has no default")

    if isinstance(value, str):
        return _ENV_PATTERN.sub(replace, value)
    if isinstance(value, list):
        return [substitute_env(v, env) for v in value]
    if isinstance(value, dict):
        return {k: substitute_env(v, env) for k, v in value.items()}
    return value


# --------------------------------------------------------------------------- #
# Models
# --------------------------------------------------------------------------- #
class ComponentConfig(BaseModel):
    """A source or sink: ``type`` plus free-form options for that connector.

    YAML form::

        type: csv
        path: data/orders.csv
    """

    model_config = ConfigDict(extra="forbid")

    type: str
    name: str | None = None
    options: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="before")
    @classmethod
    def _collect_options(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            raise ValueError("expected a mapping with a 'type' key")
        data = dict(data)
        options = dict(data.pop("options", {}) or {})
        reserved = {"type", "name"}
        for key in list(data):
            if key not in reserved:
                options[key] = data.pop(key)
        data["options"] = options
        return data

    @property
    def label(self) -> str:
        return self.name or self.type


class StepConfig(BaseModel):
    """One transform step.

    Accepts the long form ``{type: rename, options: {...}}`` and the short
    form ``{rename: {...}}``, which is what most configs use.
    """

    model_config = ConfigDict(extra="forbid")

    type: str
    options: Any = None
    name: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _short_form(cls, data: Any) -> Any:
        if isinstance(data, str):
            return {"type": data}
        if isinstance(data, dict) and "type" not in data:
            keys = [k for k in data if k != "name"]
            if len(keys) != 1:
                raise ValueError(
                    "a transform step must have exactly one key, e.g. '- rename: {a: b}'"
                )
            key = keys[0]
            return {"type": key, "options": data[key], "name": data.get("name")}
        return data

    @property
    def label(self) -> str:
        return self.name or self.type


class ReportConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    output_dir: str = "reports"
    html: bool = True
    json_report: bool = Field(default=True, alias="json")
    rejects_file: bool = True
    keep_last: int | None = Field(default=30, ge=1)
    notify: list[ComponentConfig] = Field(default_factory=list)
    notify_on: str = "always"

    @field_validator("notify_on")
    @classmethod
    def _check_notify_on(cls, v: str) -> str:
        allowed = {"always", "failure", "issues"}
        if v not in allowed:
            raise ValueError(f"notify_on must be one of {sorted(allowed)}")
        return v


class ScheduleConfig(BaseModel):
    """When to run in ``flowbridge schedule`` mode.

    Either ``every`` (``30s``, ``15m``, ``2h``, ``1d``) or ``at`` (one or more
    ``HH:MM`` daily times), optionally limited to some weekdays.
    """

    model_config = ConfigDict(extra="forbid")

    every: str | None = None
    at: list[str] | None = None
    weekdays: list[str] | None = None
    timezone: str | None = None
    max_runs: int | None = Field(default=None, ge=1)

    @field_validator("at", mode="before")
    @classmethod
    def _at_list(cls, v: Any) -> Any:
        return [v] if isinstance(v, str) else v

    @model_validator(mode="after")
    def _exactly_one(self) -> ScheduleConfig:
        if bool(self.every) == bool(self.at):
            raise ValueError("schedule needs exactly one of 'every' or 'at'")
        return self


class PipelineConfig(BaseModel):
    """The full, validated pipeline definition."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    name: str
    description: str = ""
    source: ComponentConfig
    lookups: dict[str, ComponentConfig] = Field(default_factory=dict)
    transforms: list[StepConfig] = Field(default_factory=list)
    sinks: list[ComponentConfig] = Field(min_length=1)
    report: ReportConfig = Field(default_factory=ReportConfig)
    schedule: ScheduleConfig | None = None
    fail_on_rejects: bool = False
    base_dir: str = "."

    def resolve_path(self, path: str | os.PathLike[str]) -> Path:
        """Paths in the config are relative to the config file's folder."""
        p = Path(path)
        return p if p.is_absolute() else (Path(self.base_dir) / p)


def parse_config(data: dict[str, Any], base_dir: str | Path = ".") -> PipelineConfig:
    """Validate an already-loaded mapping into a :class:`PipelineConfig`."""
    if not isinstance(data, dict):
        raise ConfigError("The pipeline file must contain a YAML mapping at the top level")
    data = substitute_env(data)
    data.setdefault("base_dir", str(base_dir))
    try:
        return PipelineConfig.model_validate(data)
    except ValidationError as exc:
        lines = []
        for err in exc.errors():
            where = ".".join(str(p) for p in err["loc"]) or "(root)"
            lines.append(f"  - {where}: {err['msg']}")
        raise ConfigError("Invalid pipeline configuration:\n" + "\n".join(lines)) from None


def load_config(path: str | Path, env_file: str | Path | None = None) -> PipelineConfig:
    """Load a YAML pipeline file, applying ``.env`` and ``${VAR}`` substitution."""
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"Config file not found: {path}")
    load_env_file(env_file if env_file else path.parent / ".env")
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise ConfigError(f"YAML syntax error in {path}: {exc}") from None
    return parse_config(data or {}, base_dir=path.parent.resolve())
