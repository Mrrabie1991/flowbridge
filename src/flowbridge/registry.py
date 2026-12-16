"""Plugin registries for sources, sinks, transforms and notifiers.

Every built-in component registers itself with a decorator, and third-party
code can do the same to add new connectors without touching the core::

    from flowbridge.registry import register_source
    from flowbridge.connectors.base import Source

    @register_source("my_crm")
    class MyCrmSource(Source):
        ...
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, TypeVar

T = TypeVar("T")


class Registry:
    """A named mapping from a short type name (used in YAML) to a component."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self._items: dict[str, Any] = {}

    def register(self, name: str) -> Callable[[T], T]:
        def decorator(obj: T) -> T:
            if name in self._items:
                raise ValueError(f"{self.kind} '{name}' is already registered")
            self._items[name] = obj
            return obj

        return decorator

    def get(self, name: str) -> Any:
        try:
            return self._items[name]
        except KeyError:
            known = ", ".join(sorted(self._items)) or "none"
            raise KeyError(f"Unknown {self.kind} '{name}'. Available: {known}") from None

    def names(self) -> list[str]:
        return sorted(self._items)

    def __contains__(self, name: str) -> bool:
        return name in self._items


SOURCES = Registry("source")
SINKS = Registry("sink")
TRANSFORMS = Registry("transform")
NOTIFIERS = Registry("notifier")

register_source = SOURCES.register
register_sink = SINKS.register
register_transform = TRANSFORMS.register
register_notifier = NOTIFIERS.register


def load_builtins() -> None:
    """Import built-in modules so their decorators run. Safe to call many times."""
    import flowbridge.connectors  # noqa: F401
    import flowbridge.reporting.notifiers  # noqa: F401
    import flowbridge.transforms  # noqa: F401
