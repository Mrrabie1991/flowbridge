"""Example: add your own connector and transform without touching FlowBridge.

Run with:
    python examples/custom_plugin/run_with_plugin.py
"""

from __future__ import annotations

import random
from collections.abc import Iterator
from typing import Any

from flowbridge.connectors.base import Options, Source
from flowbridge.registry import register_source, register_transform


class FakeSensorOptions(Options):
    count: int = 20
    seed: int = 1


@register_source("fake_sensor")
class FakeSensorSource(Source):
    """Pretend to read from an IoT device. Real code would call a driver or API."""

    Options = FakeSensorOptions

    def read(self) -> Iterator[dict[str, Any]]:
        rng = random.Random(self.opts.seed)
        for i in range(self.opts.count):
            yield {"reading": i, "celsius": round(rng.uniform(-5, 45), 1)}


@register_transform("to_fahrenheit")
def to_fahrenheit(options: Any):
    field = (options or {}).get("field", "celsius")

    def run(records, ctx, label):
        return [{**r, "fahrenheit": round(r[field] * 9 / 5 + 32, 1)} for r in records]

    return run
