"""Run a pipeline that uses the plugins defined in my_plugins.py."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import my_plugins  # noqa: E402,F401  (importing registers the plugins)

from flowbridge import Pipeline  # noqa: E402
from flowbridge.config import parse_config  # noqa: E402

config = parse_config(
    {
        "name": "sensor-demo",
        "source": {"type": "fake_sensor", "count": 8},
        "transforms": [
            {"to_fahrenheit": {}},
            {"filter": "celsius > 30"},
            {"compute": {"alert": "'HOT' if celsius > 40 else 'warm'"}},
        ],
        "sinks": [{"type": "console"}],
    }
)

if __name__ == "__main__":
    result = Pipeline(config).run()
    print(f"\nstatus={result.status} read={result.records_read}")
