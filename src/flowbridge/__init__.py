"""FlowBridge: a config-driven data pipeline bot.

Read records from a source (CSV, Excel, JSON, REST API, SQL, Google Sheets),
run them through a chain of transform steps declared in YAML, write the result
to one or more targets, and produce a run report (HTML, JSON, Telegram).
"""

from flowbridge.config import PipelineConfig, load_config
from flowbridge.pipeline import Pipeline, RunResult

__all__ = ["Pipeline", "PipelineConfig", "RunResult", "load_config"]
__version__ = "1.0.0"
