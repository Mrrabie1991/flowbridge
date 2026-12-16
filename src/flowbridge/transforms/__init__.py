"""Built-in transform steps.

Each step is registered under the name used in YAML. A step is a *factory*:
it receives the step's options once, validates them, and returns a function
``(records, ctx, label) -> records`` that the pipeline calls.
"""

from flowbridge.transforms import builtin  # noqa: F401
