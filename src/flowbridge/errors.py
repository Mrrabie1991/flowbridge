"""Exception types used across FlowBridge."""


class FlowBridgeError(Exception):
    """Base class for all FlowBridge errors."""


class ConfigError(FlowBridgeError):
    """The pipeline configuration is invalid or cannot be loaded."""


class ConnectorError(FlowBridgeError):
    """A source or sink failed to read or write."""


class TransformError(FlowBridgeError):
    """A transform step failed in a way that should stop the run."""


class ExpressionError(FlowBridgeError):
    """An expression in the config is invalid or unsafe."""
