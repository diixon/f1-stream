"""Event-time processing: windows, watermark, aggregates."""

from .aggregates import AGGREGATES, AggregateRow, build_aggregate
from .processor import RunSummary, StreamProcessor
from .windows import WatermarkTracker, Window, WindowStore, window_for

__all__ = [
    "AGGREGATES",
    "AggregateRow",
    "build_aggregate",
    "RunSummary",
    "StreamProcessor",
    "WatermarkTracker",
    "Window",
    "WindowStore",
    "window_for",
]
