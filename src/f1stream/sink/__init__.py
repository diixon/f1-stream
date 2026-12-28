"""Sink boundary: the processor writes through this port, not to a driver."""

from .base import EventSink, WriteResult
from .postgres import PostgresSink

__all__ = ["EventSink", "WriteResult", "PostgresSink"]
