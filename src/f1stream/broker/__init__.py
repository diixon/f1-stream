"""Broker boundary: the processor talks to these interfaces, never to Kafka directly."""

from .base import Consumer, Message, Producer
from .inprocess import InProcessBroker, InProcessConsumer, InProcessProducer

__all__ = [
    "Consumer",
    "Message",
    "Producer",
    "InProcessBroker",
    "InProcessConsumer",
    "InProcessProducer",
]
