"""
Python Message Broker

A high-performance, feature-rich Python message broker with pub/sub, 
request/reply patterns, and NATS JetStream-like capabilities.
"""

__version__ = "0.1.0"
__author__ = "Message Broker Team"
__email__ = "team@messagebroker.dev"

from .core.broker import MessageBroker
from .core.message import Message, MessageHeaders, QoSLevel
from .core.protocol import ProtocolHandler
from .core.connection import ConnectionManager

__all__ = [
    "MessageBroker",
    "Message",
    "MessageHeaders", 
    "QoSLevel",
    "ProtocolHandler",
    "ConnectionManager",
]