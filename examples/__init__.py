"""
Examples for the message broker client library.

This module contains example code demonstrating how to use the message broker client library.
"""

__version__ = "0.1.0"
__author__ = "Message Broker Team"
__email__ = "team@messagebroker.dev"

# Example modules
from . import basic_usage
from . import request_reply
from . import stream_usage
from . import context_manager

__all__ = [
    "basic_usage",
    "request_reply",
    "stream_usage",
    "context_manager",
]