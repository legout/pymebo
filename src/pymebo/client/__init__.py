"""
Client module for the message broker.

This module provides client implementations for interacting with the message broker.
"""

__version__ = "0.1.0"
__author__ = "Message Broker Team"
__email__ = "team@messagebroker.dev"

from .base import BaseClient, ClientError, ConnectionError, AuthenticationError, ClientState
from .publisher import PublisherClient, PublishOptions
from .subscriber import SubscriberClient, SubscriptionOptions, Subscription, SubscriptionState
from .stream import (
    StreamClient, StreamConfig, ConsumerConfig, StreamInfo, ConsumerInfo,
    StreamState, ConsumerState, RetentionPolicy
)
from .client import Client, create_client, publish_message, subscribe_to_topic

__all__ = [
    # Base client
    "BaseClient",
    "ClientError",
    "ConnectionError",
    "AuthenticationError",
    "ClientState",

    # Publisher client
    "PublisherClient",
    "PublishOptions",
    
    # Subscriber client
    "SubscriberClient",
    "SubscriptionOptions",
    "Subscription",
    "SubscriptionState",
    
    # Stream client
    "StreamClient",
    "StreamConfig",
    "ConsumerConfig",
    "StreamInfo",
    "ConsumerInfo",
    "StreamState",
    "ConsumerState",
    "RetentionPolicy",
    
    # Unified client
    "Client",
    "create_client",
    "publish_message",
    "subscribe_to_topic",
]