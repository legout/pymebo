"""
Python Message Broker Library

A high-performance, feature-rich message broker library with support for
pub/sub, request/reply, and JetStream-like stream functionality.
"""

__version__ = "0.1.0"
__author__ = "Message Broker Team"
__email__ = "team@messagebroker.dev"
__description__ = "A high-performance message broker library with pub/sub, request/reply, and stream functionality"

# Core broker components
from .broker.core.protocol import ProtocolHandler, ProtocolFrame, FrameType
from .broker.core.message import (
    Message, MessageHeaders, MessageFactory, QoSLevel, MessageType
)

# Client components
from .client import (
    # Base client
    BaseClient, ClientError, ConnectionError, AuthenticationError, ClientState,
    
    # Publisher client
    PublisherClient, PublishOptions,
    
    # Subscriber client
    SubscriberClient, SubscriptionOptions, Subscription, SubscriptionState,
    
    # Stream client
    StreamClient, StreamConfig, ConsumerConfig, StreamInfo, ConsumerInfo,
    StreamState, ConsumerState, RetentionPolicy,
    
    # Unified client
    Client, create_client, publish_message, subscribe_to_topic,
)

# Broker components
from .broker.core.broker import MessageBroker, BrokerConfig
from .broker.core.storage import StorageBackend, MemoryStorage, FileStorage
from .broker.core.topic import Topic, TopicManager
from .broker.core.subscription import Subscription, SubscriptionManager
from .broker.core.stream import Stream, StreamManager, Consumer, ConsumerManager

# CLI components
from .broker.cli import main as cli_main

__all__ = [
    # Core protocol
    "ProtocolHandler",
    "ProtocolFrame",
    "FrameType",
    
    # Core message
    "Message",
    "MessageHeaders",
    "MessageFactory",
    "QoSLevel",
    "MessageType",
    
    # Base client
    "BaseClient",
    "ClientError",
    "ConnectionError",
    "AuthenticationError",
    "ClientConfig",
    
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
    
    # Broker core
    "MessageBroker",
    "BrokerConfig",
    "StorageBackend",
    "MemoryStorage",
    "FileStorage",
    "Topic",
    "TopicManager",
    "Subscription",
    "SubscriptionManager",
    "Stream",
    "StreamManager",
    "Consumer",
    "ConsumerManager",
    
    # CLI
    "cli_main",
]


def get_version():
    """Get the version of the message broker library."""
    return __version__


def get_info():
    """Get information about the message broker library."""
    return {
        "name": "Python Message Broker",
        "version": __version__,
        "author": __author__,
        "email": __email__,
        "description": __description__,
    }