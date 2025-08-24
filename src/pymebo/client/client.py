"""
Main client module for the message broker.

This module provides a unified client interface that combines publisher,
subscriber, and stream functionality into a single, easy-to-use API.
"""

import asyncio
import logging
import time
from typing import Optional, Dict, Any, Union, List, Callable

from .base import BaseClient, ClientError, ConnectionError
from .publisher import PublisherClient, PublishOptions
from .subscriber import SubscriberClient, SubscriptionOptions, Subscription
from .stream import StreamClient, StreamConfig, ConsumerConfig, StreamInfo, ConsumerInfo
from ..broker.core.message import Message, MessageHeaders, QoSLevel, MessageType
from ..broker.core.protocol import FrameType

logger = logging.getLogger(__name__)


class Client(BaseClient):
    """Unified client for the message broker.
    
    This client combines publisher, subscriber, and stream functionality
    into a single, easy-to-use API.
    """
    
    def __init__(self, *args, **kwargs):
        """Initialize the unified client."""
        super().__init__(*args, **kwargs)
        
        # Create specialized clients
        self._publisher = PublisherClient(*args, **kwargs)
        self._subscriber = SubscriberClient(*args, **kwargs)
        self._stream = StreamClient(*args, **kwargs)
        
        # Client statistics
        self.client_stats = {
            "connections": 0,
            "disconnections": 0,
            "errors": 0,
            "uptime": 0,
        }
        
        logger.info("Client initialized", client_id=self.client_id)
    
    async def connect(self) -> None:
        """Connect to the message broker."""
        try:
            await super().connect()
            
            # Connect specialized clients
            self._publisher.reader = self.reader
            self._publisher.writer = self.writer
            self._publisher.state = self.state
            
            self._subscriber.reader = self.reader
            self._subscriber.writer = self.writer
            self._subscriber.state = self.state
            
            self._stream.reader = self.reader
            self._stream.writer = self.writer
            self._stream.state = self.state
            
            # Update statistics
            self.client_stats["connections"] += 1
            
            logger.info("Client connected", client_id=self.client_id)
            
        except Exception as e:
            self.client_stats["errors"] += 1
            logger.error("Error connecting client", client_id=self.client_id, error=str(e))
            raise
    
    async def disconnect(self) -> None:
        """Disconnect from the message broker."""
        try:
            # Disconnect specialized clients
            await self._subscriber.unsubscribe_all()
            
            # Update statistics
            self.client_stats["disconnections"] += 1
            
            await super().disconnect()
            
            logger.info("Client disconnected", client_id=self.client_id)
            
        except Exception as e:
            self.client_stats["errors"] += 1
            logger.error("Error disconnecting client", client_id=self.client_id, error=str(e))
            raise
    
    # Publisher methods
    
    async def publish(
        self,
        topic: str,
        data: Union[str, bytes, Dict[str, Any]],
        options: Optional[PublishOptions] = None
    ) -> Optional[Dict[str, Any]]:
        """Publish a message to a topic.
        
        Args:
            topic: The topic to publish to
            data: The message data (string, bytes, or dict)
            options: Publishing options
            
        Returns:
            Acknowledgment data if wait_for_ack is True, None otherwise
        """
        return await self._publisher.publish(topic, data, options)
    
    async def publish_json(
        self,
        topic: str,
        data: Dict[str, Any],
        options: Optional[PublishOptions] = None
    ) -> Optional[Dict[str, Any]]:
        """Publish JSON data to a topic.
        
        Args:
            topic: The topic to publish to
            data: The JSON data to publish
            options: Publishing options
            
        Returns:
            Acknowledgment data if wait_for_ack is True, None otherwise
        """
        return await self._publisher.publish_json(topic, data, options)
    
    async def publish_text(
        self,
        topic: str,
        text: str,
        options: Optional[PublishOptions] = None
    ) -> Optional[Dict[str, Any]]:
        """Publish text data to a topic.
        
        Args:
            topic: The topic to publish to
            text: The text data to publish
            options: Publishing options
            
        Returns:
            Acknowledgment data if wait_for_ack is True, None otherwise
        """
        return await self._publisher.publish_text(topic, text, options)
    
    async def publish_bytes(
        self,
        topic: str,
        data: bytes,
        options: Optional[PublishOptions] = None
    ) -> Optional[Dict[str, Any]]:
        """Publish binary data to a topic.
        
        Args:
            topic: The topic to publish to
            data: The binary data to publish
            options: Publishing options
            
        Returns:
            Acknowledgment data if wait_for_ack is True, None otherwise
        """
        return await self._publisher.publish_bytes(topic, data, options)
    
    async def request(
        self,
        topic: str,
        data: Union[str, bytes, Dict[str, Any]],
        timeout: float = 5.0,
        options: Optional[PublishOptions] = None
    ) -> Message:
        """Send a request and wait for a response.
        
        Args:
            topic: The topic to send the request to
            data: The request data
            timeout: Maximum time to wait for response
            options: Publishing options
            
        Returns:
            The response message
        """
        return await self._publisher.request(topic, data, timeout, options)
    
    async def request_json(
        self,
        topic: str,
        data: Dict[str, Any],
        timeout: float = 5.0,
        options: Optional[PublishOptions] = None
    ) -> Dict[str, Any]:
        """Send a JSON request and wait for a JSON response.
        
        Args:
            topic: The topic to send the request to
            data: The JSON request data
            timeout: Maximum time to wait for response
            options: Publishing options
            
        Returns:
            The JSON response data
        """
        return await self._publisher.request_json(topic, data, timeout, options)
    
    # Subscriber methods
    
    async def subscribe(
        self,
        topic: str,
        message_handler: Callable[[Message], Any],
        options: Optional[SubscriptionOptions] = None
    ) -> str:
        """Subscribe to a topic.
        
        Args:
            topic: The topic to subscribe to
            message_handler: Function to handle incoming messages
            options: Subscription options
            
        Returns:
            The subscription ID
        """
        return await self._subscriber.subscribe(topic, message_handler, options)
    
    async def unsubscribe(self, subscription_id: str) -> None:
        """Unsubscribe from a topic.
        
        Args:
            subscription_id: The subscription ID to unsubscribe
        """
        await self._subscriber.unsubscribe(subscription_id)
    
    async def unsubscribe_all(self) -> None:
        """Unsubscribe from all topics."""
        await self._subscriber.unsubscribe_all()
    
    async def ack_message(self, message: Message) -> None:
        """Acknowledge a message.
        
        Args:
            message: The message to acknowledge
        """
        await self._subscriber.ack_message(message)
    
    async def nack_message(self, message: Message) -> None:
        """Negative acknowledge a message.
        
        Args:
            message: The message to negatively acknowledge
        """
        await self._subscriber.nack_message(message)
    
    def get_subscription(self, subscription_id: str) -> Optional[Subscription]:
        """Get a subscription by ID.
        
        Args:
            subscription_id: The subscription ID
            
        Returns:
            The subscription or None if not found
        """
        return self._subscriber.get_subscription(subscription_id)
    
    def get_subscriptions(self) -> List[Subscription]:
        """Get all subscriptions.
        
        Returns:
            List of all subscriptions
        """
        return self._subscriber.get_subscriptions()
    
    def get_active_subscriptions(self) -> List[Subscription]:
        """Get active subscriptions.
        
        Returns:
            List of active subscriptions
        """
        return self._subscriber.get_active_subscriptions()
    
    # Stream methods
    
    async def add_stream(self, config: StreamConfig) -> StreamInfo:
        """Add a new stream.
        
        Args:
            config: Stream configuration
            
        Returns:
            Information about the created stream
        """
        return await self._stream.add_stream(config)
    
    async def delete_stream(self, stream_name: str) -> bool:
        """Delete a stream.
        
        Args:
            stream_name: Name of the stream to delete
            
        Returns:
            True if the stream was deleted, False if it didn't exist
        """
        return await self._stream.delete_stream(stream_name)
    
    async def get_stream_info(self, stream_name: str) -> Optional[StreamInfo]:
        """Get information about a stream.
        
        Args:
            stream_name: Name of the stream
            
        Returns:
            Stream information or None if not found
        """
        return await self._stream.get_stream_info(stream_name)
    
    async def list_streams(self) -> List[StreamInfo]:
        """List all streams.
        
        Returns:
            List of stream information
        """
        return await self._stream.list_streams()
    
    async def add_consumer(self, config: ConsumerConfig) -> ConsumerInfo:
        """Add a new consumer.
        
        Args:
            config: Consumer configuration
            
        Returns:
            Information about the created consumer
        """
        return await self._stream.add_consumer(config)
    
    async def delete_consumer(self, stream_name: str, consumer_name: str) -> bool:
        """Delete a consumer.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            
        Returns:
            True if the consumer was deleted, False if it didn't exist
        """
        return await self._stream.delete_consumer(stream_name, consumer_name)
    
    async def get_consumer_info(self, stream_name: str, consumer_name: str) -> Optional[ConsumerInfo]:
        """Get information about a consumer.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            
        Returns:
            Consumer information or None if not found
        """
        return await self._stream.get_consumer_info(stream_name, consumer_name)
    
    async def list_consumers(self, stream_name: str) -> List[ConsumerInfo]:
        """List all consumers for a stream.
        
        Args:
            stream_name: Name of the stream
            
        Returns:
            List of consumer information
        """
        return await self._stream.list_consumers(stream_name)
    
    async def publish_to_stream(
        self,
        stream_name: str,
        subject: str,
        data: Union[str, bytes, Dict[str, Any]],
        wait_for_ack: bool = True
    ) -> Optional[Dict[str, Any]]:
        """Publish a message to a stream.
        
        Args:
            stream_name: Name of the stream
            subject: Subject within the stream
            data: Message data
            wait_for_ack: Whether to wait for acknowledgment
            
        Returns:
            Acknowledgment data if wait_for_ack is True, None otherwise
        """
        return await self._stream.publish_to_stream(stream_name, subject, data, wait_for_ack)
    
    async def consume_from_stream(
        self,
        stream_name: str,
        consumer_name: str,
        message_handler: Callable[[Message], Any],
        batch_size: int = 1,
        timeout: Optional[float] = None
    ) -> List[Message]:
        """Consume messages from a stream.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            message_handler: Function to handle messages
            batch_size: Number of messages to consume
            timeout: Maximum time to wait for messages
            
        Returns:
            List of consumed messages
        """
        return await self._stream.consume_from_stream(
            stream_name, consumer_name, message_handler, batch_size, timeout
        )
    
    async def ack_stream_message(self, stream_name: str, consumer_name: str, sequence_id: int) -> None:
        """Acknowledge a message from a stream.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            sequence_id: Sequence ID of the message
        """
        await self._stream.ack_stream_message(stream_name, consumer_name, sequence_id)
    
    async def nack_stream_message(self, stream_name: str, consumer_name: str, sequence_id: int) -> None:
        """Negative acknowledge a message from a stream.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            sequence_id: Sequence ID of the message
        """
        await self._stream.nack_stream_message(stream_name, consumer_name, sequence_id)
    
    # Statistics
    
    def get_client_stats(self) -> Dict[str, Any]:
        """Get client statistics.
        
        Returns:
            Dictionary with client statistics
        """
        return {
            **self.client_stats,
            "uptime": time.time() - self.connected_at if self.connected_at else 0,
        }
    
    def get_stats(self) -> Dict[str, Any]:
        """Get comprehensive client statistics.
        
        Returns:
            Dictionary with client statistics
        """
        stats = super().get_stats()
        stats["client_stats"] = self.get_client_stats()
        stats["publish_stats"] = self._publisher.get_publish_stats()
        stats["subscribe_stats"] = self._subscriber.get_subscribe_stats()
        stats["stream_stats"] = self._stream.get_stream_stats()
        return stats
    
    # Context manager
    
    async def __aenter__(self):
        """Async context manager entry."""
        await self.connect()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.disconnect()
    
    # String representation
    
    def __str__(self) -> str:
        """String representation of the client."""
        return f"Client(client_id={self.client_id}, state={self.state.value})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the client."""
        return (f"Client(client_id={self.client_id}, "
                f"state={self.state.value}, "
                f"host={self.host}:{self.port}, "
                f"subscriptions={len(self._subscriber._subscriptions)}, "
                f"streams={len(self._stream._streams)})")


# Convenience functions

async def create_client(
    host: str = "localhost",
    port: int = 4222,
    client_id: Optional[str] = None,
    use_binary_protocol: bool = True,
    reconnect: bool = True,
    reconnect_delay: float = 1.0,
    max_reconnect_attempts: int = -1,
    timeout: float = 30.0
) -> Client:
    """Create and connect a client.
    
    Args:
        host: Broker host address
        port: Broker port
        client_id: Client identifier (generated if not provided)
        use_binary_protocol: Whether to use binary protocol
        reconnect: Whether to automatically reconnect
        reconnect_delay: Delay between reconnection attempts
        max_reconnect_attempts: Maximum reconnection attempts (-1 for infinite)
        timeout: Connection timeout
        
    Returns:
        Connected client
    """
    client = Client(
        host=host,
        port=port,
        client_id=client_id,
        use_binary_protocol=use_binary_protocol,
        reconnect=reconnect,
        reconnect_delay=reconnect_delay,
        max_reconnect_attempts=max_reconnect_attempts,
        timeout=timeout
    )
    
    await client.connect()
    return client


async def publish_message(
    host: str = "localhost",
    port: int = 4222,
    topic: str = "test",
    data: Union[str, bytes, Dict[str, Any]] = "Hello, World!",
    options: Optional[PublishOptions] = None
) -> Optional[Dict[str, Any]]:
    """Publish a message using a temporary client.
    
    Args:
        host: Broker host address
        port: Broker port
        topic: The topic to publish to
        data: The message data
        options: Publishing options
        
    Returns:
        Acknowledgment data if wait_for_ack is True, None otherwise
    """
    async with create_client(host, port) as client:
        return await client.publish(topic, data, options)


async def subscribe_to_topic(
    host: str = "localhost",
    port: int = 4222,
    topic: str = "test",
    message_handler: Optional[Callable[[Message], Any]] = None,
    options: Optional[SubscriptionOptions] = None,
    timeout: Optional[float] = None
) -> str:
    """Subscribe to a topic using a temporary client.
    
    Args:
        host: Broker host address
        port: Broker port
        topic: The topic to subscribe to
        message_handler: Function to handle incoming messages
        options: Subscription options
        timeout: Maximum time to wait for messages
        
    Returns:
        The subscription ID
    """
    if message_handler is None:
        # Default message handler
        async def default_handler(message: Message) -> None:
            print(f"Received message: {message.payload.decode('utf-8')}")
        message_handler = default_handler
    
    async with create_client(host, port) as client:
        subscription_id = await client.subscribe(topic, message_handler, options)
        
        if timeout:
            await asyncio.sleep(timeout)
        else:
            # Wait indefinitely
            while True:
                await asyncio.sleep(1)
        
        return subscription_id