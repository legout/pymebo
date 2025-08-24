"""
Publisher client for the message broker.

This module provides the publisher client implementation for publishing
messages to topics in the message broker.
"""

import asyncio
import logging
import time
from typing import Optional, Dict, Any, Union, List
from dataclasses import dataclass

from .base import BaseClient, ClientError, ConnectionError
from ..broker.core.message import Message, MessageHeaders, QoSLevel, MessageType, MessageFactory
from ..broker.core.protocol import FrameType

logger = logging.getLogger(__name__)


@dataclass
class PublishOptions:
    """Options for publishing messages."""
    
    qos: QoSLevel = QoSLevel.AT_MOST_ONCE
    headers: Optional[Dict[str, str]] = None
    reply_to: Optional[str] = None
    correlation_id: Optional[str] = None
    wait_for_ack: bool = False
    timeout: float = 5.0
    
    def __post_init__(self):
        """Validate options after initialization."""
        if self.timeout <= 0:
            raise ValueError("timeout must be positive")


class PublisherClient(BaseClient):
    """Publisher client for the message broker."""
    
    def __init__(self, *args, **kwargs):
        """Initialize the publisher client."""
        super().__init__(*args, **kwargs)
        
        # Publisher statistics
        self.publish_stats = {
            "messages_published": 0,
            "publish_errors": 0,
            "bytes_published": 0,
            "topics_published": set(),
            "publish_times": [],
        }
        
        logger.info("PublisherClient initialized", client_id=self.client_id)
    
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
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        options = options or PublishOptions()
        
        try:
            # Create message
            message = self._create_message(topic, data, options)
            
            # Record start time for statistics
            start_time = time.time()
            
            # Send message
            result = await self.send_message(message, options.wait_for_ack)
            
            # Update statistics
            self.publish_stats["messages_published"] += 1
            self.publish_stats["bytes_published"] += len(message.payload)
            self.publish_stats["topics_published"].add(topic)
            
            publish_time = time.time() - start_time
            self.publish_stats["publish_times"].append(publish_time)
            
            # Keep only last 100 publish times
            if len(self.publish_stats["publish_times"]) > 100:
                self.publish_stats["publish_times"] = self.publish_stats["publish_times"][-100:]
            
            logger.debug("Message published",
                        client_id=self.client_id,
                        topic=topic,
                        message_id=message.headers.message_id,
                        qos=options.qos.value,
                        publish_time=publish_time)
            
            return result
            
        except Exception as e:
            self.publish_stats["publish_errors"] += 1
            logger.error("Error publishing message",
                        client_id=self.client_id,
                        topic=topic,
                        error=str(e))
            raise ClientError(f"Failed to publish message: {e}")
    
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
        import json
        json_str = json.dumps(data)
        return await self.publish(topic, json_str, options)
    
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
        return await self.publish(topic, text, options)
    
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
        return await self.publish(topic, data, options)
    
    async def request(
        self,
        topic: str,
        data: Union[str, bytes, Dict[str, Any]],
        timeout: float = 5.0,
        options: Optional[PublishOptions] = None
    ) -> Message:
        """Request/Reply not yet implemented on broker side.
        This placeholder raises NotImplementedError to prevent silent failures.
        """
        raise NotImplementedError("Request/Reply pattern not yet implemented in broker")
    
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
        response = await self.request(topic, data, timeout, options)
        
        try:
            import json
            return json.loads(response.payload.decode('utf-8'))
        except Exception as e:
            raise ClientError(f"Failed to parse JSON response: {e}")
    
    def _create_message(
        self,
        topic: str,
        data: Union[str, bytes, Dict[str, Any]],
        options: PublishOptions
    ) -> Message:
        """Create a publish message using core Message.create helper."""
        # Allow dict / str / bytes directly via Message.create
        compression = None  # placeholder for future options
        headers_extra = {}
        if options.headers:
            headers_extra["custom_headers"] = options.headers
        return Message.create(
            topic=topic,
            payload=data,
            qos=options.qos,
            message_type=MessageType.PUBLISH,
            reply_to=options.reply_to,
            correlation_id=options.correlation_id,
            **headers_extra,
        )
    
    def get_publish_stats(self) -> Dict[str, Any]:
        """Get publisher statistics.
        
        Returns:
            Dictionary with publisher statistics
        """
        stats = {
            **self.publish_stats,
            "topics_published": list(self.publish_stats["topics_published"]),
        }
        
        # Calculate average publish time
        if stats["publish_times"]:
            stats["avg_publish_time"] = sum(stats["publish_times"]) / len(stats["publish_times"])
            stats["max_publish_time"] = max(stats["publish_times"])
            stats["min_publish_time"] = min(stats["publish_times"])
        else:
            stats["avg_publish_time"] = 0
            stats["max_publish_time"] = 0
            stats["min_publish_time"] = 0
        
        # Remove raw times from returned stats
        stats.pop("publish_times", None)
        
        return stats
    
    def get_stats(self) -> Dict[str, Any]:
        """Get client statistics including publisher stats.
        
        Returns:
            Dictionary with client statistics
        """
        stats = super().get_stats()
        stats["publish_stats"] = self.get_publish_stats()
        return stats
    
    def __str__(self) -> str:
        """String representation of the publisher client."""
        return f"PublisherClient(client_id={self.client_id}, state={self.state.value}, published={self.publish_stats['messages_published']})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the publisher client."""
        return (f"PublisherClient(client_id={self.client_id}, "
                f"state={self.state.value}, "
                f"host={self.host}:{self.port}, "
                f"published={self.publish_stats['messages_published']}, "
                f"errors={self.publish_stats['publish_errors']})")