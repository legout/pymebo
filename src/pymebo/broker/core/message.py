"""
Core message model and serialization for the message broker.

This module defines the fundamental message structures used throughout the broker,
including the Message class, headers, QoS levels, and serialization utilities.
"""

import asyncio
import uuid
import zlib
import lz4.frame
from datetime import datetime, timezone, timedelta
from enum import Enum
from typing import Any, Dict, Optional, Union, Callable
from dataclasses import dataclass, field, asdict
import json

try:
    import msgpack
except ImportError:
    msgpack = None

try:
    import msgpack
except ImportError:
    msgpack = None


class QoSLevel(Enum):
    """Quality of Service levels for message delivery."""
    AT_MOST_ONCE = 0  # Fire and forget, no guarantees
    AT_LEAST_ONCE = 1  # Guaranteed delivery, possible duplicates
    EXACTLY_ONCE = 2   # Exactly once delivery (future implementation)


class CompressionType(Enum):
    """Message compression types."""
    NONE = "none"
    ZLIB = "zlib"
    LZ4 = "lz4"


class MessageType(Enum):
    """Message types for different messaging patterns."""
    PUBLISH = "publish"
    REQUEST = "request"
    REPLY = "reply"
    ACK = "ack"
    NACK = "nack"
    HEARTBEAT = "heartbeat"


@dataclass
class MessageHeaders:
    """Message headers containing metadata and routing information."""
    
    # Core routing
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    correlation_id: Optional[str] = None
    reply_to: Optional[str] = None
    
    # QoS and delivery
    qos: QoSLevel = QoSLevel.AT_MOST_ONCE
    message_type: MessageType = MessageType.PUBLISH
    compression: CompressionType = CompressionType.NONE
    
    # Content information
    content_type: str = "application/json"
    content_encoding: str = "utf-8"
    
    # Timestamps
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    expires_at: Optional[datetime] = None
    
    # Routing and filtering
    topic: str = ""
    stream: Optional[str] = None
    consumer_group: Optional[str] = None
    
    # Retention and persistence
    retention_policy: Optional[str] = None
    priority: int = 0  # 0-9, 9 being highest
    
    # Security
    user_id: Optional[str] = None
    auth_token: Optional[str] = None
    
    # Custom metadata
    custom_headers: Dict[str, str] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert headers to dictionary for serialization."""
        result = asdict(self)
        
        # Convert datetime objects to ISO strings
        result["timestamp"] = self.timestamp.isoformat()
        if self.expires_at:
            result["expires_at"] = self.expires_at.isoformat()
        
        # Convert enum values to strings
        result["qos"] = self.qos.value
        result["message_type"] = self.message_type.value
        result["compression"] = self.compression.value
        
        return result

    def add_header(self, key: str, value: str) -> None:
        """Add a custom header key/value.
        Args:
            key: header name
            value: header value (converted to str)
        """
        self.custom_headers[key] = str(value)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "MessageHeaders":
        """Create headers from dictionary."""
        # Convert ISO strings back to datetime objects
        if "timestamp" in data and isinstance(data["timestamp"], str):
            data["timestamp"] = datetime.fromisoformat(data["timestamp"])
        if "expires_at" in data and data["expires_at"]:
            data["expires_at"] = datetime.fromisoformat(data["expires_at"])
        
        # Convert string values back to enums
        if "qos" in data and isinstance(data["qos"], int):
            data["qos"] = QoSLevel(data["qos"])
        if "message_type" in data and isinstance(data["message_type"], str):
            data["message_type"] = MessageType(data["message_type"])
        if "compression" in data and isinstance(data["compression"], str):
            data["compression"] = CompressionType(data["compression"])
        
        return cls(**data)


@dataclass
class Message:
    """Core message class for the broker."""
    
    headers: MessageHeaders
    payload: bytes = b""
    
    def __post_init__(self):
        """Validate message after initialization."""
        if not self.headers.topic and self.headers.message_type != MessageType.HEARTBEAT:
            raise ValueError("Topic is required for non-heartbeat messages")
        
        if self.headers.qos == QoSLevel.EXACTLY_ONCE:
            raise NotImplementedError("Exactly-once delivery not yet implemented")
    
    @classmethod
    def create(
        cls,
        topic: str,
        payload: Union[str, bytes, Dict[str, Any]],
        qos: QoSLevel = QoSLevel.AT_MOST_ONCE,
        message_type: MessageType = MessageType.PUBLISH,
        correlation_id: Optional[str] = None,
        reply_to: Optional[str] = None,
        content_type: str = "application/json",
        compression: CompressionType = CompressionType.NONE,
        **kwargs
    ) -> "Message":
        """Create a new message with the given parameters."""
        
        # Convert payload to bytes
        if isinstance(payload, str):
            payload_bytes = payload.encode("utf-8")
        elif isinstance(payload, dict):
            if content_type == "application/json":
                payload_bytes = json.dumps(payload).encode("utf-8")
            else:
                raise ValueError(f"Unsupported content type for dict payload: {content_type}")
        elif isinstance(payload, bytes):
            payload_bytes = payload
        else:
            raise ValueError(f"Unsupported payload type: {type(payload)}")
        
        # Apply compression if requested
        if compression != CompressionType.NONE:
            payload_bytes = cls._compress_payload(payload_bytes, compression)
        
        # Create headers
        headers = MessageHeaders(
            topic=topic,
            qos=qos,
            message_type=message_type,
            correlation_id=correlation_id,
            reply_to=reply_to,
            content_type=content_type,
            compression=compression,
            **kwargs
        )
        
        return cls(headers=headers, payload=payload_bytes)
    
    @staticmethod
    def _compress_payload(payload: bytes, compression: CompressionType) -> bytes:
        """Compress payload using the specified compression type."""
        if compression == CompressionType.ZLIB:
            return zlib.compress(payload)
        elif compression == CompressionType.LZ4:
            return lz4.frame.compress(payload)
        elif compression == CompressionType.NONE:
            return payload
        else:
            raise ValueError(f"Unsupported compression type: {compression}")
    
    @staticmethod
    def _decompress_payload(payload: bytes, compression: CompressionType) -> bytes:
        """Decompress payload using the specified compression type."""
        if compression == CompressionType.ZLIB:
            return zlib.decompress(payload)
        elif compression == CompressionType.LZ4:
            return lz4.frame.decompress(payload)
        elif compression == CompressionType.NONE:
            return payload
        else:
            raise ValueError(f"Unsupported compression type: {compression}")
    
    def decompress_payload(self) -> bytes:
        """Decompress the message payload."""
        return self._decompress_payload(self.payload, self.headers.compression)
    
    def get_payload_as_string(self) -> str:
        """Get payload as string, decompressing if necessary."""
        decompressed = self.decompress_payload()
        return decompressed.decode(self.headers.content_encoding)
    
    def get_payload_as_dict(self) -> Dict[str, Any]:
        """Get payload as dictionary, decompressing and parsing if necessary."""
        if self.headers.content_type != "application/json":
            raise ValueError(f"Cannot get payload as dict for content type: {self.headers.content_type}")
        
        payload_str = self.get_payload_as_string()
        return json.loads(payload_str)
    
    def is_expired(self) -> bool:
        """Check if the message has expired."""
        if self.headers.expires_at is None:
            return False
        return datetime.now(timezone.utc) > self.headers.expires_at
    
    def size(self) -> int:
        """Get the total size of the message in bytes."""
        return len(self.serialize())
    
    def serialize(self, format: str = "msgpack") -> bytes:
        """Serialize the message to bytes."""
        headers_dict = self.headers.to_dict()
        
        if format == "msgpack":
            if msgpack is None:
                raise ImportError("msgpack is required for msgpack serialization")
            data = {
                "headers": headers_dict,
                "payload": self.payload
            }
            return msgpack.packb(data, use_bin_type=True)
        elif format == "json":
            data = {
                "headers": headers_dict,
                "payload": self.payload.decode("latin1")
            }
            return json.dumps(data).encode("utf-8")
        else:
            raise ValueError(f"Unsupported serialization format: {format}")
    
    @classmethod
    def deserialize(cls, data: bytes, format: str = "msgpack") -> "Message":
        """Deserialize message from bytes."""
        if format == "msgpack":
            if msgpack is None:
                raise ImportError("msgpack is required for msgpack deserialization")
            unpacked = msgpack.unpackb(data, raw=False)
            payload = unpacked["payload"]
            if isinstance(payload, str):
                payload = payload.encode("latin1")
        elif format == "json":
            unpacked = json.loads(data.decode("utf-8"))
            payload = unpacked["payload"].encode("latin1")
        else:
            raise ValueError(f"Unsupported serialization format: {format}")
        
        headers = MessageHeaders.from_dict(unpacked["headers"])
        return cls(headers=headers, payload=payload)
    
    def copy(self) -> "Message":
        """Create a copy of the message with a new message ID."""
        new_headers = MessageHeaders.from_dict(self.headers.to_dict())
        new_headers.message_id = str(uuid.uuid4())
        return Message(headers=new_headers, payload=self.payload)
    
    def create_reply(self, reply_payload: Union[str, bytes, Dict[str, Any]], **kwargs) -> "Message":
        """Create a reply message to this message."""
        if not self.headers.correlation_id:
            raise ValueError("Cannot create reply to message without correlation ID")
        
        return Message.create(
            topic=self.headers.reply_to or f"{self.headers.topic}.reply",
            payload=reply_payload,
            qos=self.headers.qos,
            message_type=MessageType.REPLY,
            correlation_id=self.headers.correlation_id,
            **kwargs
        )
    
    def create_ack(self) -> "Message":
        """Create an acknowledgment message for this message."""
        if not self.headers.message_id:
            raise ValueError("Cannot create ack for message without message ID")
        
        return Message.create(
            topic=self.headers.reply_to or f"{self.headers.topic}.ack",
            payload={"acknowledged": True, "message_id": self.headers.message_id},
            qos=QoSLevel.AT_MOST_ONCE,
            message_type=MessageType.ACK,
            correlation_id=self.headers.correlation_id,
        )
    
    def create_nack(self, reason: str = "") -> "Message":
        """Create a negative acknowledgment message for this message."""
        if not self.headers.message_id:
            raise ValueError("Cannot create nack for message without message ID")
        
        return Message.create(
            topic=self.headers.reply_to or f"{self.headers.topic}.nack",
            payload={"acknowledged": False, "message_id": self.headers.message_id, "reason": reason},
            qos=QoSLevel.AT_MOST_ONCE,
            message_type=MessageType.NACK,
            correlation_id=self.headers.correlation_id,
        )
    
    def __str__(self) -> str:
        """String representation of the message."""
        return f"Message(id={self.headers.message_id}, topic={self.headers.topic}, type={self.headers.message_type.value})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the message."""
        return (f"Message(headers={self.headers}, "
                f"payload_size={len(self.payload)} bytes, "
                f"compressed={self.headers.compression.value})")


class MessageFactory:
    """Factory class for creating different types of messages."""
    
    @staticmethod
    def create_publish_message(
        topic: str,
        payload: Union[str, bytes, Dict[str, Any]],
        qos: QoSLevel = QoSLevel.AT_MOST_ONCE,
        **kwargs
    ) -> Message:
        """Create a publish message."""
        return Message.create(
            topic=topic,
            payload=payload,
            qos=qos,
            message_type=MessageType.PUBLISH,
            **kwargs
        )
    
    @staticmethod
    def create_request_message(
        topic: str,
        payload: Union[str, bytes, Dict[str, Any]],
        reply_to: str,
        qos: QoSLevel = QoSLevel.AT_LEAST_ONCE,
        timeout: Optional[float] = None,
        **kwargs
    ) -> Message:
        """Create a request message."""
        correlation_id = str(uuid.uuid4())
        headers = {"correlation_id": correlation_id, "reply_to": reply_to}
        
        if timeout:
            headers["expires_at"] = datetime.now(timezone.utc) + timedelta(seconds=timeout)
        
        return Message.create(
            topic=topic,
            payload=payload,
            qos=qos,
            message_type=MessageType.REQUEST,
            **headers,
            **kwargs
        )
    
    @staticmethod
    def create_heartbeat_message(node_id: str, **kwargs) -> Message:
        """Create a heartbeat message."""
        return Message.create(
            topic="system.heartbeat",
            payload={"node_id": node_id, "timestamp": datetime.now(timezone.utc).isoformat()},
            qos=QoSLevel.AT_MOST_ONCE,
            message_type=MessageType.HEARTBEAT,
            **kwargs
        )