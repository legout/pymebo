"""
Stream client for the message broker.

This module provides the stream client implementation for JetStream-like
functionality, including persistent streams, consumers, and message retention.
"""

import asyncio
import logging
import time
from typing import Optional, Dict, Any, List, Union, Callable
from dataclasses import dataclass, field
from enum import Enum

from .base import BaseClient, ClientError, ConnectionError
from ..broker.core.message import Message, MessageHeaders, QoSLevel, MessageType, MessageFactory
from ..broker.core.protocol import FrameType

logger = logging.getLogger(__name__)


class StreamState(Enum):
    """Stream states."""
    ACTIVE = "active"
    INACTIVE = "inactive"
    DRAINING = "draining"
    DELETED = "deleted"


class ConsumerState(Enum):
    """Consumer states."""
    ACTIVE = "active"
    INACTIVE = "inactive"
    PAUSED = "paused"
    DELETED = "deleted"


@dataclass
class RetentionPolicy:
    """Message retention policy for streams."""
    
    # Retention by message count
    max_msgs: Optional[int] = None
    
    # Retention by time
    max_age: Optional[float] = None  # seconds
    
    # Retention by storage size
    max_bytes: Optional[int] = None
    
    # Discard policy (when limits are reached)
    discard_new: bool = False  # False = discard old, True = discard new
    
    def __post_init__(self):
        """Validate retention policy after initialization."""
        if self.max_msgs is not None and self.max_msgs <= 0:
            raise ValueError("max_msgs must be positive")
        if self.max_age is not None and self.max_age <= 0:
            raise ValueError("max_age must be positive")
        if self.max_bytes is not None and self.max_bytes <= 0:
            raise ValueError("max_bytes must be positive")


@dataclass
class StreamConfig:
    """Configuration for creating streams."""
    
    name: str
    subjects: List[str]
    retention: RetentionPolicy = field(default_factory=RetentionPolicy)
    storage_backend: str = "file"  # file, memory
    replicas: int = 1
    duplicate_window: float = 2.0  # seconds
    
    def __post_init__(self):
        """Validate stream configuration after initialization."""
        if not self.name:
            raise ValueError("Stream name cannot be empty")
        if not self.subjects:
            raise ValueError("At least one subject is required")
        if self.replicas < 1:
            raise ValueError("replicas must be at least 1")
        if self.duplicate_window < 0:
            raise ValueError("duplicate_window must be non-negative")


@dataclass
class ConsumerConfig:
    """Configuration for creating consumers."""
    
    stream_name: str
    name: Optional[str] = None
    durable_name: Optional[str] = None
    deliver_policy: str = "all"  # all, last, new, by_start_sequence, by_start_time
    opt_start_seq: Optional[int] = None
    opt_start_time: Optional[float] = None
    ack_policy: str = "explicit"  # explicit, none, all
    ack_wait: float = 30.0  # seconds
    max_deliver: int = -1  # -1 for unlimited
    filter_subject: Optional[str] = None
    replay_policy: str = "instant"  # instant, original
    rate_limit_bps: Optional[int] = None  # bytes per second
    
    def __post_init__(self):
        """Validate consumer configuration after initialization."""
        if not self.stream_name:
            raise ValueError("Stream name cannot be empty")
        if self.ack_wait <= 0:
            raise ValueError("ack_wait must be positive")
        if self.max_deliver < -1:
            raise ValueError("max_deliver must be -1 or positive")
        if self.rate_limit_bps is not None and self.rate_limit_bps < 0:
            raise ValueError("rate_limit_bps must be non-negative")


@dataclass
class StreamInfo:
    """Information about a stream."""
    
    name: str
    state: StreamState
    config: StreamConfig
    created: float
    message_count: int
    byte_count: int
    first_sequence: int
    last_sequence: int
    consumer_count: int
    deleted: bool = False
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "name": self.name,
            "state": self.state.value,
            "config": {
                "name": self.config.name,
                "subjects": self.config.subjects,
                "retention": {
                    "max_msgs": self.config.retention.max_msgs,
                    "max_age": self.config.retention.max_age,
                    "max_bytes": self.config.retention.max_bytes,
                    "discard_new": self.config.retention.discard_new,
                },
                "storage_backend": self.config.storage_backend,
                "replicas": self.config.replicas,
                "duplicate_window": self.config.duplicate_window,
            },
            "created": self.created,
            "message_count": self.message_count,
            "byte_count": self.byte_count,
            "first_sequence": self.first_sequence,
            "last_sequence": self.last_sequence,
            "consumer_count": self.consumer_count,
            "deleted": self.deleted,
        }


@dataclass
class ConsumerInfo:
    """Information about a consumer."""
    
    stream_name: str
    name: str
    state: ConsumerState
    config: ConsumerConfig
    created: float
    delivered: int
    ack_floor: int
    pending: int
    redelivered: int
    deleted: bool = False
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary representation."""
        return {
            "stream_name": self.stream_name,
            "name": self.name,
            "state": self.state.value,
            "config": {
                "stream_name": self.config.stream_name,
                "name": self.config.name,
                "durable_name": self.config.durable_name,
                "deliver_policy": self.config.deliver_policy,
                "opt_start_seq": self.config.opt_start_seq,
                "opt_start_time": self.config.opt_start_time,
                "ack_policy": self.config.ack_policy,
                "ack_wait": self.config.ack_wait,
                "max_deliver": self.config.max_deliver,
                "filter_subject": self.config.filter_subject,
                "replay_policy": self.config.replay_policy,
                "rate_limit_bps": self.config.rate_limit_bps,
            },
            "created": self.created,
            "delivered": self.delivered,
            "ack_floor": self.ack_floor,
            "pending": self.pending,
            "redelivered": self.redelivered,
            "deleted": self.deleted,
        }


class StreamClient(BaseClient):
    """Stream client for JetStream-like functionality."""
    
    def __init__(self, *args, **kwargs):
        """Initialize the stream client."""
        super().__init__(*args, **kwargs)
        
        # Stream management
        self._streams: Dict[str, StreamInfo] = {}
        self._consumers: Dict[str, Dict[str, ConsumerInfo]] = {}  # stream_name -> consumer_name -> ConsumerInfo
        
        # Message handlers
        self._stream_message_handlers: Dict[str, Callable[[Message], Any]] = {}
        
        # Stream statistics
        self.stream_stats = {
            "streams_created": 0,
            "streams_deleted": 0,
            "consumers_created": 0,
            "consumers_deleted": 0,
            "messages_published": 0,
            "messages_consumed": 0,
            "bytes_published": 0,
            "bytes_consumed": 0,
            "stream_errors": 0,
        }
        
        logger.info("StreamClient initialized", client_id=self.client_id)
    
    async def add_stream(self, config: StreamConfig) -> StreamInfo:
        """Add a new stream.
        
        Args:
            config: Stream configuration
            
        Returns:
            Information about the created stream
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send add stream frame
            add_stream_frame = self.protocol_handler.create_add_stream_frame(config)
            await self.protocol_handler.write_frame(self.writer, add_stream_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to add stream: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            stream_info_data = await self.protocol_handler.handle_frame(response_frame)
            stream_info = StreamInfo(
                name=stream_info_data["name"],
                state=StreamState.ACTIVE,
                config=config,
                created=stream_info_data.get("created", time.time()),
                message_count=stream_info_data.get("message_count", 0),
                byte_count=stream_info_data.get("byte_count", 0),
                first_sequence=stream_info_data.get("first_sequence", 0),
                last_sequence=stream_info_data.get("last_sequence", 0),
                consumer_count=stream_info_data.get("consumer_count", 0),
            )
            
            # Store stream info
            self._streams[config.name] = stream_info
            self._consumers[config.name] = {}
            
            # Update statistics
            self.stream_stats["streams_created"] += 1
            
            logger.info("Stream added",
                       client_id=self.client_id,
                       stream_name=config.name,
                       subjects=config.subjects)
            
            return stream_info
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error adding stream",
                        client_id=self.client_id,
                        stream_name=config.name,
                        error=str(e))
            raise ClientError(f"Failed to add stream: {e}")
    
    async def delete_stream(self, stream_name: str) -> bool:
        """Delete a stream.
        
        Args:
            stream_name: Name of the stream to delete
            
        Returns:
            True if the stream was deleted, False if it didn't exist
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        if stream_name not in self._streams:
            return False
        
        try:
            # Send delete stream frame
            delete_stream_frame = self.protocol_handler.create_delete_stream_frame(stream_name)
            await self.protocol_handler.write_frame(self.writer, delete_stream_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to delete stream: {error_data.get('message', 'Unknown error')}")
            
            # Remove stream info
            self._streams.pop(stream_name, None)
            self._consumers.pop(stream_name, None)
            
            # Update statistics
            self.stream_stats["streams_deleted"] += 1
            
            logger.info("Stream deleted",
                       client_id=self.client_id,
                       stream_name=stream_name)
            
            return True
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error deleting stream",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        error=str(e))
            raise ClientError(f"Failed to delete stream: {e}")
    
    async def get_stream_info(self, stream_name: str) -> Optional[StreamInfo]:
        """Get information about a stream.
        
        Args:
            stream_name: Name of the stream
            
        Returns:
            Stream information or None if not found
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        if stream_name in self._streams:
            return self._streams[stream_name]
        
        try:
            # Send get stream info frame
            get_stream_frame = self.protocol_handler.create_get_stream_frame(stream_name)
            await self.protocol_handler.write_frame(self.writer, get_stream_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                if "not found" in error_data.get("message", "").lower():
                    return None
                raise ClientError(f"Failed to get stream info: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            stream_info_data = await self.protocol_handler.handle_frame(response_frame)
            
            # Create stream info
            stream_info = StreamInfo(
                name=stream_info_data["name"],
                state=StreamState(stream_info_data.get("state", "active")),
                config=StreamConfig(
                    name=stream_info_data["config"]["name"],
                    subjects=stream_info_data["config"]["subjects"],
                    retention=RetentionPolicy(
                        max_msgs=stream_info_data["config"]["retention"].get("max_msgs"),
                        max_age=stream_info_data["config"]["retention"].get("max_age"),
                        max_bytes=stream_info_data["config"]["retention"].get("max_bytes"),
                        discard_new=stream_info_data["config"]["retention"].get("discard_new", False),
                    ),
                    storage_backend=stream_info_data["config"].get("storage_backend", "file"),
                    replicas=stream_info_data["config"].get("replicas", 1),
                    duplicate_window=stream_info_data["config"].get("duplicate_window", 2.0),
                ),
                created=stream_info_data.get("created", time.time()),
                message_count=stream_info_data.get("message_count", 0),
                byte_count=stream_info_data.get("byte_count", 0),
                first_sequence=stream_info_data.get("first_sequence", 0),
                last_sequence=stream_info_data.get("last_sequence", 0),
                consumer_count=stream_info_data.get("consumer_count", 0),
                deleted=stream_info_data.get("deleted", False),
            )
            
            # Store stream info
            self._streams[stream_name] = stream_info
            if stream_name not in self._consumers:
                self._consumers[stream_name] = {}
            
            return stream_info
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error getting stream info",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        error=str(e))
            raise ClientError(f"Failed to get stream info: {e}")
    
    async def list_streams(self) -> List[StreamInfo]:
        """List all streams.
        
        Returns:
            List of stream information
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send list streams frame
            list_streams_frame = self.protocol_handler.create_list_streams_frame()
            await self.protocol_handler.write_frame(self.writer, list_streams_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to list streams: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            streams_data = await self.protocol_handler.handle_frame(response_frame)
            
            # Update stream info
            streams = []
            for stream_data in streams_data:
                stream_name = stream_data["name"]
                
                # Create stream info
                stream_info = StreamInfo(
                    name=stream_name,
                    state=StreamState(stream_data.get("state", "active")),
                    config=StreamConfig(
                        name=stream_data["config"]["name"],
                        subjects=stream_data["config"]["subjects"],
                        retention=RetentionPolicy(
                            max_msgs=stream_data["config"]["retention"].get("max_msgs"),
                            max_age=stream_data["config"]["retention"].get("max_age"),
                            max_bytes=stream_data["config"]["retention"].get("max_bytes"),
                            discard_new=stream_data["config"]["retention"].get("discard_new", False),
                        ),
                        storage_backend=stream_data["config"].get("storage_backend", "file"),
                        replicas=stream_data["config"].get("replicas", 1),
                        duplicate_window=stream_data["config"].get("duplicate_window", 2.0),
                    ),
                    created=stream_data.get("created", time.time()),
                    message_count=stream_data.get("message_count", 0),
                    byte_count=stream_data.get("byte_count", 0),
                    first_sequence=stream_data.get("first_sequence", 0),
                    last_sequence=stream_data.get("last_sequence", 0),
                    consumer_count=stream_data.get("consumer_count", 0),
                    deleted=stream_data.get("deleted", False),
                )
                
                # Store stream info
                self._streams[stream_name] = stream_info
                if stream_name not in self._consumers:
                    self._consumers[stream_name] = {}
                
                streams.append(stream_info)
            
            return streams
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error listing streams",
                        client_id=self.client_id,
                        error=str(e))
            raise ClientError(f"Failed to list streams: {e}")
    
    async def add_consumer(self, config: ConsumerConfig) -> ConsumerInfo:
        """Add a new consumer.
        
        Args:
            config: Consumer configuration
            
        Returns:
            Information about the created consumer
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send add consumer frame
            add_consumer_frame = self.protocol_handler.create_add_consumer_frame(config)
            await self.protocol_handler.write_frame(self.writer, add_consumer_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to add consumer: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            consumer_info_data = await self.protocol_handler.handle_frame(response_frame)
            consumer_info = ConsumerInfo(
                stream_name=consumer_info_data["stream_name"],
                name=consumer_info_data["name"],
                state=ConsumerState.ACTIVE,
                config=config,
                created=consumer_info_data.get("created", time.time()),
                delivered=consumer_info_data.get("delivered", 0),
                ack_floor=consumer_info_data.get("ack_floor", 0),
                pending=consumer_info_data.get("pending", 0),
                redelivered=consumer_info_data.get("redelivered", 0),
            )
            
            # Store consumer info
            if config.stream_name not in self._consumers:
                self._consumers[config.stream_name] = {}
            self._consumers[config.stream_name][consumer_info.name] = consumer_info
            
            # Update stream consumer count
            if config.stream_name in self._streams:
                self._streams[config.stream_name].consumer_count += 1
            
            # Update statistics
            self.stream_stats["consumers_created"] += 1
            
            logger.info("Consumer added",
                       client_id=self.client_id,
                       stream_name=config.stream_name,
                       consumer_name=consumer_info.name)
            
            return consumer_info
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error adding consumer",
                        client_id=self.client_id,
                        stream_name=config.stream_name,
                        error=str(e))
            raise ClientError(f"Failed to add consumer: {e}")
    
    async def delete_consumer(self, stream_name: str, consumer_name: str) -> bool:
        """Delete a consumer.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            
        Returns:
            True if the consumer was deleted, False if it didn't exist
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        if stream_name not in self._consumers or consumer_name not in self._consumers[stream_name]:
            return False
        
        try:
            # Send delete consumer frame
            delete_consumer_frame = self.protocol_handler.create_delete_consumer_frame(
                stream_name, consumer_name
            )
            await self.protocol_handler.write_frame(self.writer, delete_consumer_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to delete consumer: {error_data.get('message', 'Unknown error')}")
            
            # Remove consumer info
            self._consumers[stream_name].pop(consumer_name, None)
            
            # Update stream consumer count
            if stream_name in self._streams:
                self._streams[stream_name].consumer_count -= 1
            
            # Update statistics
            self.stream_stats["consumers_deleted"] += 1
            
            logger.info("Consumer deleted",
                       client_id=self.client_id,
                       stream_name=stream_name,
                       consumer_name=consumer_name)
            
            return True
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error deleting consumer",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        error=str(e))
            raise ClientError(f"Failed to delete consumer: {e}")
    
    async def get_consumer_info(self, stream_name: str, consumer_name: str) -> Optional[ConsumerInfo]:
        """Get information about a consumer.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            
        Returns:
            Consumer information or None if not found
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        if stream_name in self._consumers and consumer_name in self._consumers[stream_name]:
            return self._consumers[stream_name][consumer_name]
        
        try:
            # Send get consumer info frame
            get_consumer_frame = self.protocol_handler.create_get_consumer_frame(
                stream_name, consumer_name
            )
            await self.protocol_handler.write_frame(self.writer, get_consumer_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                if "not found" in error_data.get("message", "").lower():
                    return None
                raise ClientError(f"Failed to get consumer info: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            consumer_info_data = await self.protocol_handler.handle_frame(response_frame)
            
            # Create consumer info
            consumer_info = ConsumerInfo(
                stream_name=consumer_info_data["stream_name"],
                name=consumer_info_data["name"],
                state=ConsumerState(consumer_info_data.get("state", "active")),
                config=ConsumerConfig(
                    stream_name=consumer_info_data["config"]["stream_name"],
                    name=consumer_info_data["config"].get("name"),
                    durable_name=consumer_info_data["config"].get("durable_name"),
                    deliver_policy=consumer_info_data["config"].get("deliver_policy", "all"),
                    opt_start_seq=consumer_info_data["config"].get("opt_start_seq"),
                    opt_start_time=consumer_info_data["config"].get("opt_start_time"),
                    ack_policy=consumer_info_data["config"].get("ack_policy", "explicit"),
                    ack_wait=consumer_info_data["config"].get("ack_wait", 30.0),
                    max_deliver=consumer_info_data["config"].get("max_deliver", -1),
                    filter_subject=consumer_info_data["config"].get("filter_subject"),
                    replay_policy=consumer_info_data["config"].get("replay_policy", "instant"),
                    rate_limit_bps=consumer_info_data["config"].get("rate_limit_bps"),
                ),
                created=consumer_info_data.get("created", time.time()),
                delivered=consumer_info_data.get("delivered", 0),
                ack_floor=consumer_info_data.get("ack_floor", 0),
                pending=consumer_info_data.get("pending", 0),
                redelivered=consumer_info_data.get("redelivered", 0),
                deleted=consumer_info_data.get("deleted", False),
            )
            
            # Store consumer info
            if stream_name not in self._consumers:
                self._consumers[stream_name] = {}
            self._consumers[stream_name][consumer_name] = consumer_info
            
            return consumer_info
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error getting consumer info",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        error=str(e))
            raise ClientError(f"Failed to get consumer info: {e}")
    
    async def list_consumers(self, stream_name: str) -> List[ConsumerInfo]:
        """List all consumers for a stream.
        
        Args:
            stream_name: Name of the stream
            
        Returns:
            List of consumer information
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send list consumers frame
            list_consumers_frame = self.protocol_handler.create_list_consumers_frame(stream_name)
            await self.protocol_handler.write_frame(self.writer, list_consumers_frame)
            
            # Wait for response
            response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to list consumers: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            consumers_data = await self.protocol_handler.handle_frame(response_frame)
            
            # Update consumer info
            consumers = []
            for consumer_data in consumers_data:
                consumer_name = consumer_data["name"]
                
                # Create consumer info
                consumer_info = ConsumerInfo(
                    stream_name=consumer_data["stream_name"],
                    name=consumer_name,
                    state=ConsumerState(consumer_data.get("state", "active")),
                    config=ConsumerConfig(
                        stream_name=consumer_data["config"]["stream_name"],
                        name=consumer_data["config"].get("name"),
                        durable_name=consumer_data["config"].get("durable_name"),
                        deliver_policy=consumer_data["config"].get("deliver_policy", "all"),
                        opt_start_seq=consumer_data["config"].get("opt_start_seq"),
                        opt_start_time=consumer_data["config"].get("opt_start_time"),
                        ack_policy=consumer_data["config"].get("ack_policy", "explicit"),
                        ack_wait=consumer_data["config"].get("ack_wait", 30.0),
                        max_deliver=consumer_data["config"].get("max_deliver", -1),
                        filter_subject=consumer_data["config"].get("filter_subject"),
                        replay_policy=consumer_data["config"].get("replay_policy", "instant"),
                        rate_limit_bps=consumer_data["config"].get("rate_limit_bps"),
                    ),
                    created=consumer_data.get("created", time.time()),
                    delivered=consumer_data.get("delivered", 0),
                    ack_floor=consumer_data.get("ack_floor", 0),
                    pending=consumer_data.get("pending", 0),
                    redelivered=consumer_data.get("redelivered", 0),
                    deleted=consumer_data.get("deleted", False),
                )
                
                # Store consumer info
                if stream_name not in self._consumers:
                    self._consumers[stream_name] = {}
                self._consumers[stream_name][consumer_name] = consumer_info
                
                consumers.append(consumer_info)
            
            return consumers
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error listing consumers",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        error=str(e))
            raise ClientError(f"Failed to list consumers: {e}")
    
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
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Create message
            if isinstance(data, str):
                payload = data.encode('utf-8')
            elif isinstance(data, dict):
                import json
                payload = json.dumps(data).encode('utf-8')
            elif isinstance(data, bytes):
                payload = data
            else:
                raise ValueError(f"Unsupported data type: {type(data)}")
            
            headers = MessageHeaders(
                message_id=MessageFactory.generate_message_id(),
                topic=subject,
                message_type=MessageType.DATA,
                qos=QoSLevel.AT_LEAST_ONCE if wait_for_ack else QoSLevel.AT_MOST_ONCE,
                timestamp=time.time(),
            )
            
            message = Message(headers=headers, payload=payload)
            
            # Send publish to stream frame
            publish_frame = self.protocol_handler.create_publish_to_stream_frame(
                stream_name, message
            )
            await self.protocol_handler.write_frame(self.writer, publish_frame)
            
            # Update statistics
            self.stream_stats["messages_published"] += 1
            self.stream_stats["bytes_published"] += len(payload)
            
            # Wait for acknowledgment if requested
            if wait_for_ack:
                response_frame = await self.protocol_handler.read_frame(self.reader)
                
                if response_frame.frame_type == FrameType.ERROR:
                    error_data = await self.protocol_handler.handle_frame(response_frame)
                    raise ClientError(f"Failed to publish to stream: {error_data.get('message', 'Unknown error')}")
                
                ack_data = await self.protocol_handler.handle_frame(response_frame)
                return ack_data
            
            return None
            
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error publishing to stream",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        subject=subject,
                        error=str(e))
            raise ClientError(f"Failed to publish to stream: {e}")
    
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
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send consume from stream frame
            consume_frame = self.protocol_handler.create_consume_from_stream_frame(
                stream_name, consumer_name, batch_size
            )
            await self.protocol_handler.write_frame(self.writer, consume_frame)
            
            # Wait for response
            if timeout:
                response_frame = await asyncio.wait_for(
                    self.protocol_handler.read_frame(self.reader),
                    timeout=timeout
                )
            else:
                response_frame = await self.protocol_handler.read_frame(self.reader)
            
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ClientError(f"Failed to consume from stream: {error_data.get('message', 'Unknown error')}")
            
            # Parse response
            messages_data = await self.protocol_handler.handle_frame(response_frame)
            
            # Process messages
            messages = []
            for message_data in messages_data:
                # Create message
                headers = MessageHeaders(
                    message_id=message_data["headers"]["message_id"],
                    topic=message_data["headers"]["topic"],
                    message_type=MessageType(message_data["headers"]["message_type"]),
                    qos=QoSLevel(message_data["headers"]["qos"]),
                    timestamp=message_data["headers"]["timestamp"],
                    sequence_id=message_data["headers"].get("sequence_id"),
                    stream_name=message_data["headers"].get("stream_name"),
                    consumer_name=message_data["headers"].get("consumer_name"),
                )
                
                message = Message(headers=headers, payload=message_data["payload"])
                messages.append(message)
                
                # Update statistics
                self.stream_stats["messages_consumed"] += 1
                self.stream_stats["bytes_consumed"] += len(message.payload)
                
                # Call message handler
                try:
                    if asyncio.iscoroutinefunction(message_handler):
                        await message_handler(message)
                    else:
                        message_handler(message)
                except Exception as e:
                    logger.error("Error in stream message handler",
                                client_id=self.client_id,
                                stream_name=stream_name,
                                consumer_name=consumer_name,
                                message_id=message.headers.message_id,
                                error=str(e))
            
            return messages
            
        except asyncio.TimeoutError:
            return []
        except Exception as e:
            self.stream_stats["stream_errors"] += 1
            logger.error("Error consuming from stream",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        error=str(e))
            raise ClientError(f"Failed to consume from stream: {e}")
    
    async def ack_stream_message(self, stream_name: str, consumer_name: str, sequence_id: int) -> None:
        """Acknowledge a message from a stream.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            sequence_id: Sequence ID of the message
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send ack stream message frame
            ack_frame = self.protocol_handler.create_ack_stream_message_frame(
                stream_name, consumer_name, sequence_id
            )
            await self.protocol_handler.write_frame(self.writer, ack_frame)
            
            logger.debug("Stream message acknowledged",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        sequence_id=sequence_id)
            
        except Exception as e:
            logger.error("Error acknowledging stream message",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        sequence_id=sequence_id,
                        error=str(e))
            raise ClientError(f"Failed to acknowledge stream message: {e}")
    
    async def nack_stream_message(self, stream_name: str, consumer_name: str, sequence_id: int) -> None:
        """Negative acknowledge a message from a stream.
        
        Args:
            stream_name: Name of the stream
            consumer_name: Name of the consumer
            sequence_id: Sequence ID of the message
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Send nack stream message frame
            nack_frame = self.protocol_handler.create_nack_stream_message_frame(
                stream_name, consumer_name, sequence_id
            )
            await self.protocol_handler.write_frame(self.writer, nack_frame)
            
            logger.debug("Stream message negatively acknowledged",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        sequence_id=sequence_id)
            
        except Exception as e:
            logger.error("Error negatively acknowledging stream message",
                        client_id=self.client_id,
                        stream_name=stream_name,
                        consumer_name=consumer_name,
                        sequence_id=sequence_id,
                        error=str(e))
            raise ClientError(f"Failed to negatively acknowledge stream message: {e}")
    
    def get_stream_stats(self) -> Dict[str, Any]:
        """Get stream statistics.
        
        Returns:
            Dictionary with stream statistics
        """
        return {
            **self.stream_stats,
            "stream_count": len(self._streams),
            "consumer_count": sum(len(consumers) for consumers in self._consumers.values()),
        }
    
    def get_stats(self) -> Dict[str, Any]:
        """Get client statistics including stream stats.
        
        Returns:
            Dictionary with client statistics
        """
        stats = super().get_stats()
        stats["stream_stats"] = self.get_stream_stats()
        stats["streams"] = [stream.to_dict() for stream in self._streams.values()]
        
        consumers = []
        for stream_consumers in self._consumers.values():
            for consumer in stream_consumers.values():
                consumers.append(consumer.to_dict())
        stats["consumers"] = consumers
        
        return stats
    
    def __str__(self) -> str:
        """String representation of the stream client."""
        return f"StreamClient(client_id={self.client_id}, state={self.state.value}, streams={len(self._streams)})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the stream client."""
        return (f"StreamClient(client_id={self.client_id}, "
                f"state={self.state.value}, "
                f"host={self.host}:{self.port}, "
                f"streams={len(self._streams)}, "
                f"consumers={sum(len(consumers) for consumers in self._consumers.values())}, "
                f"published={self.stream_stats['messages_published']}, "
                f"consumed={self.stream_stats['messages_consumed']})")