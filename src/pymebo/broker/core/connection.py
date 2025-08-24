"""
Connection manager for the message broker.

This module handles client connections, session management, authentication,
and connection lifecycle events.
"""

import asyncio
import uuid
import time
import weakref
from typing import Dict, Set, Optional, Callable, Any, List
from dataclasses import dataclass, field
from enum import Enum
import logging
import json

from .protocol import ProtocolHandler, ProtocolFrame, FrameType, ProtocolError
from .message import Message, MessageHeaders, QoSLevel, MessageType

logger = logging.getLogger(__name__)


class ConnectionState(Enum):
    """Connection states."""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    AUTHENTICATED = "authenticated"
    DISCONNECTING = "disconnecting"


class ConnectionError(Exception):
    """Connection-related errors."""
    pass


@dataclass
class ClientInfo:
    """Information about a connected client."""
    client_id: str
    connection_id: str
    remote_address: str
    connected_at: float
    last_activity: float
    protocol_version: str
    user_id: Optional[str] = None
    auth_token: Optional[str] = None
    subscriptions: Set[str] = field(default_factory=set)
    pending_messages: Dict[str, Message] = field(default_factory=dict)
    message_count: int = 0
    bytes_sent: int = 0
    bytes_received: int = 0
    
    def update_activity(self):
        """Update the last activity timestamp."""
        self.last_activity = time.time()
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert client info to dictionary."""
        return {
            "client_id": self.client_id,
            "connection_id": self.connection_id,
            "remote_address": self.remote_address,
            "connected_at": self.connected_at,
            "last_activity": self.last_activity,
            "protocol_version": self.protocol_version,
            "user_id": self.user_id,
            "subscription_count": len(self.subscriptions),
            "message_count": self.message_count,
            "bytes_sent": self.bytes_sent,
            "bytes_received": self.bytes_received,
        }


class Connection:
    """Represents a client connection."""
    
    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        protocol_handler: ProtocolHandler,
        connection_id: Optional[str] = None
    ):
        """Initialize a connection.
        
        Args:
            reader: The stream reader
            writer: The stream writer
            protocol_handler: The protocol handler for this connection
            connection_id: Optional connection ID (generated if not provided)
        """
        self.reader = reader
        self.writer = writer
        self.protocol_handler = protocol_handler
        self.connection_id = connection_id or str(uuid.uuid4())
        
        # Get remote address
        self.remote_address = writer.get_extra_info("peername")[0] if writer.get_extra_info("peername") else "unknown"
        
        # Connection state
        self.state = ConnectionState.CONNECTING
        self.client_info: Optional[ClientInfo] = None
        self.is_closing = False
        
        # Message handlers
        self.message_handlers: Dict[FrameType, Callable] = {}
        self.disconnect_handlers: List[Callable] = []
        
        # Statistics
        self.connected_at = time.time()
        self.last_activity = self.connected_at
        self.messages_received = 0
        self.messages_sent = 0
        self.bytes_received = 0
        self.bytes_sent = 0
        
        # Background tasks
        self._read_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        # Ping every 15s, consider stale after 45s of inactivity
        self._ping_interval = 15.0  # seconds
        self._ping_timeout = 45.0  # seconds
        
        logger.info(f"Connection {self.connection_id} created from {self.remote_address}")
    
    async def start(self):
        """Start the connection processing."""
        if self.state != ConnectionState.CONNECTING:
            raise ConnectionError(f"Cannot start connection in state: {self.state}")
        
        self.state = ConnectionState.CONNECTED
        self._read_task = asyncio.create_task(self._read_loop())
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        
        logger.info(f"Connection {self.connection_id} started")
    
    async def close(self):
        """Close the connection."""
        if self.is_closing:
            return
        
        self.is_closing = True
        self.state = ConnectionState.DISCONNECTING
        
        # Cancel background tasks
        if self._read_task:
            self._read_task.cancel()
            try:
                await self._read_task
            except asyncio.CancelledError:
                pass
        
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
        
        # Close the writer
        if self.writer:
            try:
                self.writer.close()
                await self.writer.wait_closed()
            except Exception as e:
                logger.warning(f"Error closing writer for connection {self.connection_id}: {e}")
        
        self.state = ConnectionState.DISCONNECTED
        
        # Call disconnect handlers
        for handler in self.disconnect_handlers:
            try:
                await handler(self)
            except Exception as e:
                logger.error(f"Error in disconnect handler for connection {self.connection_id}: {e}")
        
        logger.info(f"Connection {self.connection_id} closed")
    
    async def send_message(self, message: Message, sequence_id: Optional[int] = None) -> None:
        """Send a message to the client.
        
        Args:
            message: The message to send
            sequence_id: Optional sequence ID for the frame
        """
        if self.state not in [ConnectionState.CONNECTED, ConnectionState.AUTHENTICATED]:
            raise ConnectionError(f"Cannot send message in state: {self.state}")
        
        try:
            frame = self.protocol_handler.create_message_frame(message, sequence_id)
            await self.protocol_handler.write_frame(self.writer, frame)
            
            # Update statistics
            self.messages_sent += 1
            self.bytes_sent += len(frame.payload) + self.protocol_handler.HEADER_SIZE
            self.last_activity = time.time()
            
            if self.client_info:
                self.client_info.message_count += 1
                self.client_info.bytes_sent += len(frame.payload) + self.protocol_handler.HEADER_SIZE
                self.client_info.update_activity()
            
            logger.debug(f"Sent message {message.headers.message_id} to connection {self.connection_id}")
            
        except Exception as e:
            logger.error(f"Error sending message to connection {self.connection_id}: {e}")
            await self.close()
            raise ConnectionError(f"Failed to send message: {e}")
    
    async def send_frame(self, frame: ProtocolFrame) -> None:
        """Send a frame to the client.
        
        Args:
            frame: The frame to send
        """
        if self.state not in [ConnectionState.CONNECTED, ConnectionState.AUTHENTICATED]:
            raise ConnectionError(f"Cannot send frame in state: {self.state}")
        
        try:
            await self.protocol_handler.write_frame(self.writer, frame)
            
            # Update statistics
            self.messages_sent += 1
            self.bytes_sent += len(frame.payload) + self.protocol_handler.HEADER_SIZE
            self.last_activity = time.time()
            
            if self.client_info:
                self.client_info.bytes_sent += len(frame.payload) + self.protocol_handler.HEADER_SIZE
                self.client_info.update_activity()
            
            logger.debug(f"Sent frame {frame.frame_type} to connection {self.connection_id}")
            
        except Exception as e:
            logger.error(f"Error sending frame to connection {self.connection_id}: {e}")
            await self.close()
            raise ConnectionError(f"Failed to send frame: {e}")
    
    async def send_ack(self, message_id: str, sequence_id: Optional[int] = None) -> None:
        """Send an acknowledgment for a message.
        
        Args:
            message_id: The ID of the message to acknowledge
            sequence_id: Optional sequence ID for the frame
        """
        frame = self.protocol_handler.create_ack_frame(message_id, sequence_id)
        await self.send_frame(frame)
    
    async def send_nack(self, message_id: str, reason: str = "", sequence_id: Optional[int] = None) -> None:
        """Send a negative acknowledgment for a message.
        
        Args:
            message_id: The ID of the message to negatively acknowledge
            reason: Reason for the NACK
            sequence_id: Optional sequence ID for the frame
        """
        frame = self.protocol_handler.create_nack_frame(message_id, reason, sequence_id)
        await self.send_frame(frame)
    
    async def send_error(self, error_code: int, error_message: str, sequence_id: Optional[int] = None) -> None:
        """Send an error frame to the client.
        
        Args:
            error_code: Error code
            error_message: Error message
            sequence_id: Optional sequence ID for the frame
        """
        frame = self.protocol_handler.create_error_frame(error_code, error_message, sequence_id)
        await self.send_frame(frame)
    
    def add_message_handler(self, frame_type: FrameType, handler: Callable) -> None:
        """Add a message handler for a specific frame type.
        
        Args:
            frame_type: The frame type to handle
            handler: The handler function
        """
        self.message_handlers[frame_type] = handler
    
    def add_disconnect_handler(self, handler: Callable) -> None:
        """Add a disconnect handler.
        
        Args:
            handler: The handler function
        """
        self.disconnect_handlers.append(handler)
    
    def authenticate(self, client_id: str, user_id: Optional[str] = None, auth_token: Optional[str] = None) -> None:
        """Authenticate the connection.
        
        Args:
            client_id: Client identifier
            user_id: Optional user identifier
            auth_token: Optional authentication token
        """
        if self.state != ConnectionState.CONNECTED:
            raise ConnectionError(f"Cannot authenticate in state: {self.state}")
        
        self.client_info = ClientInfo(
            client_id=client_id,
            connection_id=self.connection_id,
            remote_address=self.remote_address,
            connected_at=self.connected_at,
            last_activity=self.last_activity,
            protocol_version=str(self.protocol_handler.PROTOCOL_VERSION),
            user_id=user_id,
            auth_token=auth_token
        )
        
        self.state = ConnectionState.AUTHENTICATED
        logger.info(f"Connection {self.connection_id} authenticated as client {client_id}")
    
    def add_subscription(self, topic: str) -> None:
        """Add a subscription for this connection.
        
        Args:
            topic: The topic to subscribe to
        """
        if not self.client_info:
            raise ConnectionError("Connection not authenticated")
        
        self.client_info.subscriptions.add(topic)
        logger.debug(f"Added subscription to {topic} for connection {self.connection_id}")
    
    def remove_subscription(self, topic: str) -> None:
        """Remove a subscription for this connection.
        
        Args:
            topic: The topic to unsubscribe from
        """
        if not self.client_info:
            raise ConnectionError("Connection not authenticated")
        
        self.client_info.subscriptions.discard(topic)
        logger.debug(f"Removed subscription to {topic} for connection {self.connection_id}")
    
    def get_subscriptions(self) -> Set[str]:
        """Get all subscriptions for this connection.
        
        Returns:
            Set of subscription topics
        """
        if not self.client_info:
            return set()
        return self.client_info.subscriptions.copy()
    
    def get_stats(self) -> Dict[str, Any]:
        """Get connection statistics.
        
        Returns:
            Dictionary with connection statistics
        """
        return {
            "connection_id": self.connection_id,
            "state": self.state.value,
            "remote_address": self.remote_address,
            "connected_at": self.connected_at,
            "last_activity": self.last_activity,
            "messages_received": self.messages_received,
            "messages_sent": self.messages_sent,
            "bytes_received": self.bytes_received,
            "bytes_sent": self.bytes_sent,
            "uptime": time.time() - self.connected_at,
            "client_info": self.client_info.to_dict() if self.client_info else None,
        }
    
    async def _read_loop(self):
        """Main read loop for processing incoming frames."""
        try:
            while not self.is_closing:
                try:
                    frame = await self.protocol_handler.read_frame(self.reader)
                    
                    # Update statistics
                    self.messages_received += 1
                    self.bytes_received += len(frame.payload) + self.protocol_handler.HEADER_SIZE
                    self.last_activity = time.time()
                    
                    if self.client_info:
                        self.client_info.bytes_received += len(frame.payload) + self.protocol_handler.HEADER_SIZE
                        self.client_info.update_activity()
                    
                    # Handle the frame
                    await self._handle_frame(frame)
                    
                except ProtocolError as e:
                    logger.error(f"Protocol error in connection {self.connection_id}: {e}")
                    await self.send_error(400, str(e))
                    break
                except asyncio.IncompleteReadError:
                    logger.info(f"Connection {self.connection_id} closed by client")
                    break
                except ConnectionError as e:
                    logger.error(f"Connection error in {self.connection_id}: {e}")
                    break
                except Exception as e:
                    logger.error(f"Unexpected error in connection {self.connection_id}: {e}")
                    break
                    
        except asyncio.CancelledError:
            pass
        finally:
            await self.close()
    
    async def _handle_frame(self, frame: ProtocolFrame):
        """Handle an incoming frame.
        
        Args:
            frame: The frame to handle
        """
        # Handle ping/pong automatically
        if frame.frame_type == FrameType.PING:
            pong_frame = self.protocol_handler.create_pong_frame(frame.sequence_id)
            await self.send_frame(pong_frame)
            return
        
        # Handle disconnect
        if frame.frame_type == FrameType.DISCONNECT:
            logger.info(f"Received disconnect frame from connection {self.connection_id}")
            await self.close()
            return
        
        # Call registered handler if available
        handler = self.message_handlers.get(frame.frame_type)
        if handler:
            try:
                await handler(self, frame)
            except Exception as e:
                logger.error(f"Error in frame handler for {frame.frame_type} in connection {self.connection_id}: {e}")
                await self.send_error(500, f"Internal server error: {e}")
        else:
            logger.warning(f"No handler for frame type {frame.frame_type} in connection {self.connection_id}")
            await self.send_error(400, f"Unsupported frame type: {frame.frame_type}")
    
    async def _heartbeat_loop(self):
        """Heartbeat loop for keeping the connection alive."""
        try:
            while not self.is_closing:
                await asyncio.sleep(self._ping_interval)
                
                if self.is_closing:
                    break
                
                # Send ping first; stale detection happens separately
                try:
                    ping_frame = self.protocol_handler.create_ping_frame()
                    await self.send_frame(ping_frame)
                except Exception as e:
                    logger.error(f"Error sending ping to connection {self.connection_id}: {e}")
                    break

                # After ping, evaluate staleness
                if time.time() - self.last_activity > self._ping_timeout:
                    logger.warning(f"Connection {self.connection_id} timed out (idle > {self._ping_timeout}s)")
                    await self.close()
                    break
                    
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Error in heartbeat loop for connection {self.connection_id}: {e}")
            await self.close()
    
    def __str__(self) -> str:
        """String representation of the connection."""
        return f"Connection(id={self.connection_id}, state={self.state.value}, remote={self.remote_address})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the connection."""
        return (f"Connection(connection_id={self.connection_id}, "
                f"state={self.state.value}, "
                f"remote_address={self.remote_address}, "
                f"client_id={self.client_info.client_id if self.client_info else None})")


class ConnectionManager:
    """Manages all client connections."""
    
    def __init__(self, max_connections: int = 10000):
        """Initialize the connection manager.
        
        Args:
            max_connections: Maximum number of concurrent connections
        """
        self.max_connections = max_connections
        self.connections: Dict[str, Connection] = {}
        self.client_connections: Dict[str, Set[str]] = {}  # client_id -> connection_ids
        self.topic_subscriptions: Dict[str, Set[str]] = {}  # topic -> connection_ids
        
        # Event handlers
        self.connect_handlers: List[Callable] = []
        self.disconnect_handlers: List[Callable] = []
        self.authenticate_handlers: List[Callable] = []
        self.subscribe_handlers: List[Callable] = []
        self.unsubscribe_handlers: List[Callable] = []
        
        # Statistics
        self.total_connections = 0
        self.active_connections = 0
        self.start_time = time.time()
        
        logger.info(f"ConnectionManager initialized with max_connections={max_connections}")
    
    async def create_connection(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        protocol_handler: ProtocolHandler
    ) -> Connection:
        """Create a new connection.
        
        Args:
            reader: The stream reader
            writer: The stream writer
            protocol_handler: The protocol handler
            
        Returns:
            The created connection
            
        Raises:
            ConnectionError: If maximum connections reached
        """
        if len(self.connections) >= self.max_connections:
            raise ConnectionError(f"Maximum connections ({self.max_connections}) reached")
        
        connection = Connection(reader, writer, protocol_handler)
        
        # Add disconnect handler
        connection.add_disconnect_handler(self._on_disconnect)
        
        # Add message handlers
        connection.add_message_handler(FrameType.CONNECT, self._on_connect)
        connection.add_message_handler(FrameType.SUBSCRIBE, self._on_subscribe)
        connection.add_message_handler(FrameType.UNSUBSCRIBE, self._on_unsubscribe)
        
        # Store connection
        self.connections[connection.connection_id] = connection
        self.active_connections += 1
        self.total_connections += 1
        
        logger.info(f"Created connection {connection.connection_id}, active connections: {self.active_connections}")
        
        return connection
    
    async def _on_connect(self, connection: Connection, frame: ProtocolFrame):
        """Handle connect frame."""
        try:
            connect_data = await connection.protocol_handler.handle_frame(frame)
            client_id = connect_data.get("client_id")
            auth_token = connect_data.get("auth_token")
            protocol_version = connect_data.get("protocol_version", "1.0")
            
            if not client_id:
                await connection.send_error(400, "Client ID is required")
                return
            
            # Authenticate the connection
            connection.authenticate(client_id, auth_token=auth_token)
            
            # Add to client connections mapping
            if client_id not in self.client_connections:
                self.client_connections[client_id] = set()
            self.client_connections[client_id].add(connection.connection_id)
            
            # Call connect handlers
            for handler in self.connect_handlers:
                try:
                    await handler(connection, connect_data)
                except Exception as e:
                    logger.error(f"Error in connect handler: {e}")
            
            logger.info(f"Client {client_id} connected via {connection.connection_id}")

            # Send CONNECT_OK acknowledgement
            try:
                ack_frame = connection.protocol_handler.create_connect_ok_frame(client_id)
                await connection.send_frame(ack_frame)
            except Exception as e:
                logger.error(f"Failed to send CONNECT_OK frame to {client_id}: {e}")
            
        except Exception as e:
            logger.error(f"Error handling connect frame: {e}")
            await connection.send_error(500, f"Internal server error: {e}")
    
    async def _on_subscribe(self, connection: Connection, frame: ProtocolFrame):
        """Handle subscribe frame."""
        try:
            if not connection.client_info:
                await connection.send_error(401, "Connection not authenticated")
                return
            
            subscribe_data = await connection.protocol_handler.handle_frame(frame)
            topic = subscribe_data.get("topic")
            qos_value = subscribe_data.get("qos", 0)
            
            if not topic:
                await connection.send_error(400, "Topic is required")
                return
            
            try:
                qos = QoSLevel(qos_value)
            except ValueError:
                await connection.send_error(400, f"Invalid QoS level: {qos_value}")
                return
            
            # Add subscription
            connection.add_subscription(topic)
            
            # Add to topic subscriptions mapping
            if topic not in self.topic_subscriptions:
                self.topic_subscriptions[topic] = set()
            self.topic_subscriptions[topic].add(connection.connection_id)
            
            # Call subscribe handlers
            for handler in self.subscribe_handlers:
                try:
                    await handler(connection, topic, qos)
                except Exception as e:
                    logger.error(f"Error in subscribe handler: {e}")
            
            logger.info(f"Connection {connection.connection_id} subscribed to {topic}")
            
        except Exception as e:
            logger.error(f"Error handling subscribe frame: {e}")
            await connection.send_error(500, f"Internal server error: {e}")
    
    async def _on_unsubscribe(self, connection: Connection, frame: ProtocolFrame):
        """Handle unsubscribe frame."""
        try:
            if not connection.client_info:
                await connection.send_error(401, "Connection not authenticated")
                return
            
            unsubscribe_data = await connection.protocol_handler.handle_frame(frame)
            topic = unsubscribe_data.get("topic")
            
            if not topic:
                await connection.send_error(400, "Topic is required")
                return
            
            # Remove subscription
            connection.remove_subscription(topic)
            
            # Remove from topic subscriptions mapping
            if topic in self.topic_subscriptions:
                self.topic_subscriptions[topic].discard(connection.connection_id)
                if not self.topic_subscriptions[topic]:
                    del self.topic_subscriptions[topic]
            
            # Call unsubscribe handlers
            for handler in self.unsubscribe_handlers:
                try:
                    await handler(connection, topic)
                except Exception as e:
                    logger.error(f"Error in unsubscribe handler: {e}")
            
            logger.info(f"Connection {connection.connection_id} unsubscribed from {topic}")
            
        except Exception as e:
            logger.error(f"Error handling unsubscribe frame: {e}")
            await connection.send_error(500, f"Internal server error: {e}")
    
    async def _on_disconnect(self, connection: Connection):
        """Handle connection disconnect."""
        # Remove from connections
        if connection.connection_id in self.connections:
            del self.connections[connection.connection_id]
            self.active_connections -= 1
        
        # Remove from client connections mapping
        if connection.client_info:
            client_id = connection.client_info.client_id
            if client_id in self.client_connections:
                self.client_connections[client_id].discard(connection.connection_id)
                if not self.client_connections[client_id]:
                    del self.client_connections[client_id]
        
        # Remove from topic subscriptions mapping
        if connection.client_info:
            for topic in connection.client_info.subscriptions:
                if topic in self.topic_subscriptions:
                    self.topic_subscriptions[topic].discard(connection.connection_id)
                    if not self.topic_subscriptions[topic]:
                        del self.topic_subscriptions[topic]
        
        # Call disconnect handlers
        for handler in self.disconnect_handlers:
            try:
                await handler(connection)
            except Exception as e:
                logger.error(f"Error in disconnect handler: {e}")
        
        logger.info(f"Connection {connection.connection_id} disconnected, active connections: {self.active_connections}")
    
    def get_connection(self, connection_id: str) -> Optional[Connection]:
        """Get a connection by ID.
        
        Args:
            connection_id: The connection ID
            
        Returns:
            The connection or None if not found
        """
        return self.connections.get(connection_id)
    
    def get_client_connections(self, client_id: str) -> Set[Connection]:
        """Get all connections for a client.
        
        Args:
            client_id: The client ID
            
        Returns:
            Set of connections for the client
        """
        connection_ids = self.client_connections.get(client_id, set())
        return {self.connections[cid] for cid in connection_ids if cid in self.connections}
    
    def get_topic_subscribers(self, topic: str) -> Set[Connection]:
        """Get all connections subscribed to a topic.
        
        Args:
            topic: The topic
            
        Returns:
            Set of connections subscribed to the topic
        """
        connection_ids = self.topic_subscriptions.get(topic, set())
        return {self.connections[cid] for cid in connection_ids if cid in self.connections}
    
    def get_all_connections(self) -> Set[Connection]:
        """Get all active connections.
        
        Returns:
            Set of all active connections
        """
        return set(self.connections.values())
    
    def get_stats(self) -> Dict[str, Any]:
        """Get connection manager statistics.
        
        Returns:
            Dictionary with connection manager statistics
        """
        return {
            "max_connections": self.max_connections,
            "active_connections": self.active_connections,
            "total_connections": self.total_connections,
            "unique_clients": len(self.client_connections),
            "active_subscriptions": sum(len(subs) for subs in self.topic_subscriptions.values()),
            "unique_topics": len(self.topic_subscriptions),
            "uptime": time.time() - self.start_time,
        }
    
    def add_connect_handler(self, handler: Callable) -> None:
        """Add a connect handler.
        
        Args:
            handler: The handler function
        """
        self.connect_handlers.append(handler)
    
    def add_disconnect_handler(self, handler: Callable) -> None:
        """Add a disconnect handler.
        
        Args:
            handler: The handler function
        """
        self.disconnect_handlers.append(handler)
    
    def add_authenticate_handler(self, handler: Callable) -> None:
        """Add an authenticate handler.
        
        Args:
            handler: The handler function
        """
        self.authenticate_handlers.append(handler)
    
    def add_subscribe_handler(self, handler: Callable) -> None:
        """Add a subscribe handler.
        
        Args:
            handler: The handler function
        """
        self.subscribe_handlers.append(handler)
    
    def add_unsubscribe_handler(self, handler: Callable) -> None:
        """Add an unsubscribe handler.
        
        Args:
            handler: The handler function
        """
        self.unsubscribe_handlers.append(handler)
    
    async def close_all(self):
        """Close all connections."""
        logger.info(f"Closing all {self.active_connections} connections")
        
        # Create a copy of connections to avoid modification during iteration
        connections = list(self.connections.values())
        
        for connection in connections:
            try:
                await connection.close()
            except Exception as e:
                logger.error(f"Error closing connection {connection.connection_id}: {e}")
        
        # Clear all mappings
        self.connections.clear()
        self.client_connections.clear()
        self.topic_subscriptions.clear()
        self.active_connections = 0
        
        logger.info("All connections closed")
    
    def __len__(self) -> int:
        """Get the number of active connections."""
        return self.active_connections