"""
Base client class for the message broker.

This module provides the foundation for all client implementations,
including connection management, protocol handling, and basic operations.
"""

import asyncio
import uuid
import time
import logging
from typing import Optional, Dict, Any, Callable, Set
from enum import Enum
import json

from ..broker.core.protocol import ProtocolHandler, ProtocolFrame, FrameType
from ..broker.core.message import Message, MessageHeaders, QoSLevel, MessageType, MessageFactory

logger = logging.getLogger(__name__)

def _log(level: int, msg: str, **fields):
    """Internal helper to emulate structured logging with stdlib logger.
    Formats key=value pairs into the message to avoid unsupported keyword args.
    """
    if fields:
        kv = " ".join(f"{k}={v}" for k, v in fields.items())
        msg = f"{msg} | {kv}"
    logger.log(level, msg)


class ClientState(Enum):
    """Client connection states."""
    DISCONNECTED = "disconnected"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    AUTHENTICATED = "authenticated"
    RECONNECTING = "reconnecting"
    DISCONNECTING = "disconnecting"


class ClientError(Exception):
    """Client-related errors."""
    pass


class ConnectionError(ClientError):
    """Connection-related errors."""
    pass


class AuthenticationError(ClientError):
    """Authentication-related errors."""
    pass


class BaseClient:
    """Base client for the message broker."""
    
    def __init__(
        self,
        host: str = "localhost",
        port: int = 4222,
        client_id: Optional[str] = None,
        use_binary_protocol: bool = True,
        reconnect: bool = True,
        reconnect_delay: float = 1.0,
        max_reconnect_attempts: int = -1,
        timeout: float = 30.0
    ):
        """Initialize the base client.
        
        Args:
            host: Broker host address
            port: Broker port
            client_id: Client identifier (generated if not provided)
            use_binary_protocol: Whether to use binary protocol
            reconnect: Whether to automatically reconnect
            reconnect_delay: Delay between reconnection attempts
            max_reconnect_attempts: Maximum reconnection attempts (-1 for infinite)
            timeout: Connection timeout
        """
        self.host = host
        self.port = port
        self.client_id = client_id or str(uuid.uuid4())
        self.use_binary_protocol = use_binary_protocol
        self.reconnect = reconnect
        self.reconnect_delay = reconnect_delay
        self.max_reconnect_attempts = max_reconnect_attempts
        self.timeout = timeout
        
        # Connection state
        self.state = ClientState.DISCONNECTED
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.protocol_handler = ProtocolHandler(use_binary_protocol)
        
        # Reconnection state
        self._reconnect_attempts = 0
        self._last_reconnect_time = 0
        
        # Message handling
        self._message_handlers: Dict[FrameType, Callable] = {}
        self._pending_requests: Dict[str, asyncio.Future] = {}
        self._subscriptions: Set[str] = set()
        
        # Background tasks
        self._read_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._reconnect_task: Optional[asyncio.Task] = None
        
        # Statistics
        self.connected_at: Optional[float] = None
        self.messages_sent = 0
        self.messages_received = 0
        self.bytes_sent = 0
        self.bytes_received = 0
        
        # Event handlers
        self._connect_handlers: list = []
        self._disconnect_handlers: list = []
        self._error_handlers: list = []

        _log(logging.INFO, "BaseClient initialized", client_id=self.client_id, host=host, port=port)
    
    async def connect(self) -> None:
        """Connect to the message broker."""
        if self.state in [ClientState.CONNECTED, ClientState.AUTHENTICATED]:
            _log(logging.WARNING, "Client already connected", client_id=self.client_id)
            return
        
        if self.state == ClientState.CONNECTING:
            _log(logging.WARNING, "Client already connecting", client_id=self.client_id)
            return
        
        self.state = ClientState.CONNECTING
        _log(logging.INFO, "Connecting to broker", client_id=self.client_id, host=self.host, port=self.port)
        
        try:
            # Establish connection
            self.reader, self.writer = await asyncio.wait_for(
                asyncio.open_connection(self.host, self.port),
                timeout=self.timeout
            )
            
            # Send connect frame
            connect_frame = self.protocol_handler.create_connect_frame(
                client_id=self.client_id,
                protocol_version="1.0"
            )
            await self.protocol_handler.write_frame(self.writer, connect_frame)
            
            # Wait for CONNECT_OK or ERROR
            response_frame = await asyncio.wait_for(self.protocol_handler.read_frame(self.reader), timeout=self.timeout)
            if response_frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(response_frame)
                raise ConnectionError(f"Connection rejected: {error_data.get('message', 'Unknown error')}")
            if response_frame.frame_type != FrameType.CONNECT_OK:
                raise ConnectionError(f"Unexpected frame during connect handshake: {response_frame.frame_type}")
            
            # Start background tasks
            self._read_task = asyncio.create_task(self._read_loop())
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
            
            # Update state
            self.state = ClientState.CONNECTED
            self.connected_at = time.time()
            self._reconnect_attempts = 0
            
            _log(logging.INFO, "Connected to broker successfully", client_id=self.client_id)
            
            # Call connect handlers
            for handler in self._connect_handlers:
                try:
                    await handler(self)
                except Exception as e:
                    _log(logging.ERROR, "Error in connect handler", client_id=self.client_id, error=str(e))
            
        except asyncio.TimeoutError:
            error_msg = f"Connection timeout to {self.host}:{self.port}"
            _log(logging.ERROR, error_msg, client_id=self.client_id)
            self.state = ClientState.DISCONNECTED
            await self._handle_connection_error(ConnectionError(error_msg))
        except ConnectionError as e:
            _log(logging.ERROR, "Connection error", client_id=self.client_id, error=str(e))
            self.state = ClientState.DISCONNECTED
            await self._handle_connection_error(e)
        except Exception as e:
            error_msg = f"Unexpected error connecting to broker: {e}"
            _log(logging.ERROR, error_msg, client_id=self.client_id)
            self.state = ClientState.DISCONNECTED
            await self._handle_connection_error(ConnectionError(error_msg))
    
    async def disconnect(self) -> None:
        """Disconnect from the message broker."""
        if self.state == ClientState.DISCONNECTED:
            return
        
        self.state = ClientState.DISCONNECTING
        _log(logging.INFO, "Disconnecting from broker", client_id=self.client_id)
        
        try:
            # Send disconnect frame
            if self.writer and not self.writer.is_closing():
                disconnect_frame = self.protocol_handler.create_disconnect_frame()
                await self.protocol_handler.write_frame(self.writer, disconnect_frame)
            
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
            
            if self._reconnect_task:
                self._reconnect_task.cancel()
                try:
                    await self._reconnect_task
                except asyncio.CancelledError:
                    pass
            
            # Close connection
            if self.writer:
                try:
                    self.writer.close()
                    await self.writer.wait_closed()
                except Exception as e:
                    _log(logging.WARNING, "Error closing writer", client_id=self.client_id, error=str(e))
            
            # Clear connection state
            self.reader = None
            self.writer = None
            self.state = ClientState.DISCONNECTED
            
            # Clear pending requests
            for future in self._pending_requests.values():
                if not future.done():
                    future.cancel()
            self._pending_requests.clear()
            
            _log(logging.INFO, "Disconnected from broker", client_id=self.client_id)
            
            # Call disconnect handlers
            for handler in self._disconnect_handlers:
                try:
                    await handler(self)
                except Exception as e:
                    _log(logging.ERROR, "Error in disconnect handler", client_id=self.client_id, error=str(e))
            
        except Exception as e:
            _log(logging.ERROR, "Error during disconnect", client_id=self.client_id, error=str(e))
            self.state = ClientState.DISCONNECTED
    
    async def _handle_connection_error(self, error: Exception) -> None:
        """Handle connection errors and attempt reconnection if enabled."""
        # Call error handlers
        for handler in self._error_handlers:
            try:
                await handler(self, error)
            except Exception as e:
                _log(logging.ERROR, "Error in error handler", client_id=self.client_id, error=str(e))
        
        # Attempt reconnection if enabled
        if self.reconnect and self.state != ClientState.DISCONNECTING:
            if (self.max_reconnect_attempts == -1 or 
                self._reconnect_attempts < self.max_reconnect_attempts):
                
                self._reconnect_attempts += 1
                self.state = ClientState.RECONNECTING
                
                _log(logging.INFO, "Attempting reconnection", client_id=self.client_id, attempt=self._reconnect_attempts, delay=self.reconnect_delay)
                
                # Start reconnection task
                self._reconnect_task = asyncio.create_task(self._reconnect_loop())
            else:
                _log(logging.ERROR, "Max reconnection attempts reached", client_id=self.client_id, attempts=self._reconnect_attempts)
                self.state = ClientState.DISCONNECTED
    
    async def _reconnect_loop(self) -> None:
        """Reconnection loop."""
        while (self.state == ClientState.RECONNECTING and 
               (self.max_reconnect_attempts == -1 or 
                self._reconnect_attempts < self.max_reconnect_attempts)):
            
            try:
                # Wait before reconnecting
                await asyncio.sleep(self.reconnect_delay)
                
                # Attempt to reconnect
                await self.connect()
                
                # If successful, break the loop
                if self.state in [ClientState.CONNECTED, ClientState.AUTHENTICATED]:
                    _log(logging.INFO, "Reconnection successful", client_id=self.client_id, attempts=self._reconnect_attempts)
                    break
                
            except Exception as e:
                _log(logging.ERROR, "Reconnection attempt failed", client_id=self.client_id, attempt=self._reconnect_attempts, error=str(e))
                
                self._reconnect_attempts += 1
                
                # Check if we should continue trying
                if (self.max_reconnect_attempts != -1 and 
                    self._reconnect_attempts >= self.max_reconnect_attempts):
                    _log(logging.ERROR, "Max reconnection attempts reached during reconnect loop", client_id=self.client_id, attempts=self._reconnect_attempts)
                    self.state = ClientState.DISCONNECTED
                    break
        
        # Clear reconnection task
        self._reconnect_task = None
    
    async def _read_loop(self) -> None:
        """Main read loop for processing incoming frames."""
        try:
            while self.state in [ClientState.CONNECTED, ClientState.AUTHENTICATED]:
                try:
                    frame = await asyncio.wait_for(
                        self.protocol_handler.read_frame(self.reader),
                        timeout=self.timeout
                    )
                    
                    # Update statistics
                    self.messages_received += 1
                    self.bytes_received += len(frame.payload) + self.protocol_handler.HEADER_SIZE
                    
                    # Handle the frame
                    await self._handle_frame(frame)
                    
                except asyncio.TimeoutError:
                    # Timeout is normal, continue reading
                    continue
                except asyncio.IncompleteReadError:
                    _log(logging.INFO, "Connection closed by broker", client_id=self.client_id)
                    break
                except ConnectionError as e:
                    _log(logging.ERROR, "Connection error in read loop", client_id=self.client_id, error=str(e))
                    break
                except Exception as e:
                    _log(logging.ERROR, "Unexpected error in read loop", client_id=self.client_id, error=str(e))
                    break
                    
        except asyncio.CancelledError:
            # Task was cancelled, normal shutdown
            pass
        except Exception as e:
            _log(logging.ERROR, "Fatal error in read loop", client_id=self.client_id, error=str(e))
        
        # Handle disconnection
        if self.state not in [ClientState.DISCONNECTING, ClientState.DISCONNECTED]:
            await self._handle_connection_error(ConnectionError("Connection lost"))
    
    async def _handle_frame(self, frame: ProtocolFrame) -> None:
        """Handle an incoming frame.
        
        Args:
            frame: The frame to handle
        """
        try:
            # Handle ping/pong automatically
            if frame.frame_type == FrameType.PING:
                pong_frame = self.protocol_handler.create_pong_frame(frame.sequence_id)
                await self.protocol_handler.write_frame(self.writer, pong_frame)
                return
            
            # Handle error frames
            if frame.frame_type == FrameType.ERROR:
                error_data = await self.protocol_handler.handle_frame(frame)
                _log(logging.ERROR, "Received error frame", client_id=self.client_id, error=error_data)
                return
            
            # Handle ACK frames
            if frame.frame_type == FrameType.ACK:
                ack_data = await self.protocol_handler.handle_frame(frame)
                message_id = ack_data.get("message_id")
                if message_id in self._pending_requests:
                    future = self._pending_requests.pop(message_id)
                    if not future.done():
                        future.set_result(ack_data)
                return
            
            # Handle message frames
            if frame.frame_type == FrameType.MESSAGE:
                message = await self.protocol_handler.handle_frame(frame)
                await self._handle_message(message)
                return
            
            # Call registered handler if available
            handler = self._message_handlers.get(frame.frame_type)
            if handler:
                try:
                    await handler(frame)
                except Exception as e:
                    _log(logging.ERROR, "Error in frame handler", client_id=self.client_id, frame_type=frame.frame_type, error=str(e))
            else:
                _log(logging.WARNING, "No handler for frame type", client_id=self.client_id, frame_type=frame.frame_type)
                
        except Exception as e:
            _log(logging.ERROR, "Error handling frame", client_id=self.client_id, frame_type=frame.frame_type, error=str(e))
    
    async def _handle_message(self, message: Message) -> None:
        """Handle an incoming message.
        
        Args:
            message: The message to handle
        """
        # This method should be overridden by subclasses
        _log(logging.DEBUG, "Received message", client_id=self.client_id, message_id=message.headers.message_id, topic=message.headers.topic)
    
    async def _heartbeat_loop(self) -> None:
        """Heartbeat loop for keeping the connection alive."""
        try:
            while self.state in [ClientState.CONNECTED, ClientState.AUTHENTICATED]:
                await asyncio.sleep(30.0)  # Send ping every 30 seconds
                
                if self.state not in [ClientState.CONNECTED, ClientState.AUTHENTICATED]:
                    break
                
                try:
                    ping_frame = self.protocol_handler.create_ping_frame()
                    await self.protocol_handler.write_frame(self.writer, ping_frame)
                    
                    # Update statistics
                    self.messages_sent += 1
                    self.bytes_sent += len(ping_frame.payload) + self.protocol_handler.HEADER_SIZE
                    
                except Exception as e:
                    _log(logging.ERROR, "Error sending ping", client_id=self.client_id, error=str(e))
                    break
                    
        except asyncio.CancelledError:
            # Task was cancelled, normal shutdown
            pass
        except Exception as e:
            _log(logging.ERROR, "Error in heartbeat loop", client_id=self.client_id, error=str(e))
    
    async def send_message(self, message: Message, wait_for_ack: bool = False) -> Optional[Dict[str, Any]]:
        """Send a message to the broker.
        
        Args:
            message: The message to send
            wait_for_ack: Whether to wait for acknowledgment
            
        Returns:
            Acknowledgment data if wait_for_ack is True, None otherwise
        """
        if self.state not in [ClientState.CONNECTED, ClientState.AUTHENTICATED]:
            raise ConnectionError("Not connected to broker")
        
        try:
            # Create and send frame
            frame = self.protocol_handler.create_message_frame(message)
            await self.protocol_handler.write_frame(self.writer, frame)
            
            # Update statistics
            self.messages_sent += 1
            self.bytes_sent += len(frame.payload) + self.protocol_handler.HEADER_SIZE
            
            # Wait for acknowledgment if requested
            if wait_for_ack and message.headers.qos == QoSLevel.AT_LEAST_ONCE:
                future = asyncio.Future()
                self._pending_requests[message.headers.message_id] = future
                
                try:
                    return await asyncio.wait_for(future, timeout=self.timeout)
                except asyncio.TimeoutError:
                    # Remove from pending requests
                    self._pending_requests.pop(message.headers.message_id, None)
                    raise ConnectionError("Acknowledgment timeout")
            
            return None
            
        except Exception as e:
            _log(logging.ERROR, "Error sending message", client_id=self.client_id, error=str(e))
            await self._handle_connection_error(ConnectionError(f"Failed to send message: {e}"))
            raise
    
    def add_message_handler(self, frame_type: FrameType, handler: Callable) -> None:
        """Add a message handler for a specific frame type.
        
        Args:
            frame_type: The frame type to handle
            handler: The handler function
        """
        self._message_handlers[frame_type] = handler
    
    def add_connect_handler(self, handler: Callable) -> None:
        """Add a connect handler.
        
        Args:
            handler: The handler function
        """
        self._connect_handlers.append(handler)
    
    def add_disconnect_handler(self, handler: Callable) -> None:
        """Add a disconnect handler.
        
        Args:
            handler: The handler function
        """
        self._disconnect_handlers.append(handler)
    
    def add_error_handler(self, handler: Callable) -> None:
        """Add an error handler.
        
        Args:
            handler: The handler function
        """
        self._error_handlers.append(handler)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get client statistics.
        
        Returns:
            Dictionary with client statistics
        """
        return {
            "client_id": self.client_id,
            "state": self.state.value,
            "host": self.host,
            "port": self.port,
            "connected_at": self.connected_at,
            "uptime": time.time() - self.connected_at if self.connected_at else 0,
            "messages_sent": self.messages_sent,
            "messages_received": self.messages_received,
            "bytes_sent": self.bytes_sent,
            "bytes_received": self.bytes_received,
            "subscriptions": list(self._subscriptions),
            "reconnect_attempts": self._reconnect_attempts,
            "protocol": self.protocol_handler.get_protocol_info(),
        }
    
    def is_connected(self) -> bool:
        """Check if the client is connected.
        
        Returns:
            True if connected, False otherwise
        """
        return self.state in [ClientState.CONNECTED, ClientState.AUTHENTICATED]
    
    async def wait_until_connected(self, timeout: Optional[float] = None) -> bool:
        """Wait until the client is connected.
        
        Args:
            timeout: Maximum time to wait
            
        Returns:
            True if connected within timeout, False otherwise
        """
        start_time = time.time()
        
        while not self.is_connected():
            if timeout and (time.time() - start_time) > timeout:
                return False
            
            await asyncio.sleep(0.1)
        
        return True
    
    async def __aenter__(self):
        """Async context manager entry."""
        await self.connect()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.disconnect()
    
    def __str__(self) -> str:
        """String representation of the client."""
        return f"BaseClient(client_id={self.client_id}, state={self.state.value}, host={self.host}:{self.port})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the client."""
        return (f"BaseClient(client_id={self.client_id}, "
                f"state={self.state.value}, "
                f"host={self.host}:{self.port}, "
                f"connected={self.is_connected()}, "
                f"messages_sent={self.messages_sent}, "
                f"messages_received={self.messages_received})")