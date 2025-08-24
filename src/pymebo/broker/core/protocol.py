"""
Protocol handler for the message broker.

This module implements the communication protocol between clients and the broker,
supporting both binary and text protocols over TCP and WebSocket connections.
"""

import asyncio
import json
import struct
from enum import Enum
from typing import Any, Dict, Optional, Tuple, Callable, Union
from dataclasses import dataclass
import logging

from .message import Message, MessageHeaders, QoSLevel, MessageType, CompressionType

logger = logging.getLogger(__name__)


class ProtocolError(Exception):
    """Protocol-related errors."""
    pass


class ProtocolVersion(Enum):
    """Supported protocol versions."""
    V1 = 1


class FrameType(Enum):
    """Frame types for the binary protocol."""
    MESSAGE = 0x01
    ACK = 0x02
    NACK = 0x03
    PING = 0x04
    PONG = 0x05
    CONNECT = 0x06
    DISCONNECT = 0x07
    SUBSCRIBE = 0x08
    UNSUBSCRIBE = 0x09
    ERROR = 0x0A
    CONNECT_OK = 0x0B  # Server acknowledgement of successful CONNECT


@dataclass
class ProtocolFrame:
    """Represents a protocol frame."""
    frame_type: FrameType
    payload: bytes
    sequence_id: Optional[int] = None
    flags: int = 0


class ProtocolHandler:
    """Handles the communication protocol between clients and broker."""
    
    # Binary protocol magic bytes and version
    MAGIC_BYTES = b"MBR"  # Message Broker
    PROTOCOL_VERSION = ProtocolVersion.V1.value
    
    # Frame format: [magic:3][version:1][type:1][flags:1][seq_id:4][length:4][payload:length]
    HEADER_SIZE = 14 # 3 + 1 + 1 + 1 + 4 + 4 = 14
    
    def __init__(self, use_binary: bool = True):
        """Initialize the protocol handler.
        
        Args:
            use_binary: Whether to use binary protocol (default) or text protocol
        """
        self.use_binary = use_binary
        self._buffer = bytearray()
        self._frame_handlers: Dict[FrameType, Callable] = {
            FrameType.MESSAGE: self._handle_message_frame,
            FrameType.ACK: self._handle_ack_frame,
            FrameType.NACK: self._handle_nack_frame,
            FrameType.PING: self._handle_ping_frame,
            FrameType.PONG: self._handle_pong_frame,
            FrameType.CONNECT: self._handle_connect_frame,
            FrameType.DISCONNECT: self._handle_disconnect_frame,
            FrameType.SUBSCRIBE: self._handle_subscribe_frame,
            FrameType.UNSUBSCRIBE: self._handle_unsubscribe_frame,
            FrameType.ERROR: self._handle_error_frame,
            FrameType.CONNECT_OK: self._handle_connect_ok_frame,
        }
    
    async def read_frame(self, reader: asyncio.StreamReader) -> ProtocolFrame:
        """Read a complete frame from the stream.
        
        Args:
            reader: The stream reader to read from
            
        Returns:
            ProtocolFrame: The parsed frame
            
        Raises:
            ProtocolError: If the frame is invalid or incomplete
        """
        if self.use_binary:
            return await self._read_binary_frame(reader)
        else:
            return await self._read_text_frame(reader)
    
    async def write_frame(self, writer: asyncio.StreamWriter, frame: ProtocolFrame) -> None:
        """Write a frame to the stream.
        
        Args:
            writer: The stream writer to write to
            frame: The frame to write
        """
        if self.use_binary:
            await self._write_binary_frame(writer, frame)
        else:
            await self._write_text_frame(writer, frame)
    
    async def _read_binary_frame(self, reader: asyncio.StreamReader) -> ProtocolFrame:
        """Read a binary frame from the stream."""
        # Read header
        header = await reader.readexactly(self.HEADER_SIZE)
        if len(header) != self.HEADER_SIZE:
            raise ProtocolError("Incomplete frame header")
        
        # Parse header
        magic = header[:3]
        if magic != self.MAGIC_BYTES:
            raise ProtocolError(f"Invalid magic bytes: {magic}")
        
        version = header[3]
        if version != self.PROTOCOL_VERSION:
            raise ProtocolError(f"Unsupported protocol version: {version}")
        
        frame_type = FrameType(header[4])
        flags = header[5]
        sequence_id = struct.unpack("!I", header[6:10])[0]
        payload_length = struct.unpack("!I", header[10:14])[0]
        
        # Read payload
        if payload_length > 0:
            payload = await reader.readexactly(payload_length)
            if len(payload) != payload_length:
                raise ProtocolError("Incomplete frame payload")
        else:
            payload = b""
        
        return ProtocolFrame(
            frame_type=frame_type,
            payload=payload,
            sequence_id=sequence_id,
            flags=flags
        )
    
    async def _write_binary_frame(self, writer: asyncio.StreamWriter, frame: ProtocolFrame) -> None:
        """Write a binary frame to the stream."""
        # Pack header
        header = (
            self.MAGIC_BYTES +
            bytes([self.PROTOCOL_VERSION]) +
            bytes([frame.frame_type.value]) +
            bytes([frame.flags]) +
            struct.pack("!I", frame.sequence_id or 0) +
            struct.pack("!I", len(frame.payload))
        )
        
        # Write frame
        writer.write(header + frame.payload)
        await writer.drain()
    
    async def _read_text_frame(self, reader: asyncio.StreamReader) -> ProtocolFrame:
        """Read a text frame from the stream (JSON format)."""
        # Read line by line
        line = await reader.readline()
        if not line:
            raise ProtocolError("Connection closed")
        
        try:
            data = json.loads(line.decode("utf-8"))
        except json.JSONDecodeError as e:
            raise ProtocolError(f"Invalid JSON frame: {e}")
        
        # Parse frame data
        frame_type = FrameType[data.get("type", "MESSAGE").upper()]
        payload = data.get("payload", "")
        sequence_id = data.get("sequence_id")
        flags = data.get("flags", 0)
        
        # Convert payload to bytes
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        elif isinstance(payload, dict):
            payload = json.dumps(payload).encode("utf-8")
        
        return ProtocolFrame(
            frame_type=frame_type,
            payload=payload,
            sequence_id=sequence_id,
            flags=flags
        )
    
    async def _write_text_frame(self, writer: asyncio.StreamWriter, frame: ProtocolFrame) -> None:
        """Write a text frame to the stream (JSON format)."""
        # Convert payload to string if possible
        try:
            payload_str = frame.payload.decode("utf-8")
        except UnicodeDecodeError:
            payload_str = frame.payload.hex()
        
        # Create frame data
        data = {
            "type": frame.frame_type.name,
            "payload": payload_str,
            "sequence_id": frame.sequence_id,
            "flags": frame.flags
        }
        
        # Write frame
        line = json.dumps(data) + "\n"
        writer.write(line.encode("utf-8"))
        await writer.drain()
    
    def serialize_message(self, message: Message) -> bytes:
        """Serialize a message for transmission.
        
        Args:
            message: The message to serialize
            
        Returns:
            bytes: Serialized message data
        """
        return message.serialize(format="msgpack" if self.use_binary else "json")
    
    def deserialize_message(self, data: bytes) -> Message:
        """Deserialize message data.
        
        Args:
            data: The serialized message data
            
        Returns:
            Message: The deserialized message
        """
        return Message.deserialize(data, format="msgpack" if self.use_binary else "json")
    
    def create_message_frame(self, message: Message, sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a frame containing a message.
        
        Args:
            message: The message to frame
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created frame
        """
        payload = self.serialize_message(message)
        return ProtocolFrame(
            frame_type=FrameType.MESSAGE,
            payload=payload,
            sequence_id=sequence_id
        )
    
    def create_ack_frame(self, message_id: str, sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create an acknowledgment frame.
        
        Args:
            message_id: The ID of the message being acknowledged
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created ACK frame
        """
        payload = json.dumps({"message_id": message_id}).encode("utf-8")
        return ProtocolFrame(
            frame_type=FrameType.ACK,
            payload=payload,
            sequence_id=sequence_id
        )
    
    def create_nack_frame(self, message_id: str, reason: str = "", sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a negative acknowledgment frame.
        
        Args:
            message_id: The ID of the message being negatively acknowledged
            reason: Reason for the NACK
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created NACK frame
        """
        payload = json.dumps({"message_id": message_id, "reason": reason}).encode("utf-8")
        return ProtocolFrame(
            frame_type=FrameType.NACK,
            payload=payload,
            sequence_id=sequence_id
        )
    
    def create_ping_frame(self, sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a ping frame.
        
        Args:
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created ping frame
        """
        return ProtocolFrame(
            frame_type=FrameType.PING,
            payload=b"",
            sequence_id=sequence_id
        )
    
    def create_pong_frame(self, sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a pong frame.
        
        Args:
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created pong frame
        """
        return ProtocolFrame(
            frame_type=FrameType.PONG,
            payload=b"",
            sequence_id=sequence_id
        )
    
    def create_connect_frame(self, client_id: str, auth_token: Optional[str] = None, 
                           protocol_version: str = "1.0", sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a connection frame.
        
        Args:
            client_id: Client identifier
            auth_token: Optional authentication token
            protocol_version: Protocol version string
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created connect frame
        """
        payload = {
            "client_id": client_id,
            "protocol_version": protocol_version
        }
        if auth_token:
            payload["auth_token"] = auth_token
        
        return ProtocolFrame(
            frame_type=FrameType.CONNECT,
            payload=json.dumps(payload).encode("utf-8"),
            sequence_id=sequence_id
        )
    
    def create_subscribe_frame(self, topic: str, qos: QoSLevel = QoSLevel.AT_MOST_ONCE,
                             sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a subscription frame.
        
        Args:
            topic: Topic to subscribe to
            qos: Quality of service level
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created subscribe frame
        """
        payload = {
            "topic": topic,
            "qos": qos.value
        }
        return ProtocolFrame(
            frame_type=FrameType.SUBSCRIBE,
            payload=json.dumps(payload).encode("utf-8"),
            sequence_id=sequence_id
        )
    
    def create_unsubscribe_frame(self, topic: str, sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create an unsubscription frame.
        
        Args:
            topic: Topic to unsubscribe from
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created unsubscribe frame
        """
        payload = {"topic": topic}
        return ProtocolFrame(
            frame_type=FrameType.UNSUBSCRIBE,
            payload=json.dumps(payload).encode("utf-8"),
            sequence_id=sequence_id
        )
    
    def create_error_frame(self, error_code: int, error_message: str, 
                          sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create an error frame.
        
        Args:
            error_code: Error code
            error_message: Error message
            sequence_id: Optional sequence ID for the frame
            
        Returns:
            ProtocolFrame: The created error frame
        """
        payload = {
            "code": error_code,
            "message": error_message
        }
        return ProtocolFrame(
            frame_type=FrameType.ERROR,
            payload=json.dumps(payload).encode("utf-8"),
            sequence_id=sequence_id
        )

    def create_connect_ok_frame(self, client_id: str, sequence_id: Optional[int] = None) -> ProtocolFrame:
        """Create a connect acknowledgement frame.
        
        Args:
            client_id: The ID of the connected client
            sequence_id: Optional sequence ID
        Returns:
            ProtocolFrame acknowledging successful connection
        """
        payload = {"client_id": client_id, "status": "ok"}
        return ProtocolFrame(
            frame_type=FrameType.CONNECT_OK,
            payload=json.dumps(payload).encode("utf-8"),
            sequence_id=sequence_id
        )
    
    # Frame handlers
    async def _handle_message_frame(self, frame: ProtocolFrame) -> Message:
        """Handle a message frame."""
        return self.deserialize_message(frame.payload)
    
    async def _handle_ack_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle an ACK frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid ACK frame payload: {e}")
    
    async def _handle_nack_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle a NACK frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid NACK frame payload: {e}")
    
    async def _handle_ping_frame(self, frame: ProtocolFrame) -> None:
        """Handle a ping frame."""
        # Ping frames have no payload, just return
        return
    
    async def _handle_pong_frame(self, frame: ProtocolFrame) -> None:
        """Handle a pong frame."""
        # Pong frames have no payload, just return
        return
    
    async def _handle_connect_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle a connect frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid connect frame payload: {e}")
    
    async def _handle_disconnect_frame(self, frame: ProtocolFrame) -> None:
        """Handle a disconnect frame."""
        # Disconnect frames have no payload, just return
        return
    
    async def _handle_subscribe_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle a subscribe frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid subscribe frame payload: {e}")
    
    async def _handle_unsubscribe_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle an unsubscribe frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid unsubscribe frame payload: {e}")
    
    async def _handle_error_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle an error frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid error frame payload: {e}")

    async def _handle_connect_ok_frame(self, frame: ProtocolFrame) -> Dict[str, Any]:
        """Handle a connect ok frame."""
        try:
            return json.loads(frame.payload.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise ProtocolError(f"Invalid connect ok frame payload: {e}")
    
    async def handle_frame(self, frame: ProtocolFrame) -> Any:
        """Handle a frame using the appropriate handler.
        
        Args:
            frame: The frame to handle
            
        Returns:
            The result of the frame handler
            
        Raises:
            ProtocolError: If the frame type is not supported
        """
        handler = self._frame_handlers.get(frame.frame_type)
        if not handler:
            raise ProtocolError(f"Unsupported frame type: {frame.frame_type}")
        
        return await handler(frame)
    
    def supports_compression(self) -> bool:
        """Check if the protocol supports compression."""
        return self.use_binary
    
    def supports_encryption(self) -> bool:
        """Check if the protocol supports encryption."""
        return self.use_binary
    
    def get_protocol_info(self) -> Dict[str, Any]:
        """Get information about the protocol."""
        return {
            "binary": self.use_binary,
            "version": self.PROTOCOL_VERSION,
            "header_size": self.HEADER_SIZE if self.use_binary else None,
            "compression_supported": self.supports_compression(),
            "encryption_supported": self.supports_encryption()
        }