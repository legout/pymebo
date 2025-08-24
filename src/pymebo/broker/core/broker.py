"""
Main message broker class.

This module implements the core MessageBroker class that coordinates all
broker components and provides the main entry point for the messaging system.
"""

import asyncio
import logging
import signal
import sys
import time
from typing import Dict, Set, Optional, Callable, Any, List
from dataclasses import dataclass, field
import json
import structlog

from .message import Message, MessageHeaders, QoSLevel, MessageType
from .protocol import ProtocolHandler, ProtocolFrame, FrameType
from .connection import ConnectionManager, Connection, ConnectionState

logger = structlog.get_logger(__name__)


@dataclass
class BrokerConfig:
    """Configuration for the message broker."""
    
    # Server configuration
    host: str = "0.0.0.0"
    port: int = 4222
    max_connections: int = 10000
    
    # Protocol configuration
    use_binary_protocol: bool = True
    enable_websocket: bool = True
    websocket_port: int = 4223
    
    # Storage configuration
    storage_type: str = "hybrid"  # memory, disk, hybrid
    storage_path: str = "./data"
    max_memory_storage: str = "1GB"
    max_disk_storage: str = "10GB"
    
    # Performance configuration
    io_loop_workers: int = 1
    message_workers: int = 4
    enable_compression: bool = True
    batch_size: int = 100
    batch_timeout: float = 0.1
    
    # Security configuration
    enable_auth: bool = False
    auth_timeout: float = 5.0
    tls_enabled: bool = False
    tls_cert_file: Optional[str] = None
    tls_key_file: Optional[str] = None
    
    # Logging configuration
    log_level: str = "INFO"
    log_format: str = "json"
    log_file: Optional[str] = None
    
    # Monitoring configuration
    enable_metrics: bool = True
    metrics_port: int = 9090
    health_check_interval: float = 30.0
    
    # Message configuration
    max_message_size: int = 10 * 1024 * 1024  # 10MB
    default_qos: QoSLevel = QoSLevel.AT_MOST_ONCE
    message_ttl: float = 3600.0  # 1 hour
    
    # Retention configuration
    default_retention_policy: str = "limits"
    max_messages_per_topic: int = 1000000
    max_retention_age: float = 7 * 24 * 3600.0  # 7 days
    
    @classmethod
    def from_file(cls, config_file: str) -> "BrokerConfig":
        """Load configuration from file."""
        try:
            with open(config_file, 'r') as f:
                data = json.load(f)
            return cls(**data)
        except Exception as e:
            logger.error("Failed to load config file", config_file=config_file, error=str(e))
            raise
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert configuration to dictionary."""
        return {
            "host": self.host,
            "port": self.port,
            "max_connections": self.max_connections,
            "use_binary_protocol": self.use_binary_protocol,
            "enable_websocket": self.enable_websocket,
            "websocket_port": self.websocket_port,
            "storage_type": self.storage_type,
            "storage_path": self.storage_path,
            "max_memory_storage": self.max_memory_storage,
            "max_disk_storage": self.max_disk_storage,
            "io_loop_workers": self.io_loop_workers,
            "message_workers": self.message_workers,
            "enable_compression": self.enable_compression,
            "batch_size": self.batch_size,
            "batch_timeout": self.batch_timeout,
            "enable_auth": self.enable_auth,
            "auth_timeout": self.auth_timeout,
            "tls_enabled": self.tls_enabled,
            "tls_cert_file": self.tls_cert_file,
            "tls_key_file": self.tls_key_file,
            "log_level": self.log_level,
            "log_format": self.log_format,
            "log_file": self.log_file,
            "enable_metrics": self.enable_metrics,
            "metrics_port": self.metrics_port,
            "health_check_interval": self.health_check_interval,
            "max_message_size": self.max_message_size,
            "default_qos": self.default_qos.value,
            "message_ttl": self.message_ttl,
            "default_retention_policy": self.default_retention_policy,
            "max_messages_per_topic": self.max_messages_per_topic,
            "max_retention_age": self.max_retention_age,
        }


class MessageBroker:
    """Main message broker class."""
    
    def __init__(self, config: Optional[BrokerConfig] = None):
        """Initialize the message broker.
        
        Args:
            config: Broker configuration (uses defaults if not provided)
        """
        self.config = config or BrokerConfig()
        self._setup_logging()
        
        # Core components
        self.connection_manager = ConnectionManager(self.config.max_connections)
        self.protocol_handler = ProtocolHandler(self.config.use_binary_protocol)
        
        # Server state
        self.is_running = False
        self.is_shutting_down = False
        self.start_time = time.time()
        
        # Server components
        self._server: Optional[asyncio.Server] = None
        self._websocket_server: Optional[asyncio.Server] = None
        
        # Message processing
        self._message_queue: asyncio.Queue = asyncio.Queue()
        self._message_workers: List[asyncio.Task] = []
        
        # Event handlers
        self._message_handlers: Dict[str, List[Callable]] = {}
        self._startup_handlers: List[Callable] = []
        self._shutdown_handlers: List[Callable] = []
        
        # Statistics
        self._stats = {
            "messages_received": 0,
            "messages_sent": 0,
            "messages_dropped": 0,
            "connections_total": 0,
            "connections_active": 0,
            "subscriptions_total": 0,
            "errors": 0,
        }
        
        # Setup connection handlers
        self._setup_connection_handlers()
        
        logger.info("MessageBroker initialized", config=self.config.to_dict())
    
    def _setup_logging(self):
        """Setup logging configuration."""
        logging.basicConfig(
            level=getattr(logging, self.config.log_level.upper()),
            format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        )
        
        if self.config.log_file:
            file_handler = logging.FileHandler(self.config.log_file)
            file_handler.setFormatter(logging.Formatter(
                "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
            ))
            logging.getLogger().addHandler(file_handler)
        
        # Configure structlog
        structlog.configure(
            processors=[
                structlog.stdlib.filter_by_level,
                structlog.stdlib.add_logger_name,
                structlog.stdlib.add_log_level,
                structlog.stdlib.PositionalArgumentsFormatter(),
                structlog.processors.TimeStamper(fmt="iso"),
                structlog.processors.StackInfoRenderer(),
                structlog.processors.format_exc_info,
                structlog.processors.UnicodeDecoder(),
                structlog.processors.JSONRenderer() if self.config.log_format == "json" else structlog.dev.ConsoleRenderer(),
            ],
            context_class=dict,
            logger_factory=structlog.stdlib.LoggerFactory(),
            wrapper_class=structlog.stdlib.BoundLogger,
            cache_logger_on_first_use=True,
        )
    
    def _setup_connection_handlers(self):
        """Setup connection event handlers."""
        self.connection_manager.add_connect_handler(self._on_client_connect)
        self.connection_manager.add_disconnect_handler(self._on_client_disconnect)
        self.connection_manager.add_subscribe_handler(self._on_client_subscribe)
        self.connection_manager.add_unsubscribe_handler(self._on_client_unsubscribe)
    
    async def _on_client_connect(self, connection: Connection, connect_data: Dict[str, Any]):
        """Handle client connection."""
        self._stats["connections_total"] += 1
        logger.info("Client connected", 
                  client_id=connection.client_info.client_id if connection.client_info else "unknown",
                  connection_id=connection.connection_id,
                  remote_address=connection.remote_address)
    
    async def _on_client_disconnect(self, connection: Connection):
        """Handle client disconnection."""
        logger.info("Client disconnected",
                  client_id=connection.client_info.client_id if connection.client_info else "unknown",
                  connection_id=connection.connection_id,
                  remote_address=connection.remote_address)
    
    async def _on_client_subscribe(self, connection: Connection, topic: str, qos: QoSLevel):
        """Handle client subscription."""
        self._stats["subscriptions_total"] += 1
        logger.info("Client subscribed",
                  client_id=connection.client_info.client_id,
                  connection_id=connection.connection_id,
                  topic=topic,
                  qos=qos.value)
    
    async def _on_client_unsubscribe(self, connection: Connection, topic: str):
        """Handle client unsubscription."""
        logger.info("Client unsubscribed",
                  client_id=connection.client_info.client_id,
                  connection_id=connection.connection_id,
                  topic=topic)
    
    async def start(self):
        """Start the message broker."""
        if self.is_running:
            logger.warning("Broker is already running")
            return
        
        logger.info("Starting MessageBroker", host=self.config.host, port=self.config.port)
        
        try:
            # Start TCP server
            self._server = await asyncio.start_server(
                self._handle_client_connection,
                self.config.host,
                self.config.port,
                limit=self.config.max_connections
            )
            
            # Start WebSocket server if enabled
            if self.config.enable_websocket:
                self._websocket_server = await asyncio.start_server(
                    self._handle_websocket_connection,
                    self.config.host,
                    self.config.websocket_port,
                    limit=self.config.max_connections
                )
            
            # Start message workers
            self._start_message_workers()
            
            # Start health check task
            asyncio.create_task(self._health_check_loop())
            
            # Setup signal handlers
            self._setup_signal_handlers()
            
            self.is_running = True
            self.start_time = time.time()
            
            # Call startup handlers
            for handler in self._startup_handlers:
                try:
                    await handler(self)
                except Exception as e:
                    logger.error("Error in startup handler", error=str(e))
            
            logger.info("MessageBroker started successfully",
                      host=self.config.host,
                      port=self.config.port,
                      websocket_port=self.config.websocket_port if self.config.enable_websocket else None)
            
        except Exception as e:
            logger.error("Failed to start MessageBroker", error=str(e))
            await self.stop()
            raise
    
    async def stop(self):
        """Stop the message broker."""
        if not self.is_running or self.is_shutting_down:
            return
        
        logger.info("Stopping MessageBroker")
        self.is_shutting_down = True
        
        try:
            # Call shutdown handlers
            for handler in self._shutdown_handlers:
                try:
                    await handler(self)
                except Exception as e:
                    logger.error("Error in shutdown handler", error=str(e))
            
            # Stop message workers
            await self._stop_message_workers()
            
            # Close all connections
            await self.connection_manager.close_all()
            
            # Close servers
            if self._server:
                self._server.close()
                await self._server.wait_closed()
            
            if self._websocket_server:
                self._websocket_server.close()
                await self._websocket_server.wait_closed()
            
            self.is_running = False
            self.is_shutting_down = False
            
            logger.info("MessageBroker stopped successfully")
            
        except Exception as e:
            logger.error("Error stopping MessageBroker", error=str(e))
            raise
    
    async def _handle_client_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Handle incoming client connection."""
        try:
            # Create connection
            connection = await self.connection_manager.create_connection(
                reader, writer, self.protocol_handler
            )
            
            # Add message handler for incoming messages
            connection.add_message_handler(FrameType.MESSAGE, self._on_client_message)
            
            # Start connection
            await connection.start()
            
        except Exception as e:
            logger.error("Error handling client connection", error=str(e))
            if 'writer' in locals():
                writer.close()
                await writer.wait_closed()
    
    async def _handle_websocket_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Handle incoming WebSocket connection."""
        # TODO: Implement WebSocket handling
        logger.info("WebSocket connection received (not yet implemented)")
        writer.close()
        await writer.wait_closed()
    
    async def _on_client_message(self, connection: Connection, frame: ProtocolFrame):
        """Handle incoming message from client."""
        try:
            # Parse message
            message = await self.protocol_handler.handle_frame(frame)
            
            # Update statistics
            self._stats["messages_received"] += 1
            
            # Validate message
            if message.size() > self.config.max_message_size:
                await connection.send_error(413, "Message too large")
                self._stats["messages_dropped"] += 1
                return
            
            # Check message expiration
            if message.is_expired():
                logger.debug("Dropping expired message", message_id=message.headers.message_id)
                self._stats["messages_dropped"] += 1
                return
            
            # Queue message for processing
            await self._message_queue.put((connection, message))
            
            # Send acknowledgment if required
            if message.headers.qos == QoSLevel.AT_LEAST_ONCE:
                await connection.send_ack(message.headers.message_id, frame.sequence_id)
            
        except Exception as e:
            logger.error("Error handling client message", error=str(e))
            self._stats["errors"] += 1
            await connection.send_error(500, f"Internal server error: {e}")
    
    def _start_message_workers(self):
        """Start message processing workers."""
        for i in range(self.config.message_workers):
            worker = asyncio.create_task(self._message_worker(f"worker-{i}"))
            self._message_workers.append(worker)
        
        logger.info("Started message workers", count=len(self._message_workers))
    
    async def _stop_message_workers(self):
        """Stop message processing workers."""
        # Cancel all worker tasks
        for worker in self._message_workers:
            worker.cancel()
        
        # Wait for workers to finish
        if self._message_workers:
            await asyncio.gather(*self._message_workers, return_exceptions=True)
        
        self._message_workers.clear()
        logger.info("Stopped message workers")
    
    async def _message_worker(self, worker_name: str):
        """Message processing worker."""
        logger.info("Message worker started", worker=worker_name)
        
        try:
            while self.is_running and not self.is_shutting_down:
                try:
                    # Get message from queue with timeout
                    connection, message = await asyncio.wait_for(
                        self._message_queue.get(),
                        timeout=1.0
                    )
                    
                    # Process message
                    await self._process_message(connection, message)
                    
                    # Mark task as done
                    self._message_queue.task_done()
                    
                except asyncio.TimeoutError:
                    # Normal timeout, continue processing
                    continue
                except asyncio.CancelledError:
                    # Worker was cancelled
                    break
                except Exception as e:
                    logger.error("Error in message worker", worker=worker_name, error=str(e))
                    self._stats["errors"] += 1
                    
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error("Fatal error in message worker", worker=worker_name, error=str(e))
        
        logger.info("Message worker stopped", worker=worker_name)
    
    async def _process_message(self, connection: Connection, message: Message):
        """Process a message from a client."""
        try:
            # Route message based on type
            if message.headers.message_type == MessageType.PUBLISH:
                await self._handle_publish_message(connection, message)
            elif message.headers.message_type == MessageType.REQUEST:
                await self._handle_request_message(connection, message)
            elif message.headers.message_type == MessageType.REPLY:
                await self._handle_reply_message(connection, message)
            else:
                logger.warning("Unknown message type", 
                             message_type=message.headers.message_type.value,
                             message_id=message.headers.message_id)
                self._stats["messages_dropped"] += 1
                
        except Exception as e:
            logger.error("Error processing message", 
                        message_id=message.headers.message_id,
                        error=str(e))
            self._stats["errors"] += 1
    
    async def _handle_publish_message(self, connection: Connection, message: Message):
        """Handle publish message."""
        # Get all subscribers for the topic
        subscribers = self.connection_manager.get_topic_subscribers(message.headers.topic)
        
        if not subscribers:
            logger.debug("No subscribers for topic", topic=message.headers.topic)
            return
        
        # Send message to all subscribers
        for subscriber in subscribers:
            if subscriber != connection:  # Don't send back to publisher
                try:
                    await subscriber.send_message(message)
                    self._stats["messages_sent"] += 1
                except Exception as e:
                    logger.error("Error sending message to subscriber",
                               subscriber_id=subscriber.connection_id,
                               error=str(e))
                    self._stats["errors"] += 1
        
        logger.debug("Published message to subscribers",
                    topic=message.headers.topic,
                    message_id=message.headers.message_id,
                    subscriber_count=len(subscribers))
    
    async def _handle_request_message(self, connection: Connection, message: Message):
        """Handle request message."""
        # TODO: Implement request/reply pattern
        logger.info("Request message received (not yet implemented)",
                   message_id=message.headers.message_id,
                   topic=message.headers.topic)
    
    async def _handle_reply_message(self, connection: Connection, message: Message):
        """Handle reply message."""
        # TODO: Implement request/reply pattern
        logger.info("Reply message received (not yet implemented)",
                   message_id=message.headers.message_id,
                   topic=message.headers.topic)
    
    async def _health_check_loop(self):
        """Health check loop."""
        while self.is_running and not self.is_shutting_down:
            try:
                await asyncio.sleep(self.config.health_check_interval)
                
                # Update statistics
                self._stats["connections_active"] = len(self.connection_manager)
                
                # Log health status
                logger.debug("Health check",
                           active_connections=self._stats["connections_active"],
                           messages_received=self._stats["messages_received"],
                           messages_sent=self._stats["messages_sent"],
                           uptime=time.time() - self.start_time)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Error in health check loop", error=str(e))
    
    def _setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown."""
        if sys.platform != "win32":
            signal.signal(signal.SIGINT, self._signal_handler)
            signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info("Received shutdown signal", signal=signum)
        asyncio.create_task(self.stop())
    
    def add_message_handler(self, topic: str, handler: Callable):
        """Add a message handler for a specific topic.
        
        Args:
            topic: The topic to handle messages for
            handler: The handler function
        """
        if topic not in self._message_handlers:
            self._message_handlers[topic] = []
        self._message_handlers[topic].append(handler)
    
    def add_startup_handler(self, handler: Callable):
        """Add a startup handler.
        
        Args:
            handler: The handler function
        """
        self._startup_handlers.append(handler)
    
    def add_shutdown_handler(self, handler: Callable):
        """Add a shutdown handler.
        
        Args:
            handler: The handler function
        """
        self._shutdown_handlers.append(handler)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get broker statistics.
        
        Returns:
            Dictionary with broker statistics
        """
        connection_stats = self.connection_manager.get_stats()
        
        return {
            "broker": {
                "is_running": self.is_running,
                "is_shutting_down": self.is_shutting_down,
                "start_time": self.start_time,
                "uptime": time.time() - self.start_time if self.is_running else 0,
                "config": self.config.to_dict(),
            },
            "connections": connection_stats,
            "messages": self._stats.copy(),
        }
    
    def get_health(self) -> Dict[str, Any]:
        """Get broker health status.
        
        Returns:
            Dictionary with health status
        """
        stats = self.get_stats()
        
        return {
            "status": "healthy" if self.is_running and not self.is_shutting_down else "unhealthy",
            "timestamp": time.time(),
            "uptime": stats["broker"]["uptime"],
            "active_connections": stats["connections"]["active_connections"],
            "max_connections": stats["connections"]["max_connections"],
            "messages_received": stats["messages"]["messages_received"],
            "messages_sent": stats["messages"]["messages_sent"],
            "errors": stats["messages"]["errors"],
        }
    
    async def run_forever(self):
        """Run the broker forever until shutdown."""
        await self.start()
        
        try:
            # Keep running until shutdown
            while self.is_running:
                await asyncio.sleep(1.0)
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt")
        finally:
            await self.stop()
    
    def __str__(self) -> str:
        """String representation of the broker."""
        return f"MessageBroker(host={self.config.host}, port={self.config.port}, running={self.is_running})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the broker."""
        return (f"MessageBroker(config={self.config}, "
                f"is_running={self.is_running}, "
                f"connections={len(self.connection_manager)})")