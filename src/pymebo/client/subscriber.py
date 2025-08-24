"""
Subscriber client for the message broker.

This module provides the subscriber client implementation for subscribing
to topics and receiving messages from the message broker.
"""

import asyncio
import logging
import time
from typing import Optional, Dict, Any, Callable, Set, List, Union
from dataclasses import dataclass
from enum import Enum

from .base import BaseClient, ClientError, ConnectionError
from ..broker.core.message import Message, MessageHeaders, QoSLevel, MessageType
from ..broker.core.protocol import FrameType

logger = logging.getLogger(__name__)


class SubscriptionState(Enum):
    """Subscription states."""
    ACTIVE = "active"
    INACTIVE = "inactive"
    PENDING = "pending"
    ERROR = "error"


@dataclass
class SubscriptionOptions:
    """Options for creating subscriptions."""
    
    qos: QoSLevel = QoSLevel.AT_MOST_ONCE
    durable: bool = False
    queue_group: Optional[str] = None
    max_in_flight: int = 10
    ack_timeout: float = 30.0
    auto_ack: bool = True
    deliver_all_available: bool = False
    start_at_sequence: Optional[int] = None
    start_at_time: Optional[float] = None
    
    def __post_init__(self):
        """Validate options after initialization."""
        if self.max_in_flight <= 0:
            raise ValueError("max_in_flight must be positive")
        if self.ack_timeout <= 0:
            raise ValueError("ack_timeout must be positive")


@dataclass
class Subscription:
    """Represents a subscription to a topic."""
    
    topic: str
    options: SubscriptionOptions
    state: SubscriptionState = SubscriptionState.PENDING
    subscription_id: Optional[str] = None
    created_at: float = 0
    message_count: int = 0
    error_count: int = 0
    last_message_time: Optional[float] = None
    
    def __post_init__(self):
        """Initialize subscription after creation."""
        self.created_at = time.time()


class SubscriberClient(BaseClient):
    """Subscriber client for the message broker."""
    
    def __init__(self, *args, **kwargs):
        """Initialize the subscriber client."""
        super().__init__(*args, **kwargs)
        
        # Subscription management
        self._subscriptions: Dict[str, Subscription] = {}
        self._message_handlers: Dict[str, Callable] = {}
        
        # Subscriber statistics
        self.subscribe_stats = {
            "subscriptions_created": 0,
            "subscriptions_active": 0,
            "messages_received": 0,
            "messages_processed": 0,
            "messages_acked": 0,
            "processing_errors": 0,
            "subscription_errors": 0,
        }
        
        # Message processing
        self._processing_semaphore = asyncio.Semaphore(100)  # Limit concurrent processing
        self._ack_tasks: Set[asyncio.Task] = set()
        
        logger.info("SubscriberClient initialized", client_id=self.client_id)
    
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
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        options = options or SubscriptionOptions()
        
        # Create subscription
        subscription = Subscription(topic=topic, options=options)
        # Use topic as key (no server-issued subscription id yet)
        subscription_id = topic
        subscription.subscription_id = subscription_id
        self._subscriptions[subscription_id] = subscription
        self._message_handlers[subscription_id] = message_handler
        
        # Update statistics
        self.subscribe_stats["subscriptions_created"] += 1
        
        try:
            # Send subscribe frame
            subscribe_frame = self.protocol_handler.create_subscribe_frame(
                topic=topic,
                qos=options.qos,
            )
            
            await self.protocol_handler.write_frame(self.writer, subscribe_frame)
            
            # Update subscription state
            subscription.state = SubscriptionState.ACTIVE
            self.subscribe_stats["subscriptions_active"] += 1
            
            logger.info("Subscription created",
                       client_id=self.client_id,
                       topic=topic,
                       subscription_id=subscription_id,
                       qos=options.qos.value)
            
            return subscription_id
            
        except Exception as e:
            subscription.state = SubscriptionState.ERROR
            self.subscribe_stats["subscription_errors"] += 1
            logger.error("Error creating subscription",
                        client_id=self.client_id,
                        topic=topic,
                        subscription_id=subscription_id,
                        error=str(e))
            raise ClientError(f"Failed to create subscription: {e}")
    
    async def unsubscribe(self, subscription_id: str) -> None:
        """Unsubscribe from a topic.
        
        Args:
            subscription_id: The subscription ID to unsubscribe
        """
        if subscription_id not in self._subscriptions:
            raise ClientError(f"Subscription not found: {subscription_id}")
        
        subscription = self._subscriptions[subscription_id]
        
        try:
            # Send unsubscribe frame
            unsubscribe_frame = self.protocol_handler.create_unsubscribe_frame(
                topic=subscription_id
            )
            
            await self.protocol_handler.write_frame(self.writer, unsubscribe_frame)
            
            # Update subscription state
            subscription.state = SubscriptionState.INACTIVE
            self.subscribe_stats["subscriptions_active"] -= 1
            
            # Remove handlers
            self._message_handlers.pop(subscription_id, None)
            
            logger.info("Unsubscribed",
                       client_id=self.client_id,
                       topic=subscription.topic,
                       subscription_id=subscription_id)
            
        except Exception as e:
            subscription.state = SubscriptionState.ERROR
            self.subscribe_stats["subscription_errors"] += 1
            logger.error("Error unsubscribing",
                        client_id=self.client_id,
                        subscription_id=subscription_id,
                        error=str(e))
            raise ClientError(f"Failed to unsubscribe: {e}")
    
    async def unsubscribe_all(self) -> None:
        """Unsubscribe from all topics."""
        subscription_ids = list(self._subscriptions.keys())
        
        for subscription_id in subscription_ids:
            try:
                await self.unsubscribe(subscription_id)
            except Exception as e:
                logger.error("Error unsubscribing from all",
                           client_id=self.client_id,
                           subscription_id=subscription_id,
                           error=str(e))
    
    async def ack_message(self, message: Message) -> None:
        """Acknowledge a message.
        
        Args:
            message: The message to acknowledge
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Create and send ACK frame
            ack_frame = self.protocol_handler.create_ack_frame(
                message_id=message.headers.message_id
            )
            
            await self.protocol_handler.write_frame(self.writer, ack_frame)
            
            # Update statistics
            self.subscribe_stats["messages_acked"] += 1
            
            logger.debug("Message acknowledged",
                        client_id=self.client_id,
                        message_id=message.headers.message_id,
                        topic=message.headers.topic)
            
        except Exception as e:
            logger.error("Error acknowledging message",
                        client_id=self.client_id,
                        message_id=message.headers.message_id,
                        error=str(e))
            raise ClientError(f"Failed to acknowledge message: {e}")
    
    async def nack_message(self, message: Message) -> None:
        """Negative acknowledge a message.
        
        Args:
            message: The message to negatively acknowledge
        """
        if not self.is_connected():
            raise ConnectionError("Not connected to broker")
        
        try:
            # Create and send NACK frame
            nack_frame = self.protocol_handler.create_nack_frame(
                message_id=message.headers.message_id
            )
            
            await self.protocol_handler.write_frame(self.writer, nack_frame)
            
            logger.debug("Message negatively acknowledged",
                        client_id=self.client_id,
                        message_id=message.headers.message_id,
                        topic=message.headers.topic)
            
        except Exception as e:
            logger.error("Error negatively acknowledging message",
                        client_id=self.client_id,
                        message_id=message.headers.message_id,
                        error=str(e))
            raise ClientError(f"Failed to negatively acknowledge message: {e}")
    
    async def _handle_message(self, message: Message) -> None:
        """Handle an incoming message.
        
        Args:
            message: The message to handle
        """
        # Update statistics
        self.subscribe_stats["messages_received"] += 1
        
        # Find subscription
        subscription_id = message.headers.topic  # map topic directly
        if subscription_id not in self._subscriptions:
            logger.debug("Message for unsubscribed topic ignored",
                        client_id=self.client_id,
                        topic=message.headers.topic,
                        message_id=message.headers.message_id)
            return
        
        subscription = self._subscriptions[subscription_id]
        
        # Update subscription statistics
        subscription.message_count += 1
        subscription.last_message_time = time.time()
        
        # Get message handler
        handler = self._message_handlers.get(subscription_id)
        if not handler:
            logger.warning("No handler for subscription",
                         client_id=self.client_id,
                         subscription_id=subscription_id)
            return
        
        # Process message with semaphore to limit concurrency
        async with self._processing_semaphore:
            try:
                # Process message
                result = await self._process_message(handler, message, subscription)
                
                # Auto-ack if enabled and processing was successful
                # Currently broker-level per-message ack only for QoS AT_LEAST_ONCE; we skip since server already acks publisher
                # Future: implement consumer ACK path once broker supports it.
                
                # Update statistics
                self.subscribe_stats["messages_processed"] += 1
                
                logger.debug("Message processed",
                            client_id=self.client_id,
                            subscription_id=subscription_id,
                            message_id=message.headers.message_id)
                
            except Exception as e:
                subscription.error_count += 1
                self.subscribe_stats["processing_errors"] += 1
                
                logger.error("Error processing message",
                            client_id=self.client_id,
                            subscription_id=subscription_id,
                            message_id=message.headers.message_id,
                            error=str(e))
                
                # Negative acknowledge if auto-ack is enabled
                if subscription.options.auto_ack and message.headers.qos != QoSLevel.AT_MOST_ONCE:
                    try:
                        await self.nack_message(message)
                    except Exception as nack_error:
                        logger.error("Error negatively acknowledging failed message",
                                    client_id=self.client_id,
                                    message_id=message.headers.message_id,
                                    error=str(nack_error))
    
    async def _process_message(
        self,
        handler: Callable[[Message], Any],
        message: Message,
        subscription: Subscription
    ) -> Any:
        """Process a message with the given handler.
        
        Args:
            handler: The message handler function
            message: The message to process
            subscription: The subscription
            
        Returns:
            The result of the handler
        """
        # Check if handler is async
        if asyncio.iscoroutinefunction(handler):
            # Async handler
            if subscription.options.ack_timeout > 0:
                # Run with timeout
                return await asyncio.wait_for(
                    handler(message),
                    timeout=subscription.options.ack_timeout
                )
            else:
                # Run without timeout
                return await handler(message)
        else:
            # Sync handler - run in executor
            loop = asyncio.get_event_loop()
            if subscription.options.ack_timeout > 0:
                # Run with timeout
                return await asyncio.wait_for(
                    loop.run_in_executor(None, handler, message),
                    timeout=subscription.options.ack_timeout
                )
            else:
                # Run without timeout
                return await loop.run_in_executor(None, handler, message)
    
    def get_subscription(self, subscription_id: str) -> Optional[Subscription]:
        """Get a subscription by ID.
        
        Args:
            subscription_id: The subscription ID
            
        Returns:
            The subscription or None if not found
        """
        return self._subscriptions.get(subscription_id)
    
    def get_subscriptions(self) -> List[Subscription]:
        """Get all subscriptions.
        
        Returns:
            List of all subscriptions
        """
        return list(self._subscriptions.values())
    
    def get_active_subscriptions(self) -> List[Subscription]:
        """Get active subscriptions.
        
        Returns:
            List of active subscriptions
        """
        return [s for s in self._subscriptions.values() if s.state == SubscriptionState.ACTIVE]
    
    def get_subscribe_stats(self) -> Dict[str, Any]:
        """Get subscriber statistics.
        
        Returns:
            Dictionary with subscriber statistics
        """
        return {
            **self.subscribe_stats,
            "subscription_count": len(self._subscriptions),
            "active_subscription_count": len(self.get_active_subscriptions()),
        }
    
    def get_stats(self) -> Dict[str, Any]:
        """Get client statistics including subscriber stats.
        
        Returns:
            Dictionary with client statistics
        """
        stats = super().get_stats()
        stats["subscribe_stats"] = self.get_subscribe_stats()
        stats["subscriptions"] = [
            {
                "topic": s.topic,
                "subscription_id": s.subscription_id,
                "state": s.state.value,
                "options": {
                    "qos": s.options.qos.value,
                    "durable": s.options.durable,
                    "queue_group": s.options.queue_group,
                    "max_in_flight": s.options.max_in_flight,
                    "auto_ack": s.options.auto_ack,
                },
                "message_count": s.message_count,
                "error_count": s.error_count,
                "created_at": s.created_at,
                "last_message_time": s.last_message_time,
            }
            for s in self._subscriptions.values()
        ]
        return stats
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.unsubscribe_all()
        await super().__aexit__(exc_type, exc_val, exc_tb)
    
    def __str__(self) -> str:
        """String representation of the subscriber client."""
        return f"SubscriberClient(client_id={self.client_id}, state={self.state.value}, subscriptions={len(self._subscriptions)})"
    
    def __repr__(self) -> str:
        """Detailed string representation of the subscriber client."""
        return (f"SubscriberClient(client_id={self.client_id}, "
                f"state={self.state.value}, "
                f"host={self.host}:{self.port}, "
                f"subscriptions={len(self._subscriptions)}, "
                f"active={len(self.get_active_subscriptions())}, "
                f"received={self.subscribe_stats['messages_received']}, "
                f"processed={self.subscribe_stats['messages_processed']})")