"""Context manager examples (current feature set)

Demonstrates:
 - Using PublisherClient and SubscriberClient with async context managers
 - Nested contexts (separate publisher/subscriber lifetimes)
 - Basic error handling

Removed / not yet implemented:
Feature status summary:
 - Demonstrates only currently working subset (basic pub/sub)
 - Future additions will extend SubscriptionOptions semantics
 - Safe to copy/paste for quick experiments
 - Unified Client abstraction
 - Convenience helper functions publish_message / subscribe_to_topic
 - Advanced QoS redelivery / durable / queue groups
 - Request/Reply or stream APIs
"""

import asyncio
import logging
from pymebo.client.publisher import PublisherClient, PublishOptions
from pymebo.client.subscriber import SubscriberClient, SubscriptionOptions

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def basic_context_manager_example():
    """Basic single context example.

    Uses a single SubscriberClient context and a temporary PublisherClient
    (outside of context) for simplicity. Shows automatic connect/disconnect.
    """
    async with SubscriberClient(host="localhost", port=4222) as subscriber:
        logger.info("Subscriber connected (context entered)")

        async def handler(message):
            logger.info("Subscriber got: %s", message.get_payload_as_string())

        sub_id = await subscriber.subscribe(
            topic="example.context",
            message_handler=handler,
            options=SubscriptionOptions()
        )
        logger.info("Subscribed to example.context (%s)", sub_id)

        publisher = PublisherClient(host="localhost", port=4222)
        await publisher.connect()
        try:
            await publisher.publish(
                topic="example.context",
                data="Hello from context manager!",
                options=PublishOptions()
            )
            logger.info("Published message")
            await asyncio.sleep(0.5)
        finally:
            await publisher.disconnect()
            logger.info("Publisher disconnected")

        await subscriber.unsubscribe(sub_id)
        logger.info("Unsubscribed; leaving context will disconnect subscriber")


async def nested_context_manager_example():
    """Nested contexts example using separate publisher/subscriber."""
    async with PublisherClient(host="localhost", port=4222, client_id="publisher") as publisher:
        logger.info("Publisher connected (nested)")
        async with SubscriberClient(host="localhost", port=4222, client_id="subscriber") as subscriber:
            logger.info("Subscriber connected (nested)")
            received = []

            async def handler(message):
                txt = message.get_payload_as_string()
                received.append(txt)
                logger.info("Nested subscriber received: %s", txt)

            sub_id = await subscriber.subscribe(
                topic="example.nested",
                message_handler=handler,
                options=SubscriptionOptions()
            )
            await publisher.publish(
                topic="example.nested",
                data="Hello from nested context!",
                options=PublishOptions()
            )
            await asyncio.sleep(0.5)
            await subscriber.unsubscribe(sub_id)
            logger.info("Nested example completed (%d messages)", len(received))


async def error_handling_example():
    """Show failure path when broker unreachable."""
    try:
        async with PublisherClient(host="localhost", port=9999) as pub:
            await pub.publish("test", "won't send")
    except Exception as e:
        logger.error("Connection failed as expected: %s", e)
    logger.info("Resources cleaned up despite failure")


async def main():
    """Main function demonstrating context manager usage."""
    
    # Basic context manager example
    logger.info("=== Basic Context Manager Example ===")
    await basic_context_manager_example()
    
    # Nested context manager example
    logger.info("\n=== Nested Context Manager Example ===")
    await nested_context_manager_example()
    
    # Error handling example
    logger.info("\n=== Error Handling Example ===")
    await error_handling_example()


if __name__ == "__main__":
    asyncio.run(main())