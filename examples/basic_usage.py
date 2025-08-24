"""Basic publish/subscribe example (current implementation status)

This example reflects the CURRENT capabilities of the codebase:
 - Exact topic publish/subscribe only (no wildcards yet)
 - QoS AT_MOST_ONCE and AT_LEAST_ONCE (redelivery not implemented)
 - Request/Reply, streams, filtering, persistence NOT implemented
 - Uses separate publisher and subscriber client classes

Run the broker separately, then execute this script.

Feature status summary:
 - Supported here: connect, subscribe, publish text/json
 - Pending: request/reply, streams, persistence, wildcard topics, consumer ack path
 - Experimental: QoS AT_LEAST_ONCE (no redelivery logic yet)
"""

import asyncio
import logging
from pymebo.client.publisher import PublisherClient, PublishOptions
from pymebo.client.subscriber import SubscriberClient, SubscriptionOptions

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    """Main function demonstrating basic client usage."""
    
    publisher = PublisherClient(host="localhost", port=4222)
    subscriber = SubscriberClient(host="localhost", port=4222)

    try:
        await subscriber.connect()
        await publisher.connect()
        logger.info("Publisher and Subscriber connected")

        # Message handler
        async def message_handler(message):
            logger.info("Subscriber received: %s", message.get_payload_as_string())

        subscription_id = await subscriber.subscribe(
            topic="example.basic",
            message_handler=message_handler,
            options=SubscriptionOptions()
        )
        logger.info("Subscribed to example.basic")

        # Publish plain text
        await publisher.publish(
            topic="example.basic",
            data="Hello, World!",
            options=PublishOptions()
        )
        logger.info("Published text message")

        await asyncio.sleep(0.5)

        # Publish JSON (will be encoded as string by publish_json convenience)
        await publisher.publish_json(
            topic="example.basic",
            data={"type": "greeting", "content": "Hello, JSON!"},
            options=PublishOptions()
        )
        logger.info("Published JSON message")

        await asyncio.sleep(0.5)

        # Cleanup
        await subscriber.unsubscribe(subscription_id)
        logger.info("Unsubscribed")
    except Exception as e:
        logger.error("Example error: %s", e)
    finally:
        await publisher.disconnect()
        await subscriber.disconnect()
        logger.info("Disconnected both clients")


if __name__ == "__main__":
    asyncio.run(main())