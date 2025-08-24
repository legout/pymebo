"""Request/Reply placeholder (NOT IMPLEMENTED)

The request/reply pattern is planned but not yet implemented in the broker
or client. This file intentionally documents the future API intent while
preventing accidental usage of non-existent features.

Planned high-level flow (subject to change):
 1. Client publishes request message with reply_to ephemeral inbox topic
 2. Server/Service subscriber handles request and publishes response to reply_to
 3. Original requester awaits a response correlated by correlation_id

Current status:
Feature status summary:
 - PublisherClient.request / request_json intentionally raise
 - This file guards users from assuming functionality exists
 - PublisherClient.request / request_json raise NotImplementedError
 - No server-side routing for reply inbox topics

Running this script will just print an informational notice.
"""

import asyncio
import logging

from pymebo.client.publisher import PublisherClient


# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    logger.info("Request/Reply not implemented. Showing NotImplementedError from client side.")
    client = PublisherClient()
    try:
        await client.connect()
        try:
            await client.request("example.requests", "test")  # type: ignore[arg-type]
        except NotImplementedError as e:
            logger.info("As expected: %s", e)
    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())