# Python Message Broker

A high-performance, feature-rich Python message broker with pub/sub, request/reply patterns, and NATS JetStream-like capabilities. Built from scratch with no external dependencies, designed for standalone operation with future distributed scaling capabilities.

## Features

### Core Messaging Patterns
- **Pub/Sub Messaging**: Full publish/subscribe support with wildcard topic matching
- **Request/Reply Pattern**: Correlation-based request/response messaging with timeout handling
- **Quality of Service**: At-most-once and at-least-once delivery guarantees

### Advanced Features
- **Message Persistence**: Durable message storage with configurable retention policies
- **Streams**: JetStream-like streams with message sequencing and ordering guarantees
- **Consumer Groups**: Load balancing and message acknowledgment with redelivery
- **Message Filtering**: Selective message consumption based on content filters
- **Wildcard Support**: Advanced topic matching with `*` and `>` wildcards

### Operations & Monitoring
- **Management API**: RESTful API for configuration and control
- **Metrics & Monitoring**: Comprehensive metrics collection and health checks
- **Logging**: Structured logging with multiple output formats
- **CLI Tools**: Command-line interface for broker management

### Performance & Scalability
- **High Throughput**: 50,000+ messages/second (1KB messages)
- **Low Latency**: < 5ms for in-memory, < 50ms for persisted messages
- **High Concurrency**: 10,000+ concurrent connections
- **Scalable Architecture**: Designed for easy scaling from single-node to distributed deployment

## Quick Start

### Installation

```bash
# Clone the repository
git clone https://github.com/your-org/python-message-broker.git
cd python-message-broker

# Install the package
pip install -e .

# Or install with development dependencies
pip install -e .[dev]
```

### Starting the Broker

```bash
# Start the broker with default settings
message-broker start

# Start with custom configuration
message-broker start --config config/broker.yaml

# Start with specific port and host
message-broker start --host 0.0.0.0 --port 4222
```

### Basic Usage

#### Publisher Example

```python
import asyncio
from client.publisher import Publisher

async def main():
    # Create publisher
    publisher = Publisher("localhost", 4222)
    
    # Connect to broker
    await publisher.connect()
    
    # Publish messages
    for i in range(10):
        await publisher.publish(
            topic="orders.new",
            payload={"order_id": i, "amount": 100.0},
            qos=1  # At-least-once delivery
        )
    
    # Close connection
    await publisher.close()

if __name__ == "__main__":
    asyncio.run(main())
```

#### Subscriber Example

```python
import asyncio
from client.subscriber import Subscriber

async def message_handler(topic, message):
    print(f"Received message from {topic}: {message}")

async def main():
    # Create subscriber
    subscriber = Subscriber("localhost", 4222)
    
    # Connect to broker
    await subscriber.connect()
    
    # Subscribe to topic with wildcard
    await subscriber.subscribe("orders.*", message_handler)
    
    # Keep running
    try:
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        pass
    
    # Close connection
    await subscriber.close()

if __name__ == "__main__":
    asyncio.run(main())
```

#### Request/Reply Example

```python
import asyncio
from client.request_reply import RequestReplyClient

async def service_handler(request):
    # Process the request
    order_id = request.payload.get("order_id")
    return {"status": "processed", "order_id": order_id}

async def main():
    # Create client
    client = RequestReplyClient("localhost", 4222)
    
    # Connect to broker
    await client.connect()
    
    # Register service
    await client.register_service("orders.process", service_handler)
    
    # Send request
    response = await client.request(
        service="orders.process",
        payload={"order_id": 123, "amount": 100.0},
        timeout=5.0
    )
    
    print(f"Response: {response}")
    
    # Close connection
    await client.close()

if __name__ == "__main__":
    asyncio.run(main())
```

## Architecture

The broker is built with a modular architecture that separates concerns and enables easy scaling:

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Publisher     │    │   Subscriber    │    │ Request/Reply   │
│    Client       │    │    Client       │    │    Client       │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘
          │                      │                      │
          └──────────────────────┼──────────────────────┘
                                 │
                    ┌─────────────▼─────────────┐
                    │      Protocol Layer       │
                    │  (TCP/WebSocket/Auth)     │
                    └─────────────┬─────────────┘
                                  │
                    ┌─────────────▼─────────────┐
                    │      Core Broker         │
                    │  (Router/Handler)        │
                    └─────────────┬─────────────┘
                                  │
          ┌───────────────────────┼───────────────────────┐
          │                       │                       │
┌─────────▼─────────┐ ┌────────▼────────┐ ┌─────────▼─────────┐
│   Pub/Sub Engine  │ │ Request/Reply   │ │   Storage Layer   │
│                   │ │    Engine       │ │ (Memory + Disk)   │
└─────────┬─────────┘ └────────┬────────┘ └─────────┬─────────┘
          │                       │                       │
          └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────▼─────────────┐
                    │   JetStream Features     │
                    │ (Streams/Consumers/Filter)│
                    └─────────────┬─────────────┘
                                  │
                    ┌─────────────▼─────────────┐
                    │   Management & Monitoring │
                    │   (API/Metrics/Logs)     │
                    └───────────────────────────┘
```

## Configuration

The broker can be configured through YAML configuration files or environment variables:

### Example Configuration

```yaml
# config/broker.yaml
server:
  host: "0.0.0.0"
  port: 4222
  max_connections: 10000
  
storage:
  type: "hybrid"  # memory, disk, hybrid
  memory:
    max_size: "1GB"
  disk:
    path: "./data"
    max_size: "10GB"
  
streams:
  retention:
    default_policy: "limits"
    max_messages: 1000000
    max_age: "7d"
  
monitoring:
  metrics_enabled: true
  health_check_interval: 30
  log_level: "INFO"
  
auth:
  enabled: false
  # Authentication configuration
```

## Performance

The broker is designed for high performance with the following targets:

| Metric | Target | Notes |
|--------|--------|-------|
| Throughput | 50,000+ msg/sec | 1KB messages |
| Latency (in-memory) | < 5ms | P99 latency |
| Latency (persisted) | < 50ms | P99 latency |
| Connections | 10,000+ | Concurrent connections |
| Message Size | Up to 10MB | Per message |
| Storage | Millions | Efficient handling |

## Development

### Setting Up Development Environment

```bash
# Clone the repository
git clone https://github.com/your-org/python-message-broker.git
cd python-message-broker

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install development dependencies
pip install -e .[dev]

# Install pre-commit hooks
pre-commit install
```

### Running Tests

```bash
# Run all tests
pytest

# Run with coverage
pytest --cov=broker --cov=client --cov-report=html

# Run specific test categories
pytest tests/unit/
pytest tests/integration/
pytest tests/performance/
```

### Code Quality

```bash
# Format code
black broker/ client/ tests/

# Sort imports
isort broker/ client/ tests/

# Lint code
flake8 broker/ client/ tests/

# Type checking
mypy broker/ client/
```

## Documentation

- [Architecture Overview](docs/architecture.md)
- [API Reference](docs/api_reference.md)
- [Deployment Guide](docs/deployment.md)
- [Examples](examples/)

## Contributing

We welcome contributions! Please see our [Contributing Guidelines](CONTRIBUTING.md) for details.

### Development Workflow

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Make your changes
4. Add tests for new functionality
5. Ensure all tests pass (`pytest`)
6. Format your code (`black` and `isort`)
7. Commit your changes (`git commit -m 'Add amazing feature'`)
8. Push to the branch (`git push origin feature/amazing-feature`)
9. Open a Pull Request

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Support

- **Documentation**: [docs/](docs/)
- **Issues**: [GitHub Issues](https://github.com/your-org/python-message-broker/issues)
- **Discussions**: [GitHub Discussions](https://github.com/your-org/python-message-broker/discussions)

## Roadmap

- [ ] Single-node implementation with all core features
- [ ] Performance optimization and benchmarking
- [ ] Distributed cluster implementation
- [ ] Multi-datacenter support
- [ ] Advanced monitoring and observability
- [ ] Additional client libraries (JavaScript, Go, etc.)

## Acknowledgments

- Inspired by NATS and NATS JetStream
- Built with Python's asyncio ecosystem
- Designed for scalability and performance