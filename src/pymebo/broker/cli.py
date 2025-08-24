"""
Command-line interface for the message broker.

This module provides a CLI for starting and managing the message broker.
"""

import asyncio
import click
import json
import logging
import signal
import sys
from pathlib import Path
from typing import Optional

from .core.broker import MessageBroker, BrokerConfig
from .core.connection import ConnectionManager

logger = logging.getLogger(__name__)


@click.group()
@click.version_option(version="0.1.0")
@click.option("--log-level", default="INFO", help="Logging level")
@click.option("--log-file", help="Log file path")
@click.pass_context
def cli(ctx, log_level, log_file):
    """Message Broker CLI."""
    ctx.ensure_object(dict)
    ctx.obj["log_level"] = log_level
    ctx.obj["log_file"] = log_file


@cli.command()
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=4222, type=int, help="Port to listen on")
@click.option("--config", help="Configuration file path")
@click.option("--max-connections", default=10000, type=int, help="Maximum connections")
@click.option("--binary/--no-binary", default=True, help="Use binary protocol")
@click.option("--websocket/--no-websocket", default=True, help="Enable WebSocket support")
@click.pass_context
def start(ctx, host, port, config, max_connections, binary, websocket):
    """Start the message broker."""
    
    # Setup logging
    log_level = ctx.obj.get("log_level", "INFO")
    log_file = ctx.obj.get("log_file")
    
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    
    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setFormatter(logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        ))
        logging.getLogger().addHandler(file_handler)
    
    # Load configuration
    if config:
        try:
            broker_config = BrokerConfig.from_file(config)
            click.echo(f"Loaded configuration from {config}")
        except Exception as e:
            click.echo(f"Error loading configuration: {e}", err=True)
            sys.exit(1)
    else:
        broker_config = BrokerConfig()
    
    # Override with command-line options
    broker_config.host = host
    broker_config.port = port
    broker_config.max_connections = max_connections
    broker_config.use_binary_protocol = binary
    broker_config.enable_websocket = websocket
    
    # Create and start broker
    broker = MessageBroker(broker_config)
    
    # Setup signal handlers
    def signal_handler(signum, frame):
        click.echo(f"\nReceived signal {signum}, shutting down...")
        asyncio.create_task(broker.stop())
    
    if sys.platform != "win32":
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
    
    # Start broker
    click.echo(f"Starting message broker on {host}:{port}")
    
    try:
        asyncio.run(broker.run_forever())
    except KeyboardInterrupt:
        click.echo("\nShutting down...")
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cli.command()
@click.option("--host", default="localhost", help="Broker host")
@click.option("--port", default=4222, type=int, help="Broker port")
@click.option("--timeout", default=5.0, type=float, help="Connection timeout")
@click.pass_context
def health(ctx, host, port, timeout):
    """Check broker health."""
    import aiohttp
    
    async def check_health():
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as session:
                async with session.get(f"http://{host}:{port}/health") as response:
                    if response.status == 200:
                        data = await response.json()
                        click.echo(f"Broker is healthy (status: {data.get('status')})")
                        click.echo(f"Uptime: {data.get('uptime', 0):.1f}s")
                        click.echo(f"Active connections: {data.get('active_connections', 0)}")
                        click.echo(f"Messages received: {data.get('messages_received', 0)}")
                        click.echo(f"Messages sent: {data.get('messages_sent', 0)}")
                        return True
                    else:
                        click.echo(f"Broker returned status {response.status}", err=True)
                        return False
        except Exception as e:
            click.echo(f"Error connecting to broker: {e}", err=True)
            return False
    
    result = asyncio.run(check_health())
    sys.exit(0 if result else 1)


@cli.command()
@click.option("--host", default="localhost", help="Broker host")
@click.option("--port", default=4222, type=int, help="Broker port")
@click.option("--timeout", default=5.0, type=float, help="Connection timeout")
@click.pass_context
def stats(ctx, host, port, timeout):
    """Get broker statistics."""
    import aiohttp
    
    async def get_stats():
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=timeout)) as session:
                async with session.get(f"http://{host}:{port}/stats") as response:
                    if response.status == 200:
                        data = await response.json()
                        click.echo("Broker Statistics:")
                        click.echo(f"  Status: {'Running' if data.get('broker', {}).get('is_running') else 'Stopped'}")
                        click.echo(f"  Uptime: {data.get('broker', {}).get('uptime', 0):.1f}s")
                        click.echo(f"  Active connections: {data.get('connections', {}).get('active_connections', 0)}")
                        click.echo(f"  Total connections: {data.get('connections', {}).get('total_connections', 0)}")
                        click.echo(f"  Unique clients: {data.get('connections', {}).get('unique_clients', 0)}")
                        click.echo(f"  Messages received: {data.get('messages', {}).get('messages_received', 0)}")
                        click.echo(f"  Messages sent: {data.get('messages', {}).get('messages_sent', 0)}")
                        click.echo(f"  Messages dropped: {data.get('messages', {}).get('messages_dropped', 0)}")
                        click.echo(f"  Errors: {data.get('messages', {}).get('errors', 0)}")
                        return True
                    else:
                        click.echo(f"Broker returned status {response.status}", err=True)
                        return False
        except Exception as e:
            click.echo(f"Error connecting to broker: {e}", err=True)
            return False
    
    result = asyncio.run(get_stats())
    sys.exit(0 if result else 1)


@cli.command()
@click.option("--output", default="config/broker.yaml", help="Output configuration file")
@click.pass_context
def init_config(ctx, output):
    """Initialize a default configuration file."""
    
    config = BrokerConfig()
    config_dict = config.to_dict()
    
    # Convert to YAML format
    yaml_content = f"""# Message Broker Configuration
# Generated by 'message-broker init-config'

# Server Configuration
server:
  host: {config_dict['host']}
  port: {config_dict['port']}
  max_connections: {config_dict['max_connections']}

# Protocol Configuration
protocol:
  use_binary: {config_dict['use_binary_protocol']}
  enable_websocket: {config_dict['enable_websocket']}
  websocket_port: {config_dict['websocket_port']}

# Storage Configuration
storage:
  type: {config_dict['storage_type']}
  path: {config_dict['storage_path']}
  max_memory: {config_dict['max_memory_storage']}
  max_disk: {config_dict['max_disk_storage']}

# Performance Configuration
performance:
  io_loop_workers: {config_dict['io_loop_workers']}
  message_workers: {config_dict['message_workers']}
  enable_compression: {config_dict['enable_compression']}
  batch_size: {config_dict['batch_size']}
  batch_timeout: {config_dict['batch_timeout']}

# Security Configuration
security:
  enable_auth: {config_dict['enable_auth']}
  auth_timeout: {config_dict['auth_timeout']}
  tls_enabled: {config_dict['tls_enabled']}
  tls_cert_file: {config_dict['tls_cert_file'] or 'null'}
  tls_key_file: {config_dict['tls_key_file'] or 'null'}

# Logging Configuration
logging:
  level: {config_dict['log_level']}
  format: {config_dict['log_format']}
  file: {config_dict['log_file'] or 'null'}

# Monitoring Configuration
monitoring:
  enable_metrics: {config_dict['enable_metrics']}
  metrics_port: {config_dict['metrics_port']}
  health_check_interval: {config_dict['health_check_interval']}

# Message Configuration
messages:
  max_size: {config_dict['max_message_size']}
  default_qos: {config_dict['default_qos']}
  ttl: {config_dict['message_ttl']}

# Retention Configuration
retention:
  default_policy: {config_dict['default_retention_policy']}
  max_messages_per_topic: {config_dict['max_messages_per_topic']}
  max_retention_age: {config_dict['max_retention_age']}
"""
    
    # Create output directory if it doesn't exist
    output_path = Path(output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    
    # Write configuration file
    with open(output_path, 'w') as f:
        f.write(yaml_content)
    
    click.echo(f"Configuration file created at {output}")


@cli.command()
@click.option("--topic", required=True, help="Topic to publish to")
@click.option("--message", required=True, help="Message to publish")
@click.option("--host", default="localhost", help="Broker host")
@click.option("--port", default=4222, type=int, help="Broker port")
@click.option("--qos", default=0, type=int, help="QoS level (0, 1)")
@click.pass_context
def publish(ctx, topic, message, host, port, qos):
    """Publish a message to a topic."""
    
    async def publish_message():
        try:
            from client.publisher import Publisher
            
            publisher = Publisher(host, port)
            await publisher.connect()
            
            await publisher.publish(
                topic=topic,
                payload=message,
                qos=qos
            )
            
            await publisher.close()
            click.echo(f"Message published to {topic}")
            return True
            
        except Exception as e:
            click.echo(f"Error publishing message: {e}", err=True)
            return False
    
    result = asyncio.run(publish_message())
    sys.exit(0 if result else 1)


@cli.command()
@click.option("--topic", required=True, help="Topic to subscribe to")
@click.option("--host", default="localhost", help="Broker host")
@click.option("--port", default=4222, type=int, help="Broker port")
@click.option("--timeout", default=30, type=int, help="Subscribe timeout in seconds")
@click.pass_context
def subscribe(ctx, topic, host, port, timeout):
    """Subscribe to a topic and print messages."""
    
    async def subscribe_to_topic():
        try:
            from client.subscriber import Subscriber
            
            subscriber = Subscriber(host, port)
            await subscriber.connect()
            
            messages_received = 0
            
            async def message_handler(topic_received, message):
                nonlocal messages_received
                messages_received += 1
                click.echo(f"[{topic_received}] {message}")
            
            await subscriber.subscribe(topic, message_handler)
            
            click.echo(f"Subscribed to {topic}. Press Ctrl+C to unsubscribe.")
            
            # Run for specified timeout or until interrupted
            try:
                start_time = asyncio.get_event_loop().time()
                while asyncio.get_event_loop().time() - start_time < timeout:
                    await asyncio.sleep(1)
            except KeyboardInterrupt:
                pass
            
            await subscriber.close()
            click.echo(f"Unsubscribed from {topic}. Received {messages_received} messages.")
            return True
            
        except Exception as e:
            click.echo(f"Error subscribing to topic: {e}", err=True)
            return False
    
    result = asyncio.run(subscribe_to_topic())
    sys.exit(0 if result else 1)


def main():
    """Main entry point for the CLI."""
    cli()


if __name__ == "__main__":
    main()