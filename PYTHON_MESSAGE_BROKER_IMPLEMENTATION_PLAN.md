# Python Message Broker Implementation Plan

## Implementation Status (Updated: 2025-08-24)

Legend: `[x] Completed` · `[~] Partial` · `[ ] Not Started`

### High-Level Progress Snapshot
| Phase | Focus | Status Summary |
|-------|-------|----------------|
| 1 | Core Infrastructure | Message model, protocol (TCP, binary+text), connection manager basic DONE; WebSocket, auth, tooling missing (PARTIAL) |
| 2 | Pub/Sub System | Basic exact-topic publish & subscribe only (PARTIAL) – no wildcards, filtering, batching, persistence |
| 3 | Request/Reply | Not implemented beyond enum/placeholders |
| 4 | Storage Layer | Not started |
| 5 | Streams | Not started |
| 6 | Consumer Groups | Not started |
| 7 | Message Filtering | Not started |
| 8 | Monitoring & Management | Minimal in-code stats + basic health loop only (PARTIAL) |
| 9 | Client Libraries | Base, Publisher, Subscriber skeletons exist but have multiple API / protocol mismatches (PARTIAL/BROKEN) |
| 10 | Docs & Testing | Plan + README only; no tests (NOT STARTED) |

Overall maturity: Early prototype of core messaging primitives with substantial API inconsistencies and unimplemented roadmap items.

### Completed / Partial Highlights
Completed:
- Core `Message` + headers model with serialization (msgpack / JSON) and compression (zlib, lz4)
- Binary & text protocol framing, basic frame types (MESSAGE/ACK/NACK/SUBSCRIBE/...)
- Connection manager, per-connection lifecycle, heartbeat loop (conceptually) and statistics snapshot
- Basic publish fan-out to exact-match topic subscribers

Partial / Incomplete:
- QoS: Enumeration + broker sends ACK for AT_LEAST_ONCE but no redelivery, persistence, or duplicate detection
- Health/Monitoring: Only in-memory counters & debug logs; no metrics export
- Request/Reply: Message types exist; broker handlers are TODO
- Subscription model: Only exact topic strings, no wildcard/pattern engine, no filtering, no durable/queue groups
- Client library: Publisher & Subscriber contain design inconsistencies with protocol & server implementation (see issues)

Not Started (from plan perspective): Storage (memory/disk), Streams, Retention policies, Consumer groups, Filtering language, Management API, AuthN/Z, WebSocket server implementation, Tests, CI/CD, Documentation beyond plan.

---

## Project Overview

This document outlines the implementation plan for a standalone, general-purpose Python message/event broker with pub/sub, request/reply patterns, and NATS JetStream-like features. The broker is designed to be a complete messaging solution that can operate independently of any external services while providing enterprise-grade messaging capabilities.

### Vision

Create a high-performance, feature-rich message broker in Python that combines the simplicity of traditional pub/sub systems with the advanced capabilities of modern streaming platforms like NATS JetStream, all while maintaining the flexibility to scale from single-node to distributed deployment.

### Key Features

- **Pub/Sub Messaging**: Full publish/subscribe support with wildcard topic matching
- **Request/Reply Pattern**: Correlation-based request/response messaging
- **Message Persistence**: Durable message storage with configurable retention policies
- **Streams**: JetStream-like streams with message sequencing and ordering
- **Consumer Groups**: Load balancing and message acknowledgment
- **Message Filtering**: Selective message consumption based on content
- **Quality of Service**: At-most-once and at-least-once delivery guarantees
- **Monitoring & Management**: Comprehensive metrics and management APIs
- **Client Libraries**: Easy-to-use Python client SDK

## Architecture Overview

### High-Level Architecture

```mermaid
graph TB
    subgraph "Client Layer"
        C1[Publisher Client]
        C2[Subscriber Client] 
        C3[Request/Reply Client]
    end
    
    subgraph "Protocol Layer"
        PL[Protocol Handler<br/>TCP/WebSocket]
        AM[Authentication &<br/>Authorization]
    end
    
    subgraph "Core Broker"
        MH[Message Handler<br/>Router]
        PS[Pub/Sub Engine]
        RR[Request/Reply Engine]
        MS[Message Store<br/>Persistence]
    end
    
    subgraph "JetStream-like Features"
        ST[Streams Manager]
        CG[Consumer Groups]
        MF[Message Filtering]
        RP[Retention Policies]
    end
    
    subgraph "Storage Layer"
        MM[Memory Store]
        DS[Disk Store<br/>SQLite/LevelDB]
    end
    
    subgraph "Management"
        MT[Metrics & Monitoring]
        MA[Management API]
        CL[Configuration Layer]
    end
    
    C1 --> PL
    C2 --> PL
    C3 --> PL
    PL --> AM
    AM --> MH
    MH --> PS
    MH --> RR
    PS --> ST
    RR --> ST
    ST --> MS
    MS --> MM
    MS --> DS
    ST --> CG
    ST --> MF
    ST --> RP
    MH --> MT
    MH --> MA
    MA --> CL
```

### Core Components

#### 1. Message Store & Persistence Layer

```mermaid
graph LR
    subgraph "Message Store Architecture"
        MS[Message Store Interface]
        IM[In-Memory Store]
        DS[Disk Store]
        CS[Cache Strategy]
    end
    
    MS --> IM
    MS --> DS
    MS --> CS
    
    subgraph "Storage Features"
        P[Persistence]
        R[Retention Policies]
        I[Indexing]
        C[Compression]
    end
    
    IM --> P
    DS --> P
    MS --> R
    MS --> I
    DS --> C
```

#### 2. Pub/Sub System with Wildcard Support

```mermaid
graph TB
    subgraph "Pub/Sub Engine"
        PM[Pattern Matcher<br/>Wildcard Support]
        TM[Topic Manager]
        SM[Subscription Manager]
        DM[Delivery Manager]
    end
    
    subgraph "Wildcard Patterns"
        W1[Exact Match<br/>topic]
        W2[Single Level<br/>topic.*]
        W3[Multi Level<br/>topic.>]
    end
    
    PM --> W1
    PM --> W2
    PM --> W3
    PM --> TM
    TM --> SM
    SM --> DM
```

#### 3. Request/Reply Pattern

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker
    participant S as Service
    participant MS as Message Store
    
    C->>B: Request Message<br/>(with correlation_id, reply_to)
    B->>MS: Store Request
    B->>S: Forward Request
    S->>B: Process Request
    S->>MS: Store Response<br/>(with correlation_id)
    B->>C: Deliver Response<br/>(matching correlation_id)
```

#### 4. Streams & Consumer Groups

```mermaid
graph TB
    subgraph "Stream Architecture"
        ST[Stream]
        MSG[Messages]
        CONS[Consumers]
        CG[Consumer Groups]
        OS[Offsets]
    end
    
    ST --> MSG
    MSG --> CONS
    CONS --> CG
    CG --> OS
    
    subgraph "Consumer Group Features"
        LB[Load Balancing]
        ACK[Acknowledgments]
        RE[Replay]
        DLQ[Dead Letter Queue]
    end
    
    CG --> LB
    CONS --> ACK
    ST --> RE
    CG --> DLQ
```

## Project Structure

```
python-message-broker/
├── broker/                    # Core broker implementation
│   ├── __init__.py
│   ├── core/                 # Core broker components
│   │   ├── __init__.py
│   │   ├── broker.py         # Main broker class
│   │   ├── message.py        # Message model and serialization
│   │   ├── protocol.py       # Protocol handling
│   │   └── connection.py     # Connection management
│   ├── pubsub/              # Pub/Sub system
│   │   ├── __init__.py
│   │   ├── topics.py        # Topic management
│   │   ├── subscriptions.py # Subscription management
│   │   └── wildcard.py      # Pattern matching
│   ├── request_reply/       # Request/Reply pattern
│   │   ├── __init__.py
│   │   ├── correlation.py   # Correlation ID management
│   │   └── requests.py      # Request handling
│   ├── storage/             # Storage layer
│   │   ├── __init__.py
│   │   ├── base.py          # Storage abstraction
│   │   ├── memory.py        # In-memory storage
│   │   └── disk.py          # Disk-based storage
│   ├── streams/             # Streams functionality
│   │   ├── __init__.py
│   │   ├── stream.py        # Stream model
│   │   ├── retention.py     # Retention policies
│   │   └── sequencing.py    # Message sequencing
│   ├── consumers/           # Consumer groups
│   │   ├── __init__.py
│   │   ├── groups.py        # Consumer groups
│   │   ├── acknowledgments.py # Acknowledgments
│   │   └── rebalancing.py   # Rebalancing logic
│   ├── filtering/           # Message filtering
│   │   ├── __init__.py
│   │   ├── parser.py        # Filter parser
│   │   ├── evaluator.py     # Filter evaluator
│   │   └── optimizer.py     # Performance optimization
│   ├── monitoring/          # Monitoring and metrics
│   │   ├── __init__.py
│   │   ├── metrics.py       # Metrics collection
│   │   ├── health.py        # Health checks
│   │   └── api.py           # Management API
│   └── auth/                # Authentication & Authorization
│       ├── __init__.py
│       ├── auth.py          # Authentication
│       └── authorization.py # Authorization
├── client/                  # Client libraries
│   ├── __init__.py
│   ├── base.py             # Base client
│   ├── publisher.py        # Publisher client
│   ├── subscriber.py       # Subscriber client
│   ├── request_reply.py    # Request/Reply client
│   └── stream_consumer.py  # Stream consumer client
├── examples/               # Example applications
│   ├── basic_pubsub.py
│   ├── request_reply.py
│   ├── streams_example.py
│   └── consumer_groups.py
├── tests/                  # Test suite
│   ├── unit/
│   ├── integration/
│   └── performance/
├── docs/                   # Documentation
│   ├── architecture.md
│   ├── api_reference.md
│   ├── deployment.md
│   └── examples/
├── requirements.txt
├── setup.py
└── README.md
```

## Technology Stack

### Core Technologies
- **Language**: Python 3.9+
- **Async Framework**: asyncio
- **Serialization**: MessagePack (binary), JSON (text)
- **Storage**: SQLite, LevelDB, in-memory
- **Networking**: asyncio streams
- **Compression**: zlib, lz4

### Supporting Libraries
- **Testing**: pytest, pytest-asyncio, pytest-cov
- **Monitoring**: prometheus_client (optional)
- **Configuration**: msgspec
- **Logging**: structlog
- **CLI**: click

## Performance Targets

- **Throughput**: 50,000+ messages/second (1KB messages)
- **Latency**: < 5ms for in-memory, < 50ms for persisted
- **Connections**: 10,000+ concurrent connections
- **Message Size**: Support up to 10MB messages
- **Storage**: Efficient handling of millions of messages

## Implementation Plan

### Phase 1: Core Infrastructure (Weeks 1-2)

#### 1.1 Project Setup & Environment
- [x] Create project structure and setup development environment
- [x] Configure build system (setup.py, requirements.txt)
- [~] Set up development tools (linting, formatting, testing) (No tooling configs or test infra yet)
- [ ] Create CI/CD pipeline configuration

#### 1.2 Core Message Model
- [x] Implement core message model and serialization
- [x] Design message headers and metadata structure
- [x] Create message serialization/deserialization
- [x] Add message compression support (zlib, lz4)

#### 1.3 Protocol Handler
- [x] Build protocol handler for TCP communication
- [x] Design binary and text protocol formats
- [x] Implement message framing and parsing
- [ ] Add WebSocket support for web clients

#### 1.4 Connection Management
- [x] Create connection manager and client session handling
- [~] Implement connection pooling and lifecycle management (Basic lifecycle only; no pooling concept)
- [ ] Add connection authentication and authorization
- [~] Create connection monitoring and health checks (Basic stats + periodic health log only)

### Phase 2: Pub/Sub System (Weeks 3-4)

#### 2.1 Topic Management
- [ ] Design topic hierarchy and pattern matching engine
- [ ] Implement topic creation and deletion (implicit only via subscription dict)
- [ ] Add topic metadata management
- [~] Create topic statistics and monitoring (Basic counts only)

#### 2.2 Subscription Management
- [ ] Implement subscription management with wildcards (*, >)
- [~] Create subscription lifecycle management (add/remove only)
- [ ] Add subscription filtering and routing
- [~] Implement subscription statistics and monitoring (counts only, no per-sub details server-side)

#### 2.3 Message Routing
- [~] Create message routing and delivery system (simple fan-out by exact topic)
- [ ] Implement message delivery guarantees (no persistence/redelivery)
- [ ] Add message batching and optimization
- [~] Create message delivery acknowledgment (ACK frame for AT_LEAST_ONCE only; no redelivery logic)

#### 2.4 Quality of Service
- [~] Add quality of service (QoS) levels (Enums present; EXACTLY_ONCE not implemented; AT_LEAST_ONCE incomplete)
- [ ] Implement message persistence for QoS
- [ ] Add message redelivery mechanisms
- [ ] Create message ordering guarantees

### Phase 3: Request/Reply Pattern (Weeks 5-6)

#### 3.1 Request/Reply Protocol
- [~] Design request/reply message protocol (MessageType + headers fields exist)
- [ ] Implement correlation ID management (client side placeholder only, not broker routing)
- [ ] Create request timeout handling
- [ ] Add request queue management

#### 3.2 Response Handling
- [ ] Create response routing and timeout handling
- [ ] Implement response correlation and matching (client implementation currently non-functional)
- [ ] Add response error handling
- [ ] Create request/reply statistics and monitoring

#### 3.3 Load Balancing
- [ ] Add request queue management and load balancing
- [ ] Implement request distribution strategies
- [ ] Create request prioritization
- [ ] Add request rate limiting

### Phase 4: Storage Layer (Weeks 7-8)

#### 4.1 Storage Abstraction
- [ ] Design storage abstraction layer (memory + disk)
- [ ] Implement storage interface and adapters
- [ ] Create storage configuration management
- [ ] Add storage monitoring and metrics

#### 4.2 In-Memory Storage
- [ ] Implement in-memory storage backend
- [ ] Add memory management and garbage collection
- [ ] Create memory optimization strategies
- [ ] Add memory usage monitoring

#### 4.3 Disk Storage
- [ ] Implement disk-based storage (SQLite/LevelDB)
- [ ] Add disk space management
- [ ] Create storage compression and optimization
- [ ] Add storage backup and recovery

#### 4.4 Indexing System
- [ ] Create indexing system for fast message retrieval
- [ ] Implement message search and filtering
- [ ] Add index optimization strategies
- [ ] Create index maintenance and cleanup

### Phase 5: Streams Functionality (Weeks 9-10)

#### 5.1 Stream Model
- [ ] Design stream model and configuration
- [ ] Implement stream creation and management
- [ ] Add stream metadata and statistics
- [ ] Create stream lifecycle management

#### 5.2 Retention Policies
- [ ] Implement message retention policies (limits, time, interest)
- [ ] Create retention policy configuration
- [ ] Add retention policy enforcement
- [ ] Create retention monitoring and alerts

#### 5.3 Message Sequencing
- [ ] Add message sequencing and ordering guarantees
- [ ] Implement sequence number management
- [ ] Create message ordering validation
- [ ] Add sequence gap detection and handling

#### 5.4 Stream Management
- [ ] Create stream lifecycle management (create, delete, purge)
- [ ] Implement stream backup and recovery
- [ ] Add stream migration and upgrade
- [ ] Create stream monitoring and metrics

### Phase 6: Consumer Groups (Weeks 11-12)

#### 6.1 Consumer Group Architecture
- [ ] Design consumer group architecture
- [ ] Implement consumer group creation and management
- [ ] Add consumer group metadata and statistics
- [ ] Create consumer group lifecycle management

#### 6.2 Consumer Coordination
- [ ] Implement consumer group coordination
- [ ] Create consumer group leader election
- [ ] Add consumer group membership management
- [ ] Implement consumer group rebalancing

#### 6.3 Acknowledgments
- [ ] Create message acknowledgment and redelivery system
- [ ] Implement acknowledgment strategies
- [ ] Add acknowledgment timeout handling
- [ ] Create acknowledgment statistics and monitoring

#### 6.4 Failover Handling
- [ ] Add consumer rebalancing and failover handling
- [ ] Implement consumer failure detection
- [ ] Create consumer recovery mechanisms
- [ ] Add consumer group monitoring and alerts

### Phase 7: Message Filtering (Weeks 13-14)

#### 7.1 Filter Language
- [ ] Design message filtering language (SQL-like or custom)
- [ ] Implement filter expression syntax
- [ ] Create filter expression validation
- [ ] Add filter expression documentation

#### 7.2 Filter Parser
- [ ] Implement filter expression parser and evaluator
- [ ] Create filter expression optimization
- [ ] Add filter expression caching
- [ ] Implement filter expression error handling

#### 7.3 Filter Management
- [ ] Create filtered subscription management
- [ ] Implement filter subscription lifecycle
- [ ] Add filter subscription monitoring
- [ ] Create filter subscription statistics

#### 7.4 Performance Optimization
- [ ] Add performance optimization for filtering
- [ ] Implement filter indexing strategies
- [ ] Create filter caching mechanisms
- [ ] Add filter performance monitoring

### Phase 8: Monitoring & Management (Weeks 15-16)

#### 8.1 Metrics Collection
- [~] Design metrics collection system (conceptual counters exist, no design doc)
- [ ] Implement metrics aggregation and storage
- [ ] Add metrics export and visualization
- [ ] Create metrics alerting and notifications

#### 8.2 Health Monitoring
- [~] Implement health checks and status monitoring (internal loop only)
- [ ] Create health check endpoints
- [ ] Add health check automation
- [ ] Implement health check notifications

#### 8.3 Management API
- [ ] Create management API for configuration and control
- [ ] Implement RESTful API endpoints
- [ ] Add API authentication and authorization
- [ ] Create API documentation and examples

#### 8.4 Logging & Debugging
- [x] Add logging and debugging capabilities (basic + structlog configured)
- [x] Implement structured logging (structlog JSON/console)
- [ ] Create log aggregation and analysis
- [ ] Add debugging tools and utilities

### Phase 9: Client Libraries (Weeks 17-18)

#### 9.1 Client API Design
- [~] Design client API and connection management (Base + Publisher + Subscriber exist; inconsistencies present)
- [ ] Implement client connection pooling
- [x] Add client reconnection logic (BaseClient reconnection loop)
- [x] Create client error handling (basic exceptions & handlers)

#### 9.2 Publisher Client
- [~] Implement publisher client with various QoS options (basic publish implemented; request/reply broken)
- [ ] Add publisher batching and optimization
- [x] Create publisher statistics and monitoring (basic counters/timings)
- [x] Implement publisher error handling (try/except wrapping publish)

#### 9.3 Subscriber Client
- [~] Create subscriber client with wildcard support (client code placeholders; broker lacks wildcard routing)
- [~] Implement subscriber message processing (handler execution & ack/nack logic present; relies on unsupported headers)
- [ ] Add subscriber acknowledgment handling (protocol mismatch; subscription_id not supported server-side)
- [x] Create subscriber statistics and monitoring (counters in client)

#### 9.4 Advanced Clients
- [ ] Build request/reply client with timeout handling (Publisher attempt incomplete)
- [ ] Add stream consumer client with acknowledgment support
- [ ] Create client connection management (beyond reconnection) 
- [ ] Implement client failover and recovery

### Phase 10: Documentation & Testing (Weeks 19-20)

#### 10.1 Documentation
- [ ] Create architecture documentation and API reference
- [ ] Write getting started guide and tutorials
- [ ] Develop comprehensive example applications
- [ ] Create performance tuning and deployment guide

#### 10.2 Testing Suite
- [ ] Implement unit tests for all components
- [ ] Create integration tests for end-to-end scenarios
- [ ] Develop performance benchmarks and load testing
- [ ] Add stress testing and failure scenario testing

#### 10.3 Quality Assurance
- [ ] Implement code coverage and quality metrics
- [ ] Create continuous integration pipeline
- [ ] Add security testing and validation
- [ ] Implement deployment automation

---

## Current Issues & Technical Debt (Initial Audit)

Critical / Functional Bugs:
1. (FIXED) Publisher client invalid references (`generate_message_id`, `MessageType.DATA`) replaced with `Message.create` and `MessageType.PUBLISH`.
2. (FIXED) Added `add_header` facility via `custom_headers` dict and helper method.
3. (FIXED) Subscriber now uses topic as key; removed dependency on non-existent `subscription_id` header.
4. (FIXED) Removed unsupported kwargs to subscribe/unsubscribe frame creators.
5. (FIXED) Subscriber ACK/NACK calls updated to match protocol signatures (temporarily no consumer ack path).
6. (FIXED) Server now sends `CONNECT_OK` frame; client waits explicitly for it.
7. (FIXED) Heartbeat/ping interval and timeout adjusted (15s ping, 45s idle timeout) and staleness logic reordered.
8. Request/Reply: Publisher installs handler under `FrameType.MESSAGE`, but BaseClient dispatch path for MESSAGE frames bypasses custom handlers (`_handle_message` called directly) – responses never reach the waiting future.
9. QoS AT_LEAST_ONCE incomplete – ACK sent but no persistence or redelivery; EXACTLY_ONCE raises NotImplemented but still declared.
10. WebSocket server stub returns immediately (not implemented) but configuration enables it by default; could mislead users.

Design Gaps / Missing Features:
1. No topic wildcard or pattern matching engine (planned * and > semantics absent).
2. No storage / persistence layer – all volatile; retention policies unused.
3. No authentication / authorization despite config flags.
4. Lack of batching, backpressure, flow control.
5. No message size enforcement before full read/deserialize (size computed post-deserialization via serialize() – inefficient).
6. No metrics export (Prometheus) – only in-memory counters.
7. No test suite, lint config, or CI pipeline.
8. No structured error codes taxonomy beyond generic error frames.
9. No graceful shutdown coordination with in-flight message queue drain.
10. No configuration validation (paths, size strings like "1GB" are not parsed to numeric limits).

Security & Robustness Concerns:
- No auth leads to open relay risk.
- Missing input validation for topics (could allow extremely long strings / memory pressure).
- Heartbeat misconfiguration risks mass disconnects.
- Compression not negotiated; client could send compressed payload flagged as unsupported type without size pre-check.

Recommended Immediate Fix Priorities (Suggested Order) – Updated:
1. (DONE) Repair client/server protocol contract (CONNECT_OK, frame params, publisher/subscriber alignment).
2. (DONE partially) Disable request/reply API until broker side implemented.
3. (DONE) Adjust heartbeat timings.
4. Introduce wildcard topic matching abstraction early to avoid refactors.
5. Add basic in-memory persistence queue / retention scaffolding to enable QoS semantics.
6. Add test harness for message model, protocol framing, client connect/publish/subscribe round trip.
7. Provide initial metrics endpoint (e.g., optional Prometheus) and CLI health command.

Planned Future Enhancements can proceed after stabilizing the MVP publish/subscribe & request/reply correctness.

---

## Future Distributed Considerations

While this implementation focuses on single-node deployment, the architecture is designed with future distributed capabilities in mind:

### Distributed Architecture Prerequisites
1. **Modular Design**: Each component is independently scalable
2. **Async/Await**: Full async support for high concurrency
3. **Storage Abstraction**: Pluggable storage backends
4. **Configuration Management**: Centralized configuration system
5. **Monitoring Framework**: Built-in metrics and health checks

### Path to Distributed Deployment
1. **Add Cluster Membership**: Implement node discovery and membership
2. **Implement Data Partitioning**: Add consistent hashing and partitioning
3. **Add Replication**: Implement data replication and consensus
4. **Create Distributed Client**: Update client libraries for cluster routing
5. **Add Fault Tolerance**: Implement failover and recovery mechanisms

## Success Metrics

### Functional Metrics
- [ ] All core messaging patterns implemented (pub/sub, request/reply)
- [ ] JetStream-like features fully functional (streams, consumers, filtering)
- [ ] Comprehensive client libraries with examples
- [ ] Complete documentation and testing coverage

### Performance Metrics
- [ ] Achieve target throughput (50K+ messages/sec)
- [ ] Meet latency requirements (< 5ms in-memory, < 50ms persisted)
- [ ] Support target connection count (10K+ concurrent)
- [ ] Handle target message volume (millions of messages)

### Quality Metrics
- [ ] 90%+ code coverage
- [ ] Comprehensive integration tests
- [ ] Performance benchmarks established
- [ ] Security and stability validated

## Conclusion

This implementation plan provides a comprehensive roadmap for building a high-performance, feature-rich Python message broker with NATS JetStream-like capabilities. The phased approach ensures steady progress while maintaining quality and allowing for iterative improvement.

The architecture is designed to be both powerful and flexible, providing enterprise-grade messaging capabilities while remaining accessible and easy to use. The single-node implementation serves as a solid foundation that can be extended to distributed deployment as needed.

By following this plan, we'll create a production-ready message broker that combines the best features of traditional messaging systems with modern streaming platforms, all implemented in Python with no external dependencies.