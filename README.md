# Event Flow

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Java](https://img.shields.io/badge/Java-21-blue)](https://openjdk.java.net/)

**Event Flow** is a lightweight Java framework for building event-driven applications. It provides the structural backbone for publishing, routing, and processing events — so you can focus on business logic instead of wiring infrastructure.

## 📖 Table of Contents

- [Features](#-features)
- [Architecture](#-architecture)
- [Modules](#-modules)
- [Installation](#-installation)
- [Quick Start](#-quick-start)
- [Core Components](#-core-components)
- [Lifecycle Tracking](#-lifecycle-tracking)
- [Usage Examples](#-usage-examples)
- [Configuration](#-configuration)
- [Interaction Diagrams](#-interaction-diagrams)

## Migration from 1.3.x to 2.0.0

Version 2.0.0 includes breaking changes (package reorganization, ACK protocol expansion, Spring config rename). See [CHANGELOG.md](CHANGELOG.md#200---unreleased) for the full list.

**Minimum required changes:**

1. Update dependency version to `2.0.0`.
2. Replace moved imports:
   - `io.github.vovten.eventflow.retry.*` → `io.github.vovten.eventflow.retry.policy.*` / `retry.local.*`
   - `io.github.vovten.eventflow.lifecycle.*Ack* / AckHandler / AckHandlerOptions` → `io.github.vovten.eventflow.lifecycle.ack.*`
   - Durable retry/store/repository classes → `io.github.vovten.eventflow.lifecycle.retry.*`
3. Rename Spring config: `event-flow.dispatcher.lifecycle.retry.*` → `event-flow.dispatcher.processing-retry.*`.
4. If you consume lifecycle acks, handle `AcceptedAck` and `NoHandlerAck` and new ack fields (`retryKind`, `attempt`, etc.).
5. If you implement `EventStore`/`EventDispatcher`/`EventHandler`/`EventHandlerRegistry`, review new default methods and contracts.

## ✨ Features

- **Flexible Routing** — Event channels with configurable transports
- **Multiple Transports** — LocalQueue (in-JVM) and Apache Kafka out of the box, with extension points for custom transports
- **Annotation-Based** — Event handling via `@EventListener`
- **Interface-Based** — Event handling via `EventSubscriber` interface
- **POJO/Record Events** — Support for plain Java objects without `Event` interface
- **Idempotency** — Event deduplication based on UID
- **Transactional Publishing** — Send events after transaction commit
- **Structured Logging** — Decorators for publisher and dispatcher with machine-parseable JSON output
- **Two-Domain Durable Retry** — delivery and processing retries with lease-based claims, exponential backoff, jitter and hard caps; deterministic failures do not spend the retry budget
- **Lifecycle Tracking** — end-to-end event lifecycle with persistent storage, status tracking, acknowledgment-based monitoring and recovery of lost acks
- **Bounded Kafka Resources** — configurable in-flight/buffer limits and a bounded offset-commit timeout
- **Extensible Serialization** — JSON and MessagePack with support for custom formats

## 🏗 Architecture

### High-Level Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         Event Flow Architecture                         │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│  ┌──────────────┐         ┌─────────────────────────────────────────┐   │
│  │   Service    │────────▶│           Event Channels                │   │
│  │  (Publisher) │         │  ┌─────────────┐  ┌─────────────────┐   │   │
│  └──────────────┘         │  │  Internal   │  │    External     │   │   │
│                           │  │  (in-JVM)   │  │    (Kafka)      │   │   │
│                           │  └──────┬──────┘  └────────┬────────┘   │   │
│                           │         │                  │            │   │
│                           └─────────┼───────────────── ┼────────────┘   │
│                                     │                  │                │
│                           ┌─────────▼───────────────── ▼────────────┐   │
│                           │     Outgoing Event Transports           │   │
│                           │  ┌─────────────┐  ┌─────────────────┐   │   │
│                           │  │ LocalQueue  │  │      Kafka      │   │   │
│                           │  │   Queue     │  │    Producer     │   │   │
│                           │  └─────────────┘  └─────────────────┘   │   │
│                           └─────────────────────────────────────────┘   │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    │  External Communication
                                    │  (Network / Message Broker)
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                    External Event Flow (Kafka)                          │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                         │
│                           ┌─────────────────────────────────────────┐   │
│                           │      Incoming Event Transports          │   │
│                           │  ┌─────────────┐  ┌─────────────────┐   │   │
│                           │  │ LocalQueue  │  │      Kafka      │   │   │
│                           │  │   Queue     │  │    Consumer     │   │   │
│                           │  └─────────────┘  └─────────────────┘   │   │
│                           └─────────┬─────────────────┬─────────────┘   │
│                                     │                 │                 │
│                           ┌─────────▼─────────────────▼────────────┐    │
│                           │           Event Dispatcher             │    │
│                           │                                        │    │
│                           └─────────┬─────────────────┬────────────┘    │
│                                     │                 │                 │
│                           ┌─────────▼─────────────────▼────────────┐    │
│                           │           Handler Registry             │    │
│                           │  ┌─────────────┐  ┌─────────────────┐  │    │
│                           │  │ Annotation  │  │   Interface     │  │    │
│                           │  │   Based     │  │     Based       │  │    │
│                           │  └─────────────┘  └─────────────────┘  │    │
│                           └─────────┬─────────────────┬────────────┘    │
│                                     │                 │                 │
│                           ┌─────────▼─────────────────▼────────────┐    │
│                           │        Event Handlers                  │    │
│                           │   (@EventListener / EventSubscriber)   │    │
│                           └────────────────────────────────────────┘    │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

### Microservices Communication

```
┌────────────────────────────────────────────────────────────────────────────┐
│                     Microservice A (Event Producer)                        │
│                                                                            │
│   ┌──────────┐   ┌───────────┐   ┌──────────┐   ┌──────────────────────┐   │
│   │ Service  │──▶│ Publisher │──▶│ Channel  │──▶│ KafkaOutTransport    │   │
│   └──────────┘   └───────────┘   └──────────┘   └──────────┬───────────┘   │
└────────────────────────────────────────────────────────────┼───────────────┘
                                                             │ produce()
                                                             ▼
               ═══════════════════════════════════════════════════
                    Apache Kafka — Topic: "events" 
               ═══════════════════════════════════════════════════
                ┃                                              ┃
     consume()  ┃                                   consume()  ┃
       │        ┃                                     │        ┃
       ▼        ┃                                     ▼        ┃
┌─────────────────────────────────────┐ ┌─────────────────────────────────────┐
│        Microservice B (Consumer)    │ │        Microservice C (Consumer)    │
│                                     │ │                                     │
│  ┌──────────────────┐               │ │    ┌──────────────────┐             │
│  │ KafkaInTransport │               │ │    │ KafkaInTransport │             │
│  └──────────────────┘               │ │    └──────────────────┘             │
│           │                         │ │             │                       │
│  ┌────────▼─────────┐               │ │    ┌────────▼─────────┐             │
│  │ EventDispatcher  │               │ │    │ EventDispatcher  │             │
│  └────────┬─────────┘               │ │    └────────┬─────────┘             │
│           │ dispatch()              │ │             │ dispatch()            │
│           │                         │ │             │                       │
│  ┌────────▼─────────┐               │ │    ┌────────▼────────┐              │
│  │ HandlerRegistry  │               │ │    │ HandlerRegistry │              │
│  └────────┬─────────┘               │ │    └────────┬────────┘              │
│           │ getHandlers()           │ │             │ getHandlers()         │
│           ▼                         │ │             ▼                       │
│  ┌──────────────────┐               │ │    ┌──────────────────┐             │
│  │    Handler 1     │               │ │    │    Handler 2     │             │
│  │    Handler 2     │               │ │    │    Handler 3     │             │
│  └──────────────────┘               │ │    └──────────────────┘             │
└─────────────────────────────────────┘ └─────────────────────────────────────┘
```

### Single Application Flow (Internal Events)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           Single Application                                │
│                                                                             │
│   ┌──────────┐   ┌───────────┐   ┌──────────┐   ┌──────────────────────┐    │
│   │ Service  │──▶│ Publisher │──▶│ Channel  │──▶│LocalQueueOutTransport│    │
│   └──────────┘   └───────────┘   └──────────┘   └──────────┬───────────┘    │
│                                                            │ offer(event)   │
│                                                            ▼                │
│              ┌───────────────────────────────────────────────────────┐      │
│              │              BlockingDeque<Event>                     │      │
│              │                    (shared queue)                     │      │
│              └─┬─────────────────────────────────────────────────────┘      │
│                │ take(event)                                                │
│                ▼                                                            │
│   ┌──────────────────┐   ┌──────────────────┐   ┌──────────────────────┐    │
│   │ LocalQueueInTrans│──▶│ EventDispatcher  │──▶│ EventHandlerRegistry │    │
│   └──────────────────┘   └────────┬─────────┘   └──────────┬───────────┘    │
│                                   │ dispatch()             │ getHandlers()  │
│                                   │                        ▼                │
│                                   │              ┌──────────────────────┐   │
│                                   └─────────────▶│     Handlers         │   │
│                                    async execute │  (virtual threads)   │   │
│                                                  └──────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────────┘
```

## 📦 Modules

| Module | Description | Documentation |
|--------|-------------|---------------|
| **event-flow-core** | Core module — framework-agnostic, pure Java 21+ | [README](event-flow-core/README.md) |
| **event-flow-spring** | Spring Boot auto-configuration with YAML | [README](event-flow-spring/README.md) |

## 📦 Installation

### Maven

Add the dependency to your `pom.xml`:

```xml
<dependency>
    <groupId>io.github.vovten</groupId>
    <artifactId>event-flow-core</artifactId>
    <version>2.0.0</version>
</dependency>
```

For Spring Boot integration:

```xml
<dependency>
    <groupId>io.github.vovten</groupId>
    <artifactId>event-flow-spring</artifactId>
    <version>2.0.0</version>
</dependency>
```

### Gradle

```groovy
implementation 'io.github.vovten:event-flow-core:2.0.0'
// For Spring Boot:
implementation 'io.github.vovten:event-flow-spring:2.0.0'
```

### Requirements

- Java 21+
- Apache Kafka 3.6.0+ (optional, for external events)

## 🚀 Quick Start

### 1. Create an Event

Events can be defined in two ways:

**a) Use the `@Event` annotation (recommended)** — cleaner POJO/record, channels from annotation:

```java
@Event(channels = InternalEventChannel.class)
public record OrderShipped(String orderId, String customerId) {}
```

**b) Implement the `Event` interface** — full control over type and channels:

```java
public record OrderCreatedEvent(String orderId, String customerId) implements Event {

    @Override
    public Class<?> type() {
        return OrderCreatedEvent.class;
    }
}
```

> Both approaches work with `publish()`, `prepare()`, and handler registration.
> **Recommended:** `@Event` annotation for cleaner code; use `implements Event` only when you need full control.

### 2. Set Up Infrastructure

```java
// Create local queue transport for in-JVM event delivery
var transports = new LocalQueueTransportsBuilder()
    .queueSize(1000)
    .build();

// Create a channel for internal (in-application) events
// For external events (Kafka), use ExternalEventChannel with Kafka transports
EventChannel internalChannel = new InternalEventChannel(
    List.of(transports.publisher())
);

// Create publisher (add externalChannel here for external events)
EventPublisher eventPublisher = EventPublisherBuilder.create(internalChannel)
    .retryable(3, Duration.ofMillis(100), 2.0)
    .buildAndLog();

// Create handler registry
EventHandlerRegistry handlerRegistry = EventHandlerRegistryBuilder.create()
    .withAnnotationListeners()
    .withInterfaceListeners()
    .buildAndLog();

// Create dispatcher
EventDispatcher eventDispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(handlerRegistry)
    .transports(List.of(transports.dispatcher()))
    .concurrencyLimit(100)
    .buildAndLog();

// Start the dispatcher
eventDispatcher.start(eventDispatcher::dispatch);
```

### 3. Create a Handler (Annotation-Based)

Handle the event directly:

```java
public class OrderEventHandler {

    @EventListener
    public void handleOrderCreated(OrderCreatedEvent event) {
        System.out.println("Order created: " + event.orderId());
    }
}

// Register the handler
handlerRegistry.register(new OrderEventHandler());
```

Or receive the full `Envelope` with metadata (eventId, processId, occurredAt, etc.):

```java
public class OrderEnvelopeHandler {

    @EventListener
    public void handleOrderShipped(Envelope<OrderShipped> envelope) {
        OrderShipped event = envelope.payload();
        System.out.println("Order " + event.orderId()
                + " processed with id " + envelope.eventId());
    }
}

// Register the envelope handler
handlerRegistry.register(new OrderEnvelopeHandler());
```

> When the handler parameter is `Envelope<T>`, the payload type is inferred from
> the generic signature — no annotation value is needed. Use
> `@EventListener(OrderShipped.class)` only when the parameter type is intentionally
> generic (for example `Envelope<Event>`); an explicit value always takes precedence.
> This is especially useful for POJO/record events annotated with `@Event` — they are
> automatically wrapped in an `Envelope` upon publishing.

### 4. Publish an Event

```java
public class OrderService {

    private final EventPublisher eventPublisher;

    public OrderService(EventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    public void createOrder(String customerId) {
        // Business logic...
        eventPublisher.publish(new OrderCreatedEvent("order-123", customerId));
    }
}
```

## 🔧 Core Components

### Event

Base interface for all events. Defines event type and publication channels.

```java
public interface Event {
    Class<?> type();
    default List<Class<? extends EventChannel>> channels() {
        return List.of(InternalEventChannel.class);
    }
}
```

**TraceableEvent** — extends `Event` with tracing fields: `eventId` (UUID), `processId` (correlation), `occurredAt` (timestamp).

### Envelope

Wrapper for domain events that adds technical metadata. Automatically captures:
- `eventId` (UUID) — unique event identifier
- `processId` (UUID) — correlation ID (e.g., saga ID)
- `occurredAt` (Instant) — event timestamp
- `metadata` (Map) — custom key-value pairs
- `payload` — the actual domain object

The envelope implements `Event` interface, so it passes through existing transport infrastructure.

**Creating Envelopes:**

```java
// Auto-generated metadata
Envelope<OrderCreatedEvent> envelope = Envelope.of(new OrderCreatedEvent("123"));

// With custom processId (correlation)
UUID processId = UUID.fromString("...");
Envelope<OrderCreatedEvent> envelope = Envelope.builder(new OrderCreatedEvent("123"))
        .processId(processId)
        .build();

// With explicit channels
Envelope<OrderCreatedEvent> envelope = Envelope.of(
    new OrderCreatedEvent("123"),
    ExternalEventChannel.class
);
```

**Channels from `@Event` Annotation:**
POJO/record classes can use the `@Event` annotation to specify default channels:

```java
@Event(channels = ExternalEventChannel.class)
public record OrderCreatedEvent(String orderId) {}
```

### EventChannel

A channel defines event delivery routes through transports.

```java
public interface EventChannel {
    String name();
    List<OutTransport> transports();
    CompletableFuture<SendResults> send(Event event);
}

```

**Built-in Channels:**
- `InternalEventChannel` — for internal in-application delivery
- `ExternalEventChannel` — for external delivery to other applications/microservices

### EventPublisher

Publishes events to configured channels.

**Creating via Builder:**

```java
EventPublisher publisher = EventPublisherBuilder.create(internalChannel, externalChannel)
    .retryable(3, Duration.ofMillis(100), 2.0)
    .build();
```

**EventPublisherBuilder** — fluent builder for creating publishers with flexible configuration:

| Method | Description |
|--------|-------------|
| `create(...)` | Create builder with event channels (required) |
| `retryable()` | Enable retry with default settings (3 attempts, 100ms initial delay, 2.0 multiplier) |
| `retryable(max, delay, multiplier)` | Enable retry with custom settings |
| `withDecorator(fn)` | Add custom decorator to the publisher chain |
| `build()` | Build the publisher |
| `buildAndLog()` | Build the publisher and log the configuration |

Structured logging is configured on `SpringEventPublisherBuilder` (used by Spring Boot auto-configuration), which extends the builder above:

| Method | Description |
|--------|-------------|
| `loggable()` | Enable structured logging (JSON, 500 char payload limit) |
| `loggable(maxPayloadLength)` | Enable structured logging with custom payload truncation |
| `loggable(maxPayloadLength, excludedEvents)` | Enable structured logging with event type exclusion |
| `loggable(maxPayloadLength, excludedEvents, logLevels)` | Enable structured logging with per-event log levels |
| `defaultLogLevel(level)` | Set the default log level for events without a per-event entry (also enables logging) |

`defaultLogLevel(level)` has the same semantics as [`EventDispatcherBuilder.defaultLogLevel`](#eventdispatcher). See [Log Levels: Default and Per-Event](#log-levels-default-and-per-event).

### EventDispatcher

Delivers events from transports to handlers.

```java
public interface EventDispatcher {
    void dispatch(Event event);
    void register(Object listener);
    boolean isRegistered(Object listener);
    void start(Consumer<Event> handler);
    void stop();
}
```

**EventDispatcherBuilder** — fluent builder for creating dispatchers:

| Method | Description |
|--------|-------------|
| `executor(...)` | Configure ExecutorService (required) |
| `handlerRegistry(...)` | Handler registry (required) |
| `transports(...)` | List of incoming transports |
| `concurrencyLimit(n)` | Concurrency limiting via Semaphore |
| `idempotent()` | Enable idempotency (deduplication by UID) |
| `idempotent(maxSize, ttl)` | Enable idempotency with custom settings |
| `withDecorator(fn)` | Add custom decorator |
| `build()` | Build the dispatcher |
| `buildAndLog()` | Build the dispatcher and log the configuration |
| `loggable()` | Enable structured logging (JSON, 500 char payload limit) |
| `loggable(maxPayloadLength)` | Enable structured logging with custom payload truncation |
| `loggable(maxPayloadLength, excludedEvents)` | Enable structured logging with event type exclusion |
| `loggable(maxPayloadLength, excludedEvents, logLevels)` | Enable structured logging with per-event log levels |
| `defaultLogLevel(level)` | Set the default log level for events without a per-event entry (also enables logging) |

### EventHandlerRegistry

Registry for discovering and managing event handlers.

```java
public interface EventHandlerRegistry {
    List<EventHandler> getHandlers(Event event);
    void register(Object listener);
    void unregister(Object listener);
    boolean isRegistered(Object listener);
    void merge(EventHandlerRegistry registry);
    int handlerCount();
    String name();
}
```

**Built-in implementations:**
- `EventListenerRegistry` — discovery via `@EventListener` annotation
- `EventSubscriberRegistry` — discovery via `EventSubscriber` interface
- `CompositeEventHandlerRegistry` — combines multiple registries

**EventHandlerRegistryBuilder** — fluent builder for creating registries:

| Method | Description |
|--------|-------------|
| `withAnnotationListeners()` | Enable discovery via `@EventListener` annotation |
| `withInterfaceListeners()` | Enable discovery via `EventSubscriber` interface |
| `withCustomRegistry(registry)` | Add a custom registry |
| `withDecorator(fn)` | Add a decorator |
| `build()` | Build the registry |
| `buildAndLog()` | Build the registry and log the configuration |

### EventLifecycle

An enum that controls how an event's journey is tracked. Three levels:

| Level | Behaviour |
|-------|-----------|
| `NONE` | Fire-and-forget — event passes through without any persistence |
| `PERSISTED` | Event is stored in the `EventStore` (with `UNDEFINED` status) but not actively tracked |
| `MANAGED` | Full lifecycle tracking — event status transitions through `NEW → PUBLISHED → ACCEPTED → HANDLED`, with automatic retry on failure and terminal `DEAD` for unrecoverable events |

Set via `@Event(lifecycle = ...)` annotation or the `lifecycle()` default method on `Event`.

### EventStore

Persistence layer for lifecycle tracking. Stores serialised events and tracks their status as they flow through the system.

- **`JdbcEventStore`** — production-grade, backed by a relational database (PostgreSQL, H2, MySQL, etc.)
- **`InMemoryEventStore`** — in-JVM `ConcurrentHashMap`-backed store for testing and single-JVM scenarios

### EventLifecyclePublisher

Decorator for `EventPublisher` that persists events to the `EventStore` before they are sent and updates their status (`NEW → PUBLISHED/FAILED`) after publishing. See the [Lifecycle Tracking](#-lifecycle-tracking) section.

### EventLifecycleDispatcher

Decorator for `EventDispatcher` that publishes a delivery confirmation (`AcceptedAck`) before handler execution and a processing outcome (`SuccessAck`, `FailureAck`, or `NoHandlerAck`) after it — enabling end-to-end status tracking. See the [Lifecycle Tracking](#-lifecycle-tracking) section.

### AckHandler

An `EventSubscriber` that processes incoming lifecycle acknowledgment events (`AcceptedAck`, `NoHandlerAck`, `SuccessAck`, `FailureAck`) and applies conditional status transitions in the `EventStore`. Late or out-of-order acks cannot roll back a terminal status. Filters by service name to allow multiple publisher instances to share the same channel. See the [Lifecycle Tracking](#-lifecycle-tracking) section.

### Two-Domain Retry Components

The durable two-domain model adds the following components:

- **`DeliveryRetryScheduler`** — retries events that were not accepted by the consumer (`DELIVERY` rows).
- **`ProcessingRetryScheduler`** — retries handler processing after the consumer accepted the event (`PROCESSING` rows).
- **`RetryWatchdog`** — creates retry rows for stale `PUBLISHED` / `ACCEPTED` events whose acks were lost. Existing rows are never modified: a `PENDING` row keeps its scheduled backoff, and `IN_PROGRESS` / `DEAD` rows are left as is. The stale-event scan filters by service in the database, so foreign events cannot consume the batch.
- **`ManualRetryFlagBridge`** — scans the legacy `event_store.retry` flag and transfers it into a `PENDING` `event_retry` row, preserving `retry_count` and skipping `IN_PROGRESS` rows. Use it when operators still trigger retries with `UPDATE event_store SET retry = TRUE`.
- **`LifecycleRepository`** — transactional facade coordinating `event_store` and `event_retry` writes (`JdbcLifecycleRepository`, `InMemoryLifecycleRepository`).
- **`EventRetryStore`** — durable retry-row persistence (`JdbcEventRetryStore`, `InMemoryEventRetryStore`).

See [Two-domain durable retry](#two-domain-durable-retry-delivery-vs-processing).

### EventTransport

Transports for event delivery.

**Incoming Transports (`InTransport`):**
- `LocalQueueInTransport` — receive from local queue
- `KafkaInTransport` — receive from Kafka topics

**Outgoing Transports (`OutTransport`):**
- `LocalQueueOutTransport` — send to local queue
- `KafkaOutTransport` — send to Kafka topic (supports partition keys via `EventKeyResolver`)
- `BroadcastKafkaOutTransport` — send to all Kafka topic partitions

### LocalQueueTransportsBuilder

Utility for creating paired incoming/outgoing transports based on a local queue:

```java
var transports = new LocalQueueTransportsBuilder()
    .queueSize(1000)
    .build();

EventChannel channel = new InternalEventChannel(
    List.of(transports.publisher())
);

EventDispatcher dispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(handlerRegistry)
    .transports(List.of(transports.dispatcher()))
    .build();

dispatcher.start(dispatcher::dispatch);
```

### Serialization

**EventSerializer** — serialization interface with magic byte prefix:
- `0x01` — JSON
- `0x02` — MessagePack

**EventSerializerFactory** — factory with automatic format detection:

```java
// Register a custom serializer
EventSerializerFactory.getInstance().register(new MyCustomSerializer());
```

Registration is atomic. A name/code conflict with a built-in serializer fails fast; replace
it explicitly with `register(serializer, true)`, or set
`event-flow.serialization.overwrite-builtins=true` in Spring Boot. `getJson()`,
`getMsgPack()` and `getDefault()` throw `EventSerializationException` when the requested
serializer is not registered.

**EventTypeRegistry** — security whitelist for allowed event classes:

```java
// Allow a package (default: io.github.vovten.eventflow.*)
EventTypeRegistry.allowPackage("com.example.events");

// Allow a specific class
EventTypeRegistry.allowClass(MyEvent.class);
```

---

## 🔄 Lifecycle Tracking

Event Flow provides an end-to-end **lifecycle tracking** system that answers three questions about every event:

- **Was it saved?** — the event persisted before publication (crash recovery)
- **Was it delivered?** — the consumer received the event (`AcceptedAck`)
- **Was it handled?** — all registered handlers processed the event without errors (`SuccessAck`); otherwise `FailureAck` or `NoHandlerAck` reports the outcome

This turns event publishing from a fire-and-forget operation into a **reliable, observable process** — essential for critical business events (orders, payments, notifications) where you need guarantees and visibility.

### When you need it

| Scenario | Without lifecycle | With lifecycle (`MANAGED`) |
|----------|------------------|---------------------------|
| Service crashes mid-publish | Event lost | Event safe in store, retried on restart |
| Handler throws an exception | Silent failure | Status updated to `FAILED`, automatic retry |
| No handler is registered | Silent failure | Status updated to terminal `DEAD` |
| Delivery ack lost in transit | Event stuck in limbo | Detected as `PUBLISHED` → retried |
| Final ack lost after receipt | Event stuck in limbo | Detected as `ACCEPTED` → retried |
| Debugging production issues | Logs only | Queryable event store with full history |

You choose the level per event — `NONE` for high-throughput fire-and-forget, `PERSISTED` for audit without monitoring, `MANAGED` when you need guarantees.

### How it works

```
┌─────────────────────────── PUBLISHER ────────────────────────────┐
│                                                                  │
│  Event ──► EventLifecyclePublisher ──► EventStore ──► Channel    │
│                    │                         │                   │
│                    │  saves & tracks status  │                   │
│                    │  (NEW→PUBLISHED/FAILED) │                   │
│                    │                         │                   │
│  ◄── DeliveryRetryScheduler / ProcessingRetryScheduler            │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
         │                                  ▲
         │  AcceptedAck / SuccessAck        │
         │  FailureAck / NoHandlerAck       │
         ▼                                  │
┌────────────────────────── DISPATCHER ────────────────────────────┐
│                                                                  │
│  Channel ──► EventLifecycleDispatcher ──► Handlers               │
│                      │                                           │
│                      │  AcceptedAck before handlers              │
│                      │  outcome ack after handlers               │
│                                                                  │
│  ◄── AckHandler updates store (ACCEPTED/HANDLED/FAILED/DEAD)     │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

**The flow:**
1. `EventLifecyclePublisher` saves the event to `EventStore` with status `NEW`, then publishes it
2. On successful publish, status updates to `PUBLISHED`; on failure, to `FAILED`
3. `EventLifecycleDispatcher` (on the consumer side) publishes `AcceptedAck` before handler execution
4. Handlers may absorb transient failures with local processing retries; afterwards the dispatcher publishes `SuccessAck`, `FailureAck`, or `NoHandlerAck`
5. `AckHandler` (on the publisher side) applies a conditional transition: `ACCEPTED`, `HANDLED`, `FAILED`, or `DEAD`. A retryable `FailureAck` carries `retryAfterMs` and `policyName`. Late or out-of-order acks never roll back a terminal status
6. `DeliveryRetryScheduler` and `ProcessingRetryScheduler` retry the corresponding `DELIVERY` / `PROCESSING` rows with exponential backoff; `RetryWatchdog` creates rows for lost acks

### Three lifecycle levels

| Level | Behaviour | Use case |
|-------|-----------|----------|
| `NONE` | No persistence, no tracking. Event passes straight through | High-throughput notifications, ephemeral events |
| `PERSISTED` | Event saved to store but status stays `UNDEFINED`. No retry, no ack | Audit trail without operational guarantees |
| `MANAGED` | Full tracking: `NEW → PUBLISHED → ACCEPTED → HANDLED`, automatic retry on failure, ack-based end-to-end confirmation, terminal `DEAD` for unrecoverable failures | Orders, payments, critical business events |

Set via `@Event` annotation:

```java
@Event(channels = InternalEventChannel.class, lifecycle = EventLifecycle.MANAGED)
public record OrderCreated(String orderId) {}
```

Or via `Event.lifecycle()` default method — the annotation takes precedence when both are present.

### Configuration

Enable lifecycle tracking in Spring Boot with three properties:

```yaml
event-flow:
  publisher:
    lifecycle:
      enabled: true              # Enable lifecycle-aware publishing
      service-name: order-service # Required! Identifies this service for ack filtering
      store:
        type: db                 # "db" (PostgreSQL/H2/MySQL) or "in-memory" (testing)
        table-name: event_store
        auto-init-schema: true    # Disable in production, manage DDL via Flyway
      retry:                       # shared durable infrastructure
        interval: 30s
        ack-timeout: 5m
        batch-size: 100
        table-name: event_retry
        payload-retry-threshold: 3 # transient unreadable payloads before DEAD
        delivery:                  # DELIVERY domain
          enabled: true
          max-retries: 3
          retry-delay: 30s         # base delay before the first delivery retry
          multiplier: 2.0          # exponential backoff multiplier
          jitter: 0.5              # symmetric jitter fraction in [0, 1]
          max-retry-delay: 10m     # backoff upper bound
          require-accepted-ack: true
        processing:                # durable PROCESSING execution
          enabled: true
          max-attempts: 100        # publisher-side safety cap
          default-delay: 30s
          multiplier: 2.0
          jitter: 0.5
          max-delay: 10m
        manual-flag:               # legacy event_store.retry bridge
          enabled: true
          # interval: 30s           # defaults to retry.interval
          # batch-size: 100         # defaults to retry.batch-size
      ack-db-batching:             # coalesce ack DB writes into one batch/transaction
        enabled: true              # enabled by default; disable to opt out
        max-batch-size: 100
        flush-interval: 10ms
        queue-capacity: 10000
        workers: 1                 # sharded by event id when > 1
  dispatcher:
    lifecycle:
      enabled: true                # Enable ack generation on the dispatcher side
    processing-retry:              # PROCESSING policy
      enabled: true
      local-retry-cap: 10
      total-retries: 15           # total retries after the first attempt
      local-max-retries: 3        # 3 local, then 12 durable
      initial-delay: 3s
      multiplier: 2.0
      max-delay: 10m
      jitter: 0.5
```

The `service-name` is mandatory — it identifies this service instance so that `AckHandler` only processes acknowledgments meant for it (multiple services can share the same ack channel without interference).

A publish that reaches only some destinations is recorded as `FAILED` with the failed
destinations in `errorDetails`; it is not retried automatically, because a retry would
duplicate delivery to the destinations that already received the event.
`payload-retry-threshold` (default `3`) bounds transient unreadable-payload retries before
the event is dead-lettered.

### Retry mechanism

The legacy `EventRetryScheduler` was removed in 2.0.0. Retries are handled by the
two-domain durable model below: `event_retry` rows are the source of truth, and
`DeliveryRetryScheduler` / `ProcessingRetryScheduler` process due rows with exponential
backoff and jitter. `RetryWatchdog` creates retry rows for lost `AcceptedAck` / final
acks; it never reschedules an existing row, so a backoff delay scheduled from an ack is
preserved.

`RetryEventPublisher` classifies failures before retrying. The default
`DefaultRetryClassifier` refuses configuration/programmer errors, serialization failures
and oversized records; supply a custom classifier through the constructor when a
different policy is required.

Both durable schedulers are **opt-in** (`event-flow.publisher.lifecycle.retry.delivery.enabled`
and `...processing.enabled`, default `false`). When disabled, `FAILED`/`ACCEPTED` rows are
not re-published automatically; they remain in the store for inspection and can be
resurrected with `markForRetry(eventId)`.

#### Batched lifecycle writes

`ack-db-batching` coalesces the database writes produced by `SuccessAck`,
`AcceptedAck` and the post-publish `UPDATE PUBLISHED` into one transaction and one
JDBC batch, which removes round trips and per-event transactions from the hot path. It
is enabled by default and is only wired when the active store is JDBC and its dialect
returns reliable per-statement update counts: PostgreSQL, H2 and SQL Server qualify;
MySQL stays on the per-item path because `rewriteBatchedStatements=true` aggregates the
result and makes per-item counts untrustworthy. Stale acknowledgments are filtered
inside the batch transaction using a batched retry-attempt prefetch. A failed batch is
rolled back and retried per item, so a poisoned row cannot block the rest of the batch.
Writes submitted after the batcher is closed are applied synchronously.

#### Legacy manual flag (`retry = TRUE`)

The durable schedulers read `event_retry`, not the legacy `event_store.retry` flag.
`ManualRetryFlagBridge` bridges the two: it scans flagged events of its service and,
per event, moves the event to `NEW` without consuming `retry_count` and creates or
revives the retry row as `PENDING` with `attempt = 1`. The flag itself is cleared by
the first lifecycle transition to a non-`NEW` status. An `IN_PROGRESS` row is never
touched, so a concurrent scheduler claim cannot cause duplicate work.

The bridge is auto-configured when lifecycle tracking is enabled and at least one
retry domain is active. It is controlled by
`event-flow.publisher.lifecycle.retry.manual-flag.enabled` (default `true`);
`interval` and `batch-size` fall back to the shared retry settings.

### Two-domain durable retry (delivery vs processing)

The two-domain model answers two separate questions instead of overloading `FAILED`:

| Domain | Question | Success evidence | Failure handling |
|--------|----------|------------------|------------------|
| `DELIVERY` | Did the consumer receive the event? | `AcceptedAck` | durable delivery retry |
| `PROCESSING` | Did the handlers process it? | `SuccessAck` | local retry, then durable processing retry |
| `NO_HANDLER` | Was a listener resolved? | — | terminal `DEAD`, no automatic retry |

State machine:

```text
NEW ──publish ok──► PUBLISHED ──AcceptedAck──► ACCEPTED ──SuccessAck──► HANDLED
 │                     │                          │
 │                     │ no ack / timeout         │ FailureAck (retryable)
 │                     ▼                          ▼
 └──publish failed──► FAILED ◄────────────────────┘
                       │
                       ├── FailureAck (permanent) / cap ──► DEAD
                       └── NoHandlerAck ──────────────────► DEAD
```

Acks are idempotent and may arrive out of order. A processing ack
(`SuccessAck`, `FailureAck`, `NoHandlerAck`) also proves delivery and clears the
`DELIVERY` row. A stale ack whose `attempt` is older than the retry row is
ignored. `HANDLED` and `DEAD` are terminal for acks; only an explicit
`markForRetry(eventId)` can resurrect a dead event.

#### Durable retry table

The single `event_retry` table is keyed by `(event_id, retry_kind)`. It is created
together with the event store when schema initialization is enabled
(`auto-init-schema=true`); otherwise apply the shipped DDL script
`io/github/vovten/eventflow/retry/store/jdbc/event-retry-<dialect>.sql`
manually. PostgreSQL version:

```sql
CREATE TABLE IF NOT EXISTS event_retry (
    event_id         UUID         NOT NULL,
    service          VARCHAR(255) NOT NULL,
    retry_kind       VARCHAR(16)  NOT NULL,   -- DELIVERY | PROCESSING
    attempt          INT          NOT NULL,   -- 1-based, per retry domain
    state            VARCHAR(16)  NOT NULL,   -- PENDING | IN_PROGRESS | DEAD
    reason           VARCHAR(64)  NOT NULL,
    next_attempt_at  TIMESTAMP    NOT NULL,
    last_error_type  VARCHAR(512),
    last_error       TEXT,
    policy_name      VARCHAR(255),
    claimed_by       VARCHAR(255),
    claimed_until    TIMESTAMP,
    created_at       TIMESTAMP    NOT NULL,
    updated_at       TIMESTAMP    NOT NULL,
    PRIMARY KEY (event_id, retry_kind)
);
```

The script also creates `idx_event_retry_due (retry_kind, state, next_attempt_at)`
and `idx_event_retry_service_due (service, retry_kind, state, next_attempt_at)`
indexes.

#### Configuration

The new mode is opt-in. Enable delivery retries first, then durable processing
retries (processing requires the delivery boundary):

```yaml
event-flow:
  publisher:
    lifecycle:
      retry:                      # shared durable infrastructure
        interval: 30s
        ack-timeout: 5m
        batch-size: 100
        table-name: event_retry
        delivery:                 # DELIVERY domain
          enabled: true
          max-retries: 3
          retry-delay: 30s        # base delay before the first delivery retry
          multiplier: 2.0         # exponential backoff multiplier
          jitter: 0.5             # symmetric jitter fraction in [0, 1]
          max-retry-delay: 10m    # backoff upper bound
          require-accepted-ack: true # set false during a mixed-fleet migration
        processing:               # durable PROCESSING execution
          enabled: true
          max-attempts: 100       # publisher-side safety cap
          default-delay: 30s
          multiplier: 2.0
          jitter: 0.5
          max-delay: 10m
  dispatcher:
    processing-retry:             # PROCESSING policy
      enabled: true
      local-retry-cap: 10
      total-retries: 15
      local-max-retries: 3        # 3 local, then 12 durable
      initial-delay: 3s
      multiplier: 2.0
      max-delay: 10m
      jitter: 0.5
```

The dispatcher and the publisher are configured independently. The dispatcher
decides whether another attempt is allowed and carries that decision in
`FailureAck`; the publisher executes durable processing retries only when
`event-flow.publisher.lifecycle.retry.processing.enabled=true`.

#### Operational overview

Join the two tables for a complete retry picture:

```sql
SELECT e.event_id,
       e.event_type,
       e.service,
       e.status,
       r.retry_kind,
       r.state       AS retry_state,
       r.attempt,
       r.reason,
       r.next_attempt_at,
       r.policy_name
FROM event_store e
LEFT JOIN event_retry r ON r.event_id = e.event_id
WHERE e.status IN ('P', 'A', 'F', 'D')
ORDER BY r.next_attempt_at NULLS LAST;
```

Retry logs include `eventId`, `retryKind`, `attempt`, `reason`, `policyName` and
the destination where applicable. Dead-letter transitions are logged at ERROR.

#### Migration from the legacy retry scheduler

The legacy `EventRetryScheduler` was removed in 2.0.0; the two-domain durable
schedulers are the only retry implementation.

1. Deploy the new code with both new retry domains disabled.
2. Enable `event-flow.publisher.lifecycle.retry.delivery.enabled=true`.
3. During a mixed-version fleet, keep `require-accepted-ack=false` so old
   consumers without `AcceptedAck` do not trigger delivery retries. Switch to
   `true` once all consumers are upgraded.
4. Enable `event-flow.publisher.lifecycle.retry.processing.enabled=true` and `event-flow.dispatcher.processing-retry.enabled=true` with `local-max-retries` below `total-retries`.
5. Old `FAILED` rows without `event_retry` rows can be backfilled as
   `PROCESSING` rows or recovered with `markForRetry(eventId)`.

### Processing retry policies

A listener can declare a **named processing-retry policy**. `@RetryPolicy` always
requires a name. On a listener method it declares and binds the policy; on a type
it only declares it for reuse:

```java
@RetryPolicy(
        name = "payment",
        totalRetries = 5,
        localMaxRetries = 2,
        initialDelay = "100ms",
        multiplier = 2.0,
        maxDelay = "30s",
        jitter = 0.5,
        retryOn = PaymentUnavailableException.class,
        noRetryOn = PaymentRejectedException.class
)
class RetryPolicies { }

@EventListener(value = PaymentFailed.class, retryPolicy = "payment")
void on(PaymentFailed event) { ... }
```

`totalRetries` is the total retry budget after the first attempt. The first
`localMaxRetries` retries run in-process; the remaining ones are executed by
durable re-publication:

- `localMaxRetries = 0` — durable-only, no local retry loop;
- `localMaxRetries = totalRetries` — local-only;
- a method-level `@RetryPolicy` cannot be combined with `retryPolicy = "..."`.

When the local budget is exhausted, `FailureAck` carries `retryAfterMs` and
`policyName`, so the publisher can schedule the next re-publish using the
listener's policy. `AcceptedAck.maxProcessingMs` tells the publisher how long
the consumer may legitimately spend in local retries.

Listeners without a declaration or reference use the configured default policy:

```yaml
event-flow:
  dispatcher:
    processing-retry:
      enabled: true
      local-retry-cap: 10
      total-retries: 15
      local-max-retries: 3        # 3 local, then 12 durable
      initial-delay: 3s
      multiplier: 2.0
      max-delay: 10m
      jitter: 0.5
      retry-on: []
      no-retry-on: []
      policies:
        payment:
          total-retries: 7
          local-max-retries: 1
```

Processing retries are opt-in (`enabled: false` by default). When enabled, the
shipped policy performs 3 local retries and then 12 durable retries; with
`initial-delay: 3s`, `multiplier: 2.0` and `max-delay: 10m` the campaign spans at
least 40 minutes even at the minimum jitter.

### Cleanup

`EventCleanupScheduler` periodically deletes old terminal events from the `EventStore` to prevent unbounded growth. Deletion is performed in configurable batches with pauses between batches to reduce database load.

```yaml
event-flow:
  publisher:
    lifecycle:
      cleanup:
        enabled: true
        max-age: 7d               # HANDLED / UNDEFINED retention
        dead-letter-max-age: 30d  # DEAD retention (kept longer for triage)
        batch-size: 1000          # Rows per DELETE (default)
        interval: 60m             # How often the scheduler runs
        pause-between-batches: 100ms  # Throttle between batches
```

**What is deleted:**

| Status | Cleaned up | Retention |
|--------|-----------|-----------|
| `HANDLED` | yes | `max-age` |
| `UNDEFINED` (incl. `PERSISTED` events) | yes | `max-age` |
| `DEAD` | yes, **only when durable retry is configured** | `dead-letter-max-age` |
| `NEW` / `PUBLISHED` / `ACCEPTED` | no — in flight | — |
| `FAILED` | no — preserved for manual inspection | — |

The `DEAD` sweep runs only when the lifecycle retry store is present. Without
durable retry (`retry.delivery` / `retry.processing` both disabled, or an
in-memory store with no dead-letter handling) dead letters are not created in
the first place, so the scheduler deletes only `HANDLED` / `UNDEFINED`.

**Safety:**
- An event is never deleted while a `PENDING` or `IN_PROGRESS` retry row exists for it; the corresponding retry row is removed together with a deleted `DEAD` event
- A single cycle deletes at most 100 000 events and scans at most 1 000 000 candidates; leftover events are picked up by the next cycle
- The scan uses keyset pagination over `(updated_at, event_id)`, so a batch consisting entirely of events blocked by an active retry row does not end the cycle (no head-of-line blocking). Custom `EventStore` implementations that do not override `findByStatusesAfterCursor` fall back to the legacy non-paginated scan
- `dead-letter-max-age` must be greater than `max-age` (validated at startup)
- A `pause-between-batches` greater than or equal to `interval` logs a warning (the cycle can never keep up)
- A random jitter (up to `interval`) is added to the first run to avoid a thundering herd when multiple instances start

### Storage

The `EventStore` interface has two built-in implementations:

- **`JdbcEventStore`** — production grade, backed by a relational database. Schema auto-initialization is disabled by default (`auto-init-schema: false`); enable it for development, or manage DDL via a migration tool — dialect-specific scripts are shipped at `io/github/vovten/eventflow/store/db/event-store-<dialect>.sql` (and `io/github/vovten/eventflow/retry/store/jdbc/event-retry-<dialect>.sql` for the retry table).
- **`InMemoryEventStore`** — `ConcurrentHashMap`-backed, for testing and single-JVM scenarios where persistence is not needed.

You can also implement `EventStore` with your own backend (Redis, MongoDB, etc.) and configure it via `store.type`.

---

## 📝 Usage Examples

### Publishing Options Overview

Event Flow provides multiple ways to publish events:

| Method | Envelope | Channels | Metadata | Message Size |
|--------|----------|----------|----------|--------------|
| `implements Event` | ❌ No | From event | Minimal | ⚡ Smallest |
| `prepare().publish()` | ✅ Auto | Custom | Custom | Medium |

> **Note:** When POJO/record or `prepare()` is used, an `Envelope` is automatically created wrapping the payload with additional metadata (eventId, processId, occurredAt). This increases message size but adds correlation/tracing capabilities.

### Recommended: `@Event` Annotation + `prepare()` Builder

The most convenient approach for most use cases:

```java
// Define event with default channels via annotation
@Event(channels = {InternalEventChannel.class, ExternalEventChannel.class})
public record OrderCreatedEvent(long orderId) {}

// Publish with custom metadata (channels from annotation are used automatically)
eventPublisher.prepare(new OrderCreatedEvent(1))
    .withProcessId(processId)
    .publish();
```

This gives you:
- Channels from `@Event` annotation (no need to specify in code)
- Auto-generated eventId and occurredAt (timestamps)
- Custom metadata via builder (processId, etc.)
- Envelope for correlation/tracing

### 1. Fastest: Event Interface (No Envelope)

Implement `Event` interface for minimum overhead — no Envelope wrapper, smallest message size:

```java
public record OrderCreatedEvent(String orderId, String email) implements Event {

    @Override
    public Class<?> type() {
        return OrderCreatedEvent.class;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(InternalEventChannel.class, ExternalEventChannel.class);
    }
}

eventPublisher.publish(new OrderCreatedEvent("order-123", "user@example.com"));
```

**Use cases:** High-throughput scenarios, microservice-to-microservice communication, Kafka topics.

### 2. POJO/Record Publishing (Enveloped)

Publish any Java object directly — Envelope is created automatically:

```java
// Simple POJO with @Event annotation
@Event(channels = InternalEventChannel.class)
public record OrderCreated(String orderId, String email) {}

eventPublisher.publish(new OrderCreated("order-123", "user@example.com"));
```

Envelope with auto-generated metadata:
- `eventId` — random UUID
- `processId` — null
- `occurredAt` — current timestamp
- `metadata` — empty
- Channels — `InternalEventChannel` (default)

### 3. Full Control with `prepare()` Builder (Enveloped)

Use the builder for custom metadata and channels — same Envelope is created internally:

```java
eventPublisher.prepare(new OrderCreated("order-123", "user@example.com"))
    .withMetadata("key1", "data1")
    .withMetadata("key2", "data2")
    .withChannels(InternalEventChannel.class, ExternalEventChannel.class)
    .withProcessId(UUID.randomUUID())
    .withOccurredAt(Instant.now())
    .publish();
```

> **Note:** Channels specified via `withChannels()` have priority over channels defined in `@Event` annotation on the payload class.

**Available builder methods:**
- `withMetadata(key, value)` — add single metadata entry
- `withMetadata(Map)` — add multiple metadata entries
- `withChannels(c1)` — set one channel
- `withChannels(c1, c2)` — set two channels
- `withChannels(c1, c2, c3)` — set three channels
- `withChannels(List)` — set arbitrary number of channels
- `withProcessId(UUID)` — correlation ID (e.g., saga ID)
- `withOccurredAt(Instant)` — custom event timestamp
- `publish()` — send the event

### 4. POJO/Record with `@Event` Annotation

Specify default channels on the POJO/record class:

```java
@Event(channels = ExternalEventChannel.class)
public record OrderShipped(String orderId, Instant shippedAt) {}

@Event(channels = {InternalEventChannel.class, ExternalEventChannel.class})
public record OrderDelivered(String orderId, Instant deliveredAt) {}

eventPublisher.publish(new OrderShipped("order-123", Instant.now()));
```

### Comparison Table

| Approach | Best For | Envelope | Message Size |
|----------|----------|----------|--------------|
| `implements Event` | High throughput, Kafka, microservices | ❌ | Smallest |
| `publish(POJO/record)` | Simple notifications, internal events | ✅ | Medium |
| `publish(POJO/record) + @Event` | Default routing configuration | ✅ | Medium |
| `prepare().publish()` | Custom metadata, dynamic routing | ✅ | Medium |

### Event with Multiple Channels

```java
public record UserRegisteredEvent(String userId, String email) implements Event {

    @Override
    public Class<?> type() {
        return UserRegisteredEvent.class;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return List.of(InternalEventChannel.class, ExternalEventChannel.class);
    }
}
```

### Interface-Based Handler

```java
public class NotificationEventSubscriber implements EventSubscriber {

    @Override
    public List<Class<? extends Event>> events() {
        return List.of(UserRegisteredEvent.class);
    }

    @Override
    public void onEvent(Event event) {
        if (event instanceof UserRegisteredEvent e) {
            sendWelcomeEmail(e.email());
        }
    }

    private void sendWelcomeEmail(String email) {
        // Email sending logic
    }
}

// Register the handler
handlerRegistry.register(new NotificationEventSubscriber());
```

### Handling Envelope (entire wrapper with metadata)

Handlers can receive the entire `Envelope` including metadata:

```java
public class OrderEventHandler {

    @EventListener
    public void handleOrder(Envelope<OrderPlacedEvent> envelope) {
        // Access payload
        OrderPlacedEvent event = envelope.payload();

        // Access metadata
        UUID eventId = envelope.eventId();
        UUID processId = envelope.processId();
        Instant occurredAt = envelope.occurredAt();
        Map<String, String> metadata = envelope.metadata();

        System.out.println("Processed: " + event.orderId());
    }
}
```

**Note:** When using `Envelope` as a handler parameter, the payload type is
inferred from the generic signature. The explicit annotation value is optional
and is only needed when the parameter is intentionally generic:

```java
// Inferred: registered for OrderPlacedEvent
@EventListener
public void handleOrder(Envelope<OrderPlacedEvent> envelope) {
    // Handle envelope
}

// Explicit: registered for OrderPlacedEvent even though the parameter is generic
@EventListener(OrderPlacedEvent.class)
public void handleAnyOrder(Envelope<Event> envelope) {
    // Handle envelope
}
```

### Kafka Transport Configuration

```java
// Outgoing transport
OutTransport kafkaOut = new KafkaOutTransport(
    "localhost:9092",  // bootstrap servers
    "events"           // topic
);

EventChannel externalChannel = new ExternalEventChannel(
    List.of(kafkaOut)
);

// Incoming transport
InTransport kafkaIn = new KafkaInTransport(
    "localhost:9092",  // bootstrap servers
    "events",          // topics (comma-separated)
    "event-dispatcher" // group.id
);
```

Incoming Kafka resource limits and the offset-commit timeout are configurable:

```yaml
event-flow:
  dispatcher:
    transports:
      - name: kafka
        servers: localhost:9092
        topics: events
        consumer-group: event-dispatcher
        commit-timeout: 5s                      # bounds every commitSync call
        max-in-flight-records-per-partition: 5000
        max-buffered-records-per-partition: 10000 # must be >= max-in-flight
```

```java
// Dispatcher with Kafka transport
EventDispatcher dispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(handlerRegistry)
    .transports(List.of(kafkaIn))
    .build();

dispatcher.start(dispatcher::dispatch);
```

A partition blocked by a processing failure can be released with
`KafkaInTransport.unblock(partition)` after the root cause is fixed; a restart or a
rebalance also re-delivers the blocked offset.

#### Kafka Partition Keys

The Kafka record key determines which partition receives the event: Kafka hashes the key, so
events with the same key always land in the same partition (as long as the topic partition
count does not change). A `null` key falls back to Kafka round-robin.

```java
// No key — round-robin (default, backward compatible)
OutTransport kafkaOut = new KafkaOutTransport("localhost:9092", "events");

// Key = processId: all events of a process/saga land in the same partition
OutTransport kafkaProcessKeyed = new KafkaOutTransport(
    "localhost:9092", "events", new JsonEventSerializer(),
    EventKeyResolver.processId()
);

// Key = event type, metadata entry, or custom resolver (see event-flow-core README)
```

Built-in strategies: `none()` (default), `processId()`, `eventType()`, `metadata(name)`.
In Spring Boot auto-configuration, select a strategy per transport via `key`
(e.g. `key: process-id`, `key: metadata:orderId`, `key: bean:myResolver`) —
see [event-flow-spring/README.md](event-flow-spring/README.md#kafka-partition-keys).

### Idempotent Dispatcher

```java
EventDispatcher idempotentDispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(handlerRegistry)
    .transports(List.of(inTransport))
    .idempotent(10000, Duration.ofMinutes(5))  // max 10000 entries, 5 min TTL
    .build();
```

### Transactional Publishing

For transactional publishing in Spring Boot applications, see [event-flow-spring/README.md](event-flow-spring/README.md).

## ⚙️ Configuration

For detailed configuration examples, see:
- **[Event Flow Core](event-flow-core/README.md)** — LocalQueue, Kafka, custom transports, serialization
- **[Event Flow Spring](event-flow-spring/README.md)** — YAML auto-configuration, transactional publishing, retry support, lifecycle tracking

### Publisher Channels and Transports

A publisher needs at least one channel. A channel is a named set of outgoing
transports; the channel name a listener publishes to comes from the event type
(`@Event(channels = ...)`, `Event.channels()` or `prepare().channel(...)`).

```yaml
event-flow:
  publisher:
    channels:
      - name: internal            # channel name
        transports:
          - name: local-queue     # transport type
            capacity: 1000
      - name: external
        transports:
          - name: kafka
            topics: orders        # required for kafka
            servers: kafka:9092
            key: process-id       # none (default) | process-id | event-type | metadata:<n> | bean:<n>
```

| Property | Default | Description |
|----------|---------|-------------|
| `event-flow.publisher.channels[].name` | `internal` | Channel name referenced by event types |
| `event-flow.publisher.channels[].transports[].name` | `local-queue` | Transport type (`local-queue`, `kafka`, or a custom factory name) |
| `event-flow.publisher.channels[].transports[].capacity` | `1000` | Queue capacity of an outgoing transport |
| `event-flow.publisher.channels[].transports[].serialization` | `json` | Serializer name (`json`, `avro`, or a registered custom serializer) |
| `event-flow.publisher.channels[].transports[].topics` | — | **Required for `kafka`** — target topic |
| `event-flow.publisher.channels[].transports[].servers` | — | **Required for `kafka`** — bootstrap servers |
| `event-flow.publisher.channels[].transports[].key` | `none` | Kafka record key strategy; see [event-flow-spring/README.md](event-flow-spring/README.md#kafka-partition-keys) |

The `topics`, `servers`, `consumer-group`, `commit-timeout` and
`max-*-records-per-partition` properties are shared with the dispatcher
`transports[]`; the `max-in-flight` / `max-buffered` caps apply to incoming
Kafka transports only.

### Publisher Core Properties

| Property | Default | Description |
|----------|---------|-------------|
| `event-flow.enabled` | `false` | Master switch for all auto-configuration |
| `event-flow.publisher.enabled` | `false` | Enable the publisher |
| `event-flow.publisher.transactional` | `true` | Defer publishing until after the surrounding transaction commits |
| `event-flow.publisher.outbox-enabled` | `true` | With `transactional` + lifecycle: persist lifecycle intent inside the business transaction and dispatch after commit |
| `event-flow.publisher.outbox-mode` | `immediate` | `immediate` dispatches after commit via a transaction callback; `polling` persists only and lets the relay deliver committed rows |
| `event-flow.publisher.channel-validation` | `warn` | Startup check that every channel declared by an event type has a configured channel: `off` / `warn` / `fail` |
| `event-flow.publisher.retry.enabled` | `false` | Retry a failed publish (in-memory, short-lived) |
| `event-flow.publisher.retry.max-attempts` | `3` | Maximum publish attempts |
| `event-flow.publisher.retry.initial-delay` | `100ms` | Initial retry delay |
| `event-flow.publisher.retry.multiplier` | `2.0` | Exponential backoff multiplier |
| `event-flow.publisher.retry.jitter` | `0.15` | Jitter fraction in `[0, 1]` applied to the retry delay |
| `event-flow.publisher.logging.enabled` | `false` | Structured JSON logging of published events |
| `event-flow.publisher.logging.max-payload-length` | `500` | Payload truncation length in characters |
| `event-flow.publisher.logging.excluded-events` | `AcceptedAck`, `NoHandlerAck`, `SuccessAck`, `FailureAck` | Event simple names excluded from structured logs |
| `event-flow.publisher.logging.log-levels` | `{}` | Per-event minimum log level used as a suppression threshold |

`event-flow.dispatcher.logging.*` accepts the same four keys for dispatched
events. See [Structured Logging](#-structured-logging).

### Publisher Database Executor

Blocking publisher-side database work — lifecycle-store updates and after-commit
transactional/outbox dispatch — runs on a shared bounded virtual-thread executor.
Tune it with `event-flow.publisher.db-executor.parallelism` (default `32`). Keep
the value close to the JDBC pool size (`maximumPoolSize`): a much larger value
only queues virtual threads on the pool, while a much smaller value leaves
connections idle. For multi-instance deployments, respect the database's total
connection limit. The value is read once at startup; it is not hot-reloaded.

### Lifecycle Tracking Configuration

| Property | Default | Description |
|----------|---------|-------------|
| `event-flow.publisher.lifecycle.enabled` | `false` | Enable lifecycle-aware event publishing |
| `event-flow.publisher.lifecycle.service-name` | `""` | **Required!** Service name for ack filtering |
| `event-flow.publisher.lifecycle.store.type` | `db` | Store type: `db`, `in-memory`, or custom |
| `event-flow.publisher.lifecycle.store.table-name` | `event_store` | Custom table name (for `db` type) |
| `event-flow.publisher.lifecycle.store.auto-init-schema` | `false` | Auto-create table on startup (enable for development; manage DDL via Flyway in production) |
| `event-flow.publisher.lifecycle.store.insert-strategy` | `auto` | `auto` uses an atomic insert-or-ignore when the dialect supports it (PostgreSQL, H2 `MODE=PostgreSQL`); `select-first` forces the legacy find-then-insert path |
| `event-flow.publisher.lifecycle.ack-db-batching.enabled` | `true` | Coalesce `SuccessAck`/`AcceptedAck` transitions and the post-publish `UPDATE PUBLISHED` into one transaction and JDBC batch. Only active for JDBC stores whose dialect reports reliable batch update counts (PostgreSQL/H2/SQL Server; MySQL stays per-item) |
| `event-flow.publisher.lifecycle.ack-db-batching.max-batch-size` | `100` | Maximum lifecycle writes per JDBC batch |
| `event-flow.publisher.lifecycle.ack-db-batching.flush-interval` | `10ms` | Maximum delay before a partially filled batch is flushed |
| `event-flow.publisher.lifecycle.ack-db-batching.queue-capacity` | `10000` | Per-worker queue capacity; `submit()` blocks when full (backpressure) |
| `event-flow.publisher.lifecycle.ack-db-batching.workers` | `1` | Sharded workers; writes for one event id always land on one worker |
| `event-flow.publisher.lifecycle.retry.interval` | `30s` | Interval between delivery/processing retry cycles |
| `event-flow.publisher.lifecycle.retry.ack-timeout` | `5m` | Wait time for `AcceptedAck` / final ack |
| `event-flow.publisher.lifecycle.retry.batch-size` | `100` | Retry rows per delivery/processing cycle |
| `event-flow.publisher.lifecycle.retry.table-name` | `event_retry` | Shared durable retry table |
| `event-flow.publisher.lifecycle.retry.new-event-timeout` | `60s` | Watchdog timeout for stale `NEW` events (crash window after commit, before the event is published) |
| `event-flow.publisher.lifecycle.retry.payload-retry-threshold` | `3` | Maximum attempts at re-reading an event whose payload deserialization fails transiently before the event is dead-lettered |
| `event-flow.publisher.lifecycle.retry.manual-flag.enabled` | `true` | Bridge the legacy `event_store.retry` flag into durable retry rows |
| `event-flow.publisher.lifecycle.retry.manual-flag.interval` | `retry.interval` | Bridge cycle interval (fallback to the shared setting) |
| `event-flow.publisher.lifecycle.retry.manual-flag.batch-size` | `retry.batch-size` | Flagged events per bridge cycle (fallback to the shared setting) |
| `event-flow.publisher.lifecycle.retry.delivery.enabled` | `false` | Enable durable delivery retries |
| `event-flow.publisher.lifecycle.retry.delivery.max-retries` | `3` | Maximum delivery retries after the first publish |
| `event-flow.publisher.lifecycle.retry.delivery.retry-delay` | `30s` | Base delay for delivery retries (multiplier applies to subsequent attempts) |
| `event-flow.publisher.lifecycle.retry.delivery.multiplier` | `2.0` | Exponential backoff multiplier for delivery retries |
| `event-flow.publisher.lifecycle.retry.delivery.jitter` | `0.5` | Symmetric jitter fraction in `[0, 1]` applied to delivery backoff |
| `event-flow.publisher.lifecycle.retry.delivery.max-retry-delay` | `10m` | Upper bound for delivery backoff delay |
| `event-flow.publisher.lifecycle.retry.delivery.require-accepted-ack` | `true` | Require explicit `AcceptedAck` |
| `event-flow.publisher.lifecycle.retry.processing.enabled` | `false` | Enable durable processing retries on the publisher |
| `event-flow.publisher.lifecycle.retry.processing.max-attempts` | `100` | Global hard cap for processing attempts |
| `event-flow.publisher.lifecycle.retry.processing.default-delay` | `30s` | Fallback delay when `retryAfterMs` is absent |
| `event-flow.publisher.lifecycle.retry.processing.multiplier` | `2.0` | Exponential backoff multiplier for durable processing retries |
| `event-flow.publisher.lifecycle.retry.processing.jitter` | `0.5` | Symmetric jitter fraction in `[0, 1]` applied to processing backoff |
| `event-flow.publisher.lifecycle.retry.processing.max-delay` | `10m` | Upper clamp for `retryAfterMs` |
| `event-flow.publisher.lifecycle.cleanup.enabled` | `false` | Enable periodic deletion of old terminal events |
| `event-flow.publisher.lifecycle.cleanup.interval` | `60m` | How often the cleanup cycle runs |
| `event-flow.publisher.lifecycle.cleanup.max-age` | `7d` | Retention for `HANDLED` / `UNDEFINED` events |
| `event-flow.publisher.lifecycle.cleanup.dead-letter-max-age` | `30d` | Retention for `DEAD` events; must be greater than `max-age` |
| `event-flow.publisher.lifecycle.cleanup.batch-size` | `1000` | Rows per `DELETE` batch |
| `event-flow.publisher.lifecycle.cleanup.pause-between-batches` | `100ms` | Throttle between delete batches |
| `event-flow.dispatcher.lifecycle.enabled` | `false` | Enable ack-based lifecycle tracking on dispatcher |
| `event-flow.dispatcher.processing-retry.enabled` | `false` | Enable processing retries |
| `event-flow.dispatcher.processing-retry.local-retry-cap` | `10` | Absolute local retry cap |
| `event-flow.dispatcher.processing-retry.total-retries` | `15` | Total retries after the first attempt |
| `event-flow.dispatcher.processing-retry.local-max-retries` | `3` | Local retries before durable hand-off |
| `event-flow.dispatcher.processing-retry.initial-delay` | `3s` | Delay before the first retry |
| `event-flow.dispatcher.processing-retry.multiplier` | `2.0` | Exponential backoff multiplier |
| `event-flow.dispatcher.processing-retry.retry-on` | `[]` | Exception types (fully-qualified or simple names) that make a failure retryable; empty means "all exceptions are retryable" |
| `event-flow.dispatcher.processing-retry.no-retry-on` | `[]` | Exception types that are never retried; wins over `retry-on` |
| `event-flow.dispatcher.processing-retry.policies` | `{}` | Named per-listener policies (`<name>.total-retries`, `.local-max-retries`, `.initial-delay`, `.multiplier`, `.max-delay`, `.jitter`, `.retry-on`, `.no-retry-on`) referenced from `@RetryPolicy("<name>")` |
| `event-flow.dispatcher.processing-retry.max-delay` | `10m` | Backoff upper bound |
| `event-flow.dispatcher.processing-retry.jitter` | `0.5` | Jitter fraction |

### LocalQueue

LocalQueue is a built-in in-JVM transport for internal event exchange. See [event-flow-core/README.md](event-flow-core/README.md#localqueue-in-jvm-transport) for details.

### Kafka

Kafka transport for external event communication. See [event-flow-core/README.md](event-flow-core/README.md#kafka-transport) for configuration examples.

### Custom Transport

Implement `OutTransport` or `InTransport` interfaces to add custom transport types. See [event-flow-core/README.md](event-flow-core/README.md#custom-transport) for an example.

## 🔊 Structured Logging

Event Flow provides structured JSON logging decorators for both the publisher and the dispatcher. Each log entry captures: event status, envelope metadata (eventId, processId, occurredAt), payload (truncated), handler/transport results, duration, and distributed tracing context (traceId, spanId, deliveredFrom).

### Enabling Logging

Use `buildAndLog()` or the `loggable()` builder methods:

```java
// Publisher
EventPublisher publisher = EventPublisherBuilder.create(channel)
    .loggable()                                    // defaults: 500 char payload
    .build();

EventPublisher truncated = EventPublisherBuilder.create(channel)
    .loggable(1000)                                // custom payload truncation
    .build();

EventPublisher skipHeartbeat = EventPublisherBuilder.create(channel)
    .loggable(500, Set.of("HeartbeatEvent"))       // exclude noisy events
    .build();

EventPublisher perEventLevels = EventPublisherBuilder.create(channel)
    .loggable(500, Set.of(), Map.of("HeartbeatEvent", "ERROR"))  // with per-event log levels
    .build();

// Dispatcher
EventDispatcher dispatcher = EventDispatcherBuilder.create()
    .executor(executor)
    .handlerRegistry(registry)
    .loggable()
    .defaultLogLevel("DEBUG")   // successful events log at DEBUG instead of INFO
    .build();
```

### Default exclusions

Lifecycle acknowledgment events are excluded from structured logs by default:
`AcceptedAck`, `NoHandlerAck`, `SuccessAck`, and `FailureAck`. Override
`excluded-events` if you need to log them.

### Payload privacy (PII)

The structured log includes the event payload (truncated to
`max-payload-length`, 500 characters by default; `0` omits the payload entirely).
Payloads are arbitrary event
data and may contain personal or sensitive information. **The library does not
mask fields** — it only truncates. To avoid writing sensitive data to logs:

- add the event type to `excluded-events`, or
- raise its `log-levels` threshold (e.g. `ERROR`), or
- disable structured logging for that channel entirely.

```yaml
event-flow:
  dispatcher:
    logging:
      enabled: true
      excluded-events:
        - PaymentCardDataEvent
      log-levels:
        CustomerProfileEvent: ERROR
```

### Log Levels: Default and Per-Event

By default, the log level is determined by the outcome:

| Outcome | Default level |
|---------|---------------|
| All handlers/transports succeed | `INFO` |
| Partial success (some fail) | `WARN` |
| All fail or exception | `ERROR` |

**`default-level`** sets the level used for events without a per-event entry; **`log-levels`** overrides it for specific event types. Both accept the same values with combined semantics:

- `TRACE` / `DEBUG` — successful outcomes are emitted **at that level** instead of `INFO`, so they are only visible when the logger is configured accordingly;
- `INFO` — natural outcome-based mapping (default);
- `WARN` — suppresses successful outcomes (only warnings and errors are logged);
- `ERROR` — suppresses successful and partial outcomes (only errors are logged).

Warn and error outcomes are never downgraded below their natural level.

| Configured level | ERROR outcome | WARN outcome | INFO outcome |
|------------------|:------------:|:------------:|:------------:|
| `ERROR`  | `log.error`  | suppressed   | suppressed   |
| `WARN`   | `log.error`  | `log.warn`   | suppressed   |
| `INFO`   | `log.error`  | `log.warn`   | `log.info`   |
| `DEBUG`  | `log.error`  | `log.warn`   | `log.debug`  |
| `TRACE`  | `log.error`  | `log.warn`   | `log.trace`  |

**Example:** emit successful events at `DEBUG` by default, and only errors for a noisy heartbeat event:

```yaml
event-flow:
  dispatcher:
    logging:
      enabled: true
      default-level: DEBUG
      log-levels:
        HeartbeatEvent: ERROR
```

In Spring Boot, these settings go into `event-flow.yml` or `application.yml`. When using the builder directly (without Spring), set the default via `defaultLogLevel(level)` (available on `EventDispatcherBuilder` and `SpringEventPublisherBuilder`) and pass the map via `loggable(maxPayloadLength, excludedEvents, logLevels)`:

```java
Map<String, String> logLevels = Map.of(
    "HeartbeatEvent", "ERROR",
    "HealthCheckEvent", "WARN"
);
EventDispatcher dispatcher = EventDispatcherBuilder.create()
    .executor(executor)
    .handlerRegistry(registry)
    .loggable(500, Set.of(), logLevels)
    .defaultLogLevel("DEBUG")
    .build();
```

Keys may be the **payload simple class name** (e.g. `HeartbeatEvent`) or the **fully-qualified class name** (e.g. `io.example.HeartbeatEvent`) — the fully-qualified form disambiguates classes with the same simple name and is validated against the classpath at startup. The lookup walks the type hierarchy, so a level configured for a base event type also applies to its subclasses and proxied instances. If an event is wrapped in an `Envelope`, the payload class name is used, not the envelope type. Invalid entries (unknown fully-qualified class, malformed key, unrecognized level, or a negative `max-payload-length`) fail fast at startup with an `IllegalArgumentException` instead of being silently ignored.

## 📊 Interaction Diagrams

### 1. Event Publishing (Internal Channel)

```
┌─────────┐   ┌──────────────┐   ┌────────────┐  ┌───────────┐   ┌──────────┐  ┌───────────────┐
│ Service │   │EventPublisher│   │EventChannel│  │LocalQueue │   │Dispatcher│  │HandlerRegistry│
└────┬────┘   └──────┬───────┘   └─────┬──────┘  └─────┬─────┘   └────┬─────┘  └───────┬───────┘
     │               │                 │               │              │                │
     │ publish(event)│                 │               │              │                │
     │──────────────▶│                 │               │              │                │
     │               │ send(event)     │               │              │                │
     │               │────────────────▶│               │              │                │
     │               │                 │ offer(event)  │              │                │
     │               │                 │──────────────▶│              │                │
     │               │                 │               │              │                │
     │               │                 │               │ take(event)  │                │
     │               │                 │               │─────────────▶│                │
     │               │                 │               │              │                │
     │               │                 │               │              │getHandlers(event)
     │               │                 │               │              │───────────────▶│
     │               │                 │               │              │◀───────────────│
     │               │                 │               │              │ [handlers]     │
     │               │                 │               │              │                │
     │               │                 │               │              │ async execute  │
     │               │                 │               │              │───────────────▶│ onEvent(event)
     │               │                 │               │              │                │
     │◀──────────────│ (CompletableFuture)             │              │                │
```

### 2. Event Publishing (External Channel via Kafka)

```
┌─────────┐   ┌──────────────┐   ┌──────────────┐   ┌──────────┐        ┌──────────────┐
│ Service │   │EventPublisher│   │KafkaOutTransp│   │  Kafka   │        │KafkaInTransp │
└────┬────┘   └──────┬───────┘   └──────┬───────┘   └────┬─────┘        └──────┬───────┘
     │               │                  │                │                     │
     │ publish(event)│                  │                │                     │
     │──────────────▶│                  │                │                     │
     │               │ send(event)      │                │                     │
     │               │─────────────────▶│                │                     │
     │               │                  │ produce(event) │                     │
     │               │                  │───────────────▶│                     │
     │               │                  │                │                     │
     │               │                  │    ack(offset) │                     │
     │               │                  │◀───────────────│                     │
     │               │◀─────────────────│                │                     │
     │               │  SendResult      │                │                     │
     │◀──────────────│                  │                │                     │
     │               │                  │                │                     │
     │               │                  │                │ poll(event)         │
     │               │                  │                │────────────────────▶│
     │               │                  │                │                     │
     │               │                  │                │       event         │
     │               │                  │                │◀────────────────────│
```

### 3. Event Lifecycle Tracking (MANAGED)

```
┌──────────┐  ┌───────────────────┐  ┌──────────────┐  ┌────────────────┐  ┌──────────┐  ┌─────────┐
│ Service  │  │EventLifecycle     │  │  EventStore  │  │   EventChannel │  │Lifecycle │  │AckHandler│
│          │  │   Publisher       │  │  (persistent)│  │   + Dispatcher │  │Dispatcher│  │         │
└────┬─────┘  └────────┬──────────┘  └──────┬───────┘  └───────┬────────┘  └────┬─────┘  └────┬────┘
     │                 │                    │                  │                │             │
     │ publish(event)  │                    │                  │                │             │
     │────────────────▶│                    │                  │                │             │
     │                 │                    │                  │                │             │
     │                 │ save(NEW)          │                  │                │             │
     │                 │───────────────────▶│                  │                │             │
     │                 │                    │                  │                │             │
     │                 │ send(event)        │                  │                │             │
     │                 │──────────────────────────────────────▶│                │             │
     │                 │                    │                  │                │             │
     │                 │                    │                  │ dispatch(event)│             │
     │                 │                    │                  │───────────────▶│             │
     │                 │                    │                  │                │             │
     │                 │                    │                  │                │ handlers    │
     │                 │                    │                  │                │─────────▶   │
     │                 │                    │                  │                │◀────────    │
     │                 │                    │                  │                │ results     │
     │                 │                    │                  │                │             │
     │                 │ update(PUBLISHED)  │                  │                │             │
     │                 │◀───────────────────│                  │                │             │
     │                 │                    │                  │                │             │
     │                 │                    │                  │                │ publish ack │
     │                 │                    │                  │                │─────────────│──────────▶
     │                 │                    │                  │                │  (Success/  │           │
     │                 │                    │                  │                │   Failure)  │           │
     │                 │                    │                  │                │             │           │
     │                 │                    │                  │                │             │ ack event │
     │                 │                    │ update(HANDLED/  │                │             │◀──────────│
     │                 │                    │   FAILED)        │                │             │           │
     │                 │◀───────────────────│                  │                │             │           │
     │◀────────────────│ (CompletableFuture)│                  │                │             │           │
```

### 4. Event Dispatch to Multiple Handlers

```
┌──────────────┐   ┌───────────────┐   ┌─────────────────────────────────────┐
│  Dispatcher  │   │HandlerRegistry│   │          Event Handlers             │
└──────┬───────┘   └───────┬───────┘   └──────────────┬──────────────────────┘
       │                   │                          │
       │ dispatch(event)   │                          │
       │──────────────────▶│                          │
       │                   │                          │
       │                   │ getHandlers(event)       │
       │                   │─────────────────────────▶│
       │                   │                          │
       │                   │ [Handler1, Handler2, ...]│
       │                   │◀─────────────────────────│
       │                   │                          │
       │ handlers          │                          │
       │◀──────────────────│                          │
       │                   │                          │
       │ executor.execute(Handler1)                   │
       │─────────────────────────────────────────────▶│ Handler1.onEvent()
       │                   │                          │
       │ executor.execute(Handler2)                   │
       │─────────────────────────────────────────────▶│ Handler2.onEvent()
       │                   │                          │
       │       ...         │                          │
       │                   │                          │
```

## 📚 Documentation

- **[Event Flow Core](event-flow-core/README.md)** — Detailed core module documentation
- **[Event Flow Spring](event-flow-spring/README.md)** — Spring Boot auto-configuration
- [Javadoc](https://github.com/vovten/event-flow/javadoc)
- [Source Code](https://github.com/vovten/event-flow)
- [Usage Examples](https://github.com/vovten/event-flow/tree/main/src/test)

## 🤝 Contributing

1. Fork the repository
2. Create a branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the Apache License 2.0 — see the [LICENSE](LICENSE) file for details.

## 👥 Authors

- **Vladimir Aleshkov** ([@vovten](https://github.com/vovten))
