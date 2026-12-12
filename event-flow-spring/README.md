# Event Flow Spring

**Event Flow** with Spring Framework support. This module provides **automatic configuration** via YAML, eliminating boilerplate setup code.

**What it gives you:**
- Zero-config `EventPublisher` and `EventDispatcher` beans
- YAML-based transport and channel configuration
- Transactional publishing (events sent only after DB commit)
- Automatic listener discovery (`@EventListener` scanning)
- Pluggable transport factories (LocalQueue, Kafka, custom)

## Quick Start

### 1. Add Dependency

```xml
<dependency>
    <groupId>io.github.vovten</groupId>
    <artifactId>event-flow-spring</artifactId>
    <version>2.0.0</version>
</dependency>
```

### 2. Configure (Required: enable and configure components)

```yaml
event-flow:
  enabled: true
  dispatcher.listener-packages: com.example.listener
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 1000
    transactional: true
    retry:
      enabled: true
      max-attempts: 3
  dispatcher:
    enabled: true
    transports:
      - name: local-queue
        capacity: 1000
```

> **Note:** All components are disabled by default. You must explicitly enable `event-flow`, `publisher`, and `dispatcher` in your configuration.

### 3. Create Event Listeners

```java
@Component
public class OrderEventListener {

    @EventListener
    public void handle(OrderCreatedEvent event) {
        // Handle event
    }
}
```

### 4. Publish Events

```java
@Autowired
private EventPublisher eventPublisher;

public void createOrder() {
    eventPublisher.publish(new OrderCreatedEvent(...));
}
```

---

## Configuration Reference

### Default Configuration File

See [`event-flow.yml`](src/main/resources/event-flow.yml) for all available options with defaults and examples.

### Properties

| Property | Default | Description |
|----------|---------|-------------|
| `event-flow.enabled` | `false` | Enable/disable all auto-configuration |
| `event-flow.dispatcher.listener-packages` | `""` | **Required!** Packages to scan for listeners |
| `event-flow.publisher.enabled` | `false` | Enable/disable publisher |
| `event-flow.dispatcher.enabled` | `false` | Enable/disable dispatcher |
| `event-flow.publisher.transactional` | `true` | Defer publishing until after transaction commit |
| `event-flow.publisher.channel-validation` | `warn` | Startup validation that every channel declared by known event types has a configured channel bean: `off` / `warn` / `fail` |
| `event-flow.publisher.outbox-enabled` | `true` | For `transactional + lifecycle`: persist lifecycle intent in business TX, dispatch after commit (outbox mode) |
| `event-flow.publisher.outbox-mode` | `immediate` | Outbox delivery strategy: `immediate` (dispatch after commit via transaction callback) or `polling` (persist in business TX only; the relay delivers committed rows — no transaction adapter needed). `polling` requires `lifecycle.enabled` + `retry.delivery.enabled` (fail-fast), ignores `transactional`, and completes publish futures at persist time — before commit |
| `event-flow.publisher.db-executor.parallelism` | `32` | Max concurrent blocking publisher DB tasks (lifecycle store updates + after-commit transactional/outbox dispatch). Keep close to the JDBC pool size; read once at startup |
| `event-flow.publisher.retry.enabled` | `false` | Enable retry on publish failure |
| `event-flow.publisher.retry.max-attempts` | `3` | Maximum retry attempts |
| `event-flow.publisher.retry.initial-delay` | `100ms` | Initial delay between retries |
| `event-flow.publisher.retry.multiplier` | `2.0` | Exponential backoff multiplier |
| `event-flow.publisher.lifecycle.retry.new-event-timeout` | `60s` | Watchdog timeout for stale `NEW` events (crash window after commit) |
| `event-flow.publisher.lifecycle.store.insert-strategy` | `auto` | `auto` uses atomic insert-or-ignore when supported (PostgreSQL; H2 `MODE=PostgreSQL`); `select-first` forces the legacy find-first path |
| `event-flow.publisher.lifecycle.ack-db-batching.enabled` | `true` | Coalesce `SuccessAck`/`AcceptedAck` transitions and the post-publish `UPDATE PUBLISHED` into one transaction and JDBC batch. Only active for JDBC stores with reliable batch update counts (MySQL stays per-item) |
| `event-flow.publisher.lifecycle.ack-db-batching.max-batch-size` | `100` | Maximum lifecycle writes per JDBC batch |
| `event-flow.publisher.lifecycle.ack-db-batching.flush-interval` | `10ms` | Maximum delay before a partially filled batch is flushed |
| `event-flow.publisher.lifecycle.ack-db-batching.queue-capacity` | `10000` | Per-worker queue capacity; `submit()` blocks when full |
| `event-flow.publisher.lifecycle.ack-db-batching.workers` | `1` | Sharded workers; writes for one event id always land on one worker |
| `event-flow.dispatcher.thread-pool.concurrency-limit` | `0` | Max concurrent handler executions (0 = no limit, backpressure for virtual threads) |
| `event-flow.dispatcher.thread-pool.overload-policy` | `block` | `block` — the transport poll loop waits for a slot (zero loss); `reject` — never blocks the poller, a rejected event goes to durable retry (requires `concurrency-limit > 0` + a managed-lifecycle event); recommended `reject` for Kafka. The policy is per dispatcher: with mixed transports prefer `reject` + lifecycle tracking with managed events |
| `event-flow.dispatcher.deserialization.allowed-event-packages` | `["io.github.vovten.eventflow"]` | Allowed packages for secure deserialization |
| `event-flow.dispatcher.idempotent.enabled` | `false` | Enable idempotent event processing (deduplication by UID) |
| `event-flow.dispatcher.idempotent.ttl` | `10m` | Time-to-live for cached event UIDs |
| `event-flow.dispatcher.idempotent.max-size` | `10000` | Maximum entries in the idempotency cache |
| `event-flow.dispatcher.idempotent.warn-on-duplicate` | `true` | Log warnings when duplicate events are received |
| `event-flow.serialization.overwrite-builtins` | `false` | Allow a custom serializer bean to replace a built-in serializer |
| `event-flow.dispatcher.transports[].consumer-group` | `event-flow-group` | Kafka consumer group id; consumers in one group split partitions (competing consumers), so use a distinct group per logical service |
| `event-flow.dispatcher.transports[].commit-timeout` | `5s` | Upper bound for a single `commitSync`; keep below `max.poll.interval.ms`, a timed-out commit is retried later and records may be re-delivered |
| `event-flow.dispatcher.transports[].max-in-flight-records-per-partition` | `5000` | Per-partition in-flight limit (records whose processing future has not completed); the partition is paused at this count |
| `event-flow.dispatcher.transports[].max-buffered-records-per-partition` | `10000` | Per-partition buffer cap (in-flight + completed-but-uncommitted records); must be >= in-flight; bounds per-partition memory |

---

## Usage Examples

### Minimal Configuration

```yaml
event-flow:
  enabled: true
  dispatcher.listener-packages: com.example
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 1000
  dispatcher:
    enabled: true
    transports:
      - name: local-queue
        capacity: 1000
```

> **Note:** You must explicitly enable `event-flow`, `publisher`, and `dispatcher`, and configure at least one channel/transport.

### Production with Kafka

```yaml
event-flow:
  dispatcher.listener-packages: com.example.listener
  publisher:
    enabled: true
    transactional: true
    retry:
      enabled: true
      max-attempts: 3
      initial-delay: 200ms
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 1000
      - name: external
        transports:
          - name: kafka
            topic: events
            servers: kafka:9092
            key: process-id
  dispatcher:
    enabled: true
    thread-pool:
      concurrency-limit: 100
      overload-policy: block
    transports:
      - name: local-queue
        capacity: 1000
      - name: kafka
        topic: events
        servers: kafka:9092
        consumerGroup: my-service-group
        commit-timeout: 5s
        max-in-flight-records-per-partition: 5000
        max-buffered-records-per-partition: 10000
```

> **Kafka partition key (`key`)** — optional, applies to outgoing `kafka` transports.
> Default: `none` (no key, round-robin). Supported strategies are described below.

### Kafka Partition Keys

The `key` option on an outgoing `kafka` transport controls the Kafka record key, which
determines the target partition (Kafka hashes the key; events with the same key always land
in the same partition as long as the partition count does not change). A `null` key means
round-robin.

| `key` value | Behavior |
|---|---|
| `none` (default) | No key — Kafka round-robin |
| `process-id` | Key is the event's `processId` — all events of a process/saga land in the same partition |
| `event-type` | Key is the event type class name — all events of a type land in the same partition (topic segmentation by type; may create hotspots) |
| `metadata:<name>` | Key is the named value from the `Envelope` metadata, set by the publisher |
| `bean:<beanName>` | Key is resolved by a user-defined `EventKeyResolver` Spring bean |

When a strategy cannot resolve a key (e.g. no `processId`, absent metadata entry),
the event is sent with a `null` key and Kafka distributes it round-robin.

**`metadata:` example** — the publisher sets the value at publish time:

```yaml
transports:
  - name: kafka
    topic: orders
    servers: kafka:9092
    key: metadata:orderId
```

```java
publisher.prepare(new OrderCreated(orderId, email))
    .withMetadata("orderId", orderId)
    .publish();
```

**`bean:` example** — full flexibility (payload fields, services, DB lookups):

```java
@Bean
EventKeyResolver orderKeyResolver() {
    return event -> {
        if (event instanceof Envelope<?> env && env.payload() instanceof OrderEvent o) {
            return o.orderId();
        }
        return null;
    };
}
```

```yaml
transports:
  - name: kafka
    topic: orders
    servers: kafka:9092
    key: bean:orderKeyResolver
```

### Custom Local-Queue Configuration

```yaml
event-flow:
  dispatcher.listener-packages: com.example
  publisher:
    enabled: true
    channels:
      - name: internal
        transports:
          - name: local-queue
            capacity: 500
  dispatcher:
    enabled: true
    thread-pool:
      concurrency-limit: 50
      overload-policy: block
    transports:
      - name: local-queue
        capacity: 500
```

### Disable Auto-Configuration

```yaml
event-flow:
  enabled: false
```

Then provide custom beans:

```java
@Configuration
public class CustomEventFlowConfig {
    
    @Bean
    public EventPublisher eventPublisher() {
        // Custom configuration
    }
    
    @Bean
    public EventDispatcher eventDispatcher() {
        // Custom configuration
    }
}
```

### Custom Transport Factory

Implement `OutTransportFactory` or `InTransportFactory` to add custom transport types:

```java
@Component
public class RabbitMqTransportFactory implements OutTransportFactory, InTransportFactory {

    @Override
    public String getName() {
        return "rabbitmq";
    }

    @Override
    public OutTransport createPublisher(EventFlowProperties.ChannelConfig config) {
        return new RabbitMqOutTransport(config.getRabbitMqConfig());
    }

    @Override
    public InTransport createDispatcher(EventFlowProperties.TransportConfig config) {
        return new RabbitMqInTransport(config.getRabbitMqConfig());
    }
}
```

### Custom Event Serializers

Implement `EventSerializer` and annotate with `@Component` to auto-register it in `EventSerializerFactory`:

```java
@Component
public class ProtobufEventSerializer implements EventSerializer {

    @Override
    public byte getCode() {
        return 0x03;  // Unique code (0x01=json, 0x02=msgpack are reserved)
    }

    @Override
    public String getName() {
        return "protobuf";
    }

    @Override
    public byte[] serialize(Event event) {
        // Serialize event using Protocol Buffers
        // First byte must be the code (0x03)
        byte[] data = serializeToProtobuf(event);
        return Bytes.concat(new byte[]{getCode()}, data);
    }

    @Override
    public <T extends Event> T deserialize(byte[] data, Class<T> eventType) {
        // Skip first byte (code) and deserialize
        return deserializeFromProtobuf(Arrays.copyOfRange(data, 1, data.length), eventType);
    }
}
```

The serializer will be automatically discovered and registered when `event-flow.enabled=true`.

---

## Migration from 1.3.x to 2.0.0

Version 2.0.0 includes breaking changes (package reorganization, ACK protocol expansion, Spring config rename). See [CHANGELOG.md](../CHANGELOG.md#200---unreleased) for the full list.

**Minimum required changes:**

1. Update dependency version to `2.0.0`.
2. Replace moved imports:
   - `io.github.vovten.eventflow.retry.*` → `io.github.vovten.eventflow.retry.policy.*` / `retry.local.*`
   - `io.github.vovten.eventflow.lifecycle.*Ack* / AckHandler / AckHandlerOptions` → `io.github.vovten.eventflow.lifecycle.ack.*`
   - Durable retry/store/repository classes → `io.github.vovten.eventflow.lifecycle.retry.*`
3. Rename Spring config: `event-flow.dispatcher.lifecycle.retry.*` → `event-flow.dispatcher.processing-retry.*`.
4. If you consume lifecycle acks, handle `AcceptedAck` and `NoHandlerAck` and new ack fields (`retryKind`, `attempt`, etc.).
5. If you implement `EventStore`/`EventDispatcher`/`EventHandler`/`EventHandlerRegistry`, review new default methods and contracts.

## Features

### Transactional Publishing

Events are published only after the current transaction commits:

```java
@Transactional
public void processOrder() {
    orderRepository.save(order);  // DB operation
    eventPublisher.publish(new OrderCreatedEvent(order));  // Published after commit
}
```

**Outbox mode (transactional + lifecycle):** when lifecycle publishing is enabled, the framework persists
the event row in the same business transaction and defers dispatch to after-commit (no polling on the happy path).
If the process crashes after commit but before dispatch, watchdog recovery schedules a delivery retry for stale `NEW` rows.
Set `event-flow.publisher.outbox-enabled=false` to keep legacy transactional wrapping behavior.

**Transaction-aware DataSource:** the outbox persist phase must run inside the business transaction, so the
lifecycle store needs a `DataSource` bound to the current transaction. Spring wiring applies
`TransactionAwareDataSourceProxy` automatically; non-Spring stacks must provide an equivalent.

**Non-Spring usage:** both publishers live in `event-flow-core` (same package names) and observe transactions
through the `TransactionSupport` SPI (`io.github.vovten.eventflow.publisher.transaction`). Implement the SPI for
your transaction model (for JTA: `jakarta.transaction.TransactionSynchronizationRegistry`), or pass
`TransactionSupport.none()` to publish immediately without transaction awareness.

### Retry Support

Automatic retry with exponential backoff:

```yaml
event-flow:
  publisher:
    retry:
      enabled: true
      max-attempts: 3
      initial-delay: 100ms
      multiplier: 2.0
```

### Multiple Channels

Route events through different transports:

```yaml
event-flow:
  publisher:
    channels:
      - name: external
        transports:
          - name: kafka
            topic: events
            servers: localhost:9092
```

### Coupled Local-Queue Publisher/Dispatcher

By default, publisher and dispatcher share the same local-queue queue for efficient internal communication:

```yaml
event-flow:
  dispatcher:
    transports:
      - name: local-queue
        capacity: 1000  # Shared queue size
```

---

## Architecture

### Transport Factory Pattern

The auto-configuration uses pluggable `OutTransportFactory` and `InTransportFactory` SPIs:

```
OutTransportFactory (interface)
├── LocalQueueOutTransportFactory (default)
└── KafkaOutTransportFactory (auto-discovered)

InTransportFactory (interface)
├── LocalQueueInTransportFactory (default)
└── KafkaInTransportFactory (auto-discovered)
```

New transport types can be added by implementing `OutTransportFactory` or `InTransportFactory` and annotating with `@Component`.

### Auto-Configured Beans

| Bean | Description | Override |
|------|-------------|----------|
| `springEventListenerRegistry` | Scans @EventListener methods in configured packages | Provide custom bean |
| `springEventSubscriberRegistry` | Scans EventSubscriber implementers | Provide custom bean |
| `eventHandlerRegistry` | Composite of all registries | Provide custom bean |
| `dispatcherExecutor` | Thread pool for dispatcher (virtual threads) | Provide `ExecutorService` bean |
| `localQueueProvider` | Shared queue for local-queue | Provide custom bean |
| `eventChannels` | All channels (internal + external) | Provide custom bean |
| `eventPublisher` | Main publisher with decorators | Provide `EventPublisher` bean |
| `eventDispatcher` | Main dispatcher | Provide `EventDispatcher` bean |
| `dispatcherTransports` | Additional incoming transports | Provide custom beans |
| `OutTransportFactory` / `InTransportFactory` implementations | Create transports from config | Provide custom factory |
| `EventSerializer` beans | Custom serializers auto-registered in `EventSerializerFactory` | Implement `EventSerializer` + `@Component` |

### Channel Configuration

Channels are created from `event-flow.publisher.channels`:

```yaml
event-flow:
  publisher:
    channels:
      - name: internal      # → InternalEventChannel
        transports:
          - name: local-queue
            capacity: 1000
      - name: external      # → ExternalEventChannel
        transports:
          - name: kafka
            topic: events
            servers: kafka:9092
      - name: custom        # → GenericEventChannel
        transports:
          - name: rabbitmq
            ...
```

---

## Extension Points

### Custom Transport Factory

1. Implement `OutTransportFactory` or `InTransportFactory`:

```java
@Component
public class CustomTransportFactory implements OutTransportFactory, InTransportFactory {

    @Override
    public String getName() {
        return "custom";
    }

    @Override
    public OutTransport createPublisher(EventFlowProperties.ChannelConfig config) {
        // Create outgoing transport
    }

    @Override
    public InTransport createDispatcher(EventFlowProperties.TransportConfig config) {
        // Create incoming transport
    }

    @Override
    public void validate(EventFlowProperties.ChannelConfig config) {
        // Custom validation
    }
}
```

2. Use in configuration:

```yaml
event-flow:
  publisher:
    channels:
      - name: my-channel
        transports:
          - name: custom  # Your factory type
            # Custom properties...
```

### Custom Channel Implementation

Provide your own `EventChannel` bean:

```java
@Bean
public EventChannel customChannel() {
    return new CustomEventChannel();
}
```

---

## See Also

- [event-flow.yml](src/main/resources/event-flow.yml) - Complete configuration reference
- [Event Flow Core](../event-flow-core/README.md) - Core module documentation
