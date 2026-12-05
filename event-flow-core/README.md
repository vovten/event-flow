# Event Flow Core

Detailed documentation for the core Event Flow module — framework-agnostic, pure Java 21+.

## 📖 Table of Contents

- [Quick Start](#-quick-start)
- [Events](#-events)
- [Channels & Transports](#-channels--transports)
- [Publisher](#-publisher)
- [Dispatcher](#-dispatcher)
- [Handler Registry](#-handler-registry)
- [Serialization](#-serialization)
- [Security](#-security)
- [Extension Points](#-extension-points)

## 🚀 Quick Start

### 1. Create an Event

```java
public record OrderCreatedEvent(String orderId, String customerId) implements Event {

    @Override
    public Class<?> type() {
        return OrderCreatedEvent.class;
    }
}
```

### 2. Set Up Infrastructure

```java
var transports = new LocalQueueTransportsBuilder()
    .queueSize(1000)
    .build();

EventChannel channel = new InternalEventChannel(
    List.of(transports.publisher())
);

EventPublisher publisher = EventPublisherBuilder.create(channel)
    .retryable(3, Duration.ofMillis(100), 2.0)
    .buildAndLog();

EventHandlerRegistry registry = EventHandlerRegistryBuilder.create()
    .withAnnotationListeners()
    .withInterfaceListeners()
    .buildAndLog();

EventDispatcher dispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(registry)
    .transports(List.of(transports.dispatcher()))
    .concurrencyLimit(100)
    .buildAndLog();

dispatcher.start(dispatcher::dispatch);
```

### 3. Register a Handler & Publish

```java
public class OrderEventHandler {
    @EventListener
    public void handle(OrderCreatedEvent event) {
        System.out.println("Order created: " + event.orderId());
    }
}

registry.register(new OrderEventHandler());
publisher.publish(new OrderCreatedEvent("order-123", "customer-456"));
```

---

## 📝 Events

### Basic Event

Every event must implement the `Event` interface:

```java
public interface Event {
    Class<?> type();
    default List<Class<? extends EventChannel>> channels() {
        return List.of(InternalEventChannel.class);
    }
    default String asJson() {
        return EventUtils.toJson(this);
    }
}
```

### TraceableEvent

For tracing and correlation, extend `TraceableEvent`:

```java
public record PaymentCompletedEvent(
    String paymentId,
    UUID eventId,
    UUID processId,
    Instant occurredAt
) implements TraceableEvent {

    @Override
    public Class<?> type() {
        return PaymentCompletedEvent.class;
    }

    @Override
    public UUID eventId() { return eventId; }

    @Override
    public UUID processId() { return processId; }

    @Override
    public Instant occurredAt() { return occurredAt; }
}
```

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

---

## 🔀 Channels & Transports

### EventChannel

A channel defines event delivery routes through transports:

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

### LocalQueue (In-JVM Transport)

```java
// Create a pair of transports sharing a BlockingDeque
var transports = new LocalQueueTransportsBuilder()
    .queueSize(1000)
    .build();

// Or with a custom queue
BlockingDeque<Event> customQueue = new LinkedBlockingDeque<>(500);
var transports2 = new LocalQueueTransportsBuilder()
    .queue(customQueue)
    .build();
```

### Kafka Transport

**Outgoing Transport:**

```java
// Basic setup
OutTransport kafkaOut = new KafkaOutTransport(
    "localhost:9092",  // bootstrap servers
    "events"           // topic
);

EventChannel externalChannel = new ExternalEventChannel(
    List.of(kafkaOut)
);

// Broadcast — send to all partitions
OutTransport broadcastKafkaOut = new BroadcastKafkaOutTransport(
    "localhost:9092",
    "events"
);
```

#### Kafka Partition Keys (`EventKeyResolver`)

The Kafka record key determines which partition receives the event: Kafka hashes the key,
so events with the same key always land in the same partition (as long as the topic partition
count does not change). A `null` key falls back to Kafka round-robin.

```java
// No key — round-robin (default, backward compatible)
OutTransport kafkaOut = new KafkaOutTransport("localhost:9092", "events");

// Key = processId: all events of a process/saga land in the same partition
OutTransport kafkaProcessKeyed = new KafkaOutTransport(
    "localhost:9092", "events", new JsonEventSerializer(),
    EventKeyResolver.processId()
);

// Key = event type: all events of a type land in the same partition (topic segmentation)
OutTransport kafkaTypeKeyed = new KafkaOutTransport(
    "localhost:9092", "events", new JsonEventSerializer(),
    EventKeyResolver.eventType()
);

// Key = value from Envelope metadata, set by the publisher at publish time
OutTransport kafkaMetadataKeyed = new KafkaOutTransport(
    "localhost:9092", "events", new JsonEventSerializer(),
    EventKeyResolver.metadata("orderId")
);

// Custom resolver (any logic: payload fields, DB lookups, ...)
OutTransport kafkaCustomKeyed = new KafkaOutTransport(
    "localhost:9092", "events", new JsonEventSerializer(),
    event -> event.type().getSimpleName()
);
```

Built-in strategies: `none()` (default), `processId()`, `eventType()`, `metadata(name)`.
When a strategy cannot resolve a key (e.g. no `processId`), the event is sent with a `null`
key and Kafka distributes it round-robin.

```java
// Publisher sets the metadata value used by EventKeyResolver.metadata("orderId")
publisher.prepare(new OrderCreated(orderId, email))
    .withMetadata("orderId", orderId)
    .publish();
```

**Incoming Transport:**

```java
// Basic setup
InTransport kafkaIn = new KafkaInTransport(
    "localhost:9092",  // bootstrap servers
    "events",          // topics (comma-separated)
    "event-dispatcher" // group.id
);

// With custom Properties
Properties kafkaProps = new Properties();
kafkaProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
// ... other Kafka Consumer settings

InTransport kafkaIn = new KafkaInTransport(kafkaProps, "events", "event-dispatcher");
```

The incoming transport bounds memory and commit latency:

```java
KafkaInTransport tuned = new KafkaInTransport(
    "localhost:9092", "events", "event-dispatcher",
    new EventSerializerFactory(),
    5000,                     // max in-flight records per partition
    10000,                    // buffer cap per partition (must be >= in-flight)
    Duration.ofSeconds(5)     // offset-commit timeout
);
```

The commit timeout is applied to every `commitSync` call, so a slow broker cannot block the
consume loop long enough to trigger a rebalance storm. A partition blocked by a processing
failure can be released with `tuned.unblock(partition)` after the root cause is fixed.

### Full Example: Internal + External

```java
var internalTransports = new LocalQueueTransportsBuilder()
    .queueSize(1000)
    .build();

OutTransport kafkaOut = new KafkaOutTransport("localhost:9092", "events");

EventChannel internalChannel = new InternalEventChannel(
    List.of(internalTransports.publisher())
);
EventChannel externalChannel = new ExternalEventChannel(
    List.of(kafkaOut)
);

EventPublisher publisher = EventPublisherBuilder.create(internalChannel, externalChannel)
    .build();

InTransport kafkaIn = new KafkaInTransport("localhost:9092", "events", "my-group");

EventDispatcher dispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(registry)
    .transports(List.of(internalTransports.dispatcher(), kafkaIn))
    .build();

dispatcher.start(dispatcher::dispatch);
```

---

## 📤 Publisher

### EventPublisherBuilder

Fluent builder for creating publishers:

| Method | Description |
|--------|-------------|
| `create(...)` | Create builder with event channels (required) |
| `retryable()` | Enable retry with default settings (3 attempts, 100ms initial delay, 2.0 multiplier) |
| `retryable(max, delay, multiplier)` | Enable retry with custom settings |
| `withDecorator(fn)` | Add custom decorator to the publisher chain |
| `build()` | Build the publisher |
| `buildAndLog()` | Build the publisher and log the configuration |
| `loggable()` | Enable structured logging (JSON, 1024 char payload limit) |
| `loggable(maxPayloadLength)` | Enable structured logging with custom payload truncation |
| `loggable(maxPayloadLength, excludedEvents)` | Enable structured logging with event type exclusion |
| `loggable(maxPayloadLength, excludedEvents, logLevels)` | Enable structured logging with per-event log level suppression thresholds |

### Structured Logging

See [Main README — Structured Logging](../README.md#-structured-logging) for details.

### Retry Configuration

```java
EventPublisher publisher = EventPublisherBuilder.create(channel)
    .retryable(
        5,                        // max attempts
        Duration.ofMillis(200),   // initial delay
        2.0                       // exponential backoff multiplier
    )
    .build();
```

Retry attempts are classified. The default `DefaultRetryClassifier` does not retry
configuration/programmer errors (`EventPublisherConfigException`,
`IllegalArgumentException`, NPE), serialization failures or oversized records; supply a
custom `RetryClassifier` through the `RetryEventPublisher` constructor to change the policy.

---

## 📥 Dispatcher

### EventDispatcherBuilder

Fluent builder for creating dispatchers:

| Method | Description |
|--------|-------------|
| `executor(...)` | Configure ExecutorService (required) |
| `handlerRegistry(...)` | Handler registry (required) |
| `transports(...)` | List of incoming transports |
| `concurrencyLimit(n)` | Concurrency limiting via Semaphore |
| `overloadPolicy(BLOCK\|REJECT)` | Overload behavior when the limit is exhausted: `BLOCK` (default) blocks the transport poll loop (real backpressure, zero loss); `REJECT` never blocks the poller — a rejected event goes to durable retry (requires lifecycle tracking + a managed-lifecycle event). REJECT requires `concurrencyLimit(n)`; recommended for Kafka |
| `idempotent()` | Enable idempotency (deduplication by UID) |
| `idempotent(maxSize, ttl)` | Enable idempotency with custom settings |
| `withDecorator(fn)` | Add custom decorator |
| `build()` | Build the dispatcher |
| `buildAndLog()` | Build the dispatcher and log the configuration |
| `loggable()` | Enable structured logging (JSON, 1024 char payload limit) |
| `loggable(maxPayloadLength)` | Enable structured logging with custom payload truncation |
| `loggable(maxPayloadLength, excludedEvents)` | Enable structured logging with event type exclusion |
| `loggable(maxPayloadLength, excludedEvents, logLevels)` | Enable structured logging with per-event log level suppression thresholds |

### Structured Logging

See [Main README — Structured Logging](../README.md#-structured-logging) for details.

### Idempotent Dispatcher

```java
EventDispatcher idempotentDispatcher = EventDispatcherBuilder.create()
    .executor(Executors.newVirtualThreadPerTaskExecutor())
    .handlerRegistry(registry)
    .transports(List.of(inTransport))
    .idempotent(10000, Duration.ofMinutes(5))  // max 10000 entries, 5 min TTL
    .build();
```

---

## 📋 Handler Registry

### Annotation-Based Handler

```java
public class OrderEventHandler {

    @EventListener
    public void handleOrderCreated(OrderCreatedEvent event) {
        System.out.println("Order created: " + event.orderId());
    }

    @EventListener
    public void handleOrderCancelled(OrderCancelledEvent event) {
        System.out.println("Order cancelled: " + event.orderId());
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
```

### EventHandlerRegistryBuilder

| Method | Description |
|--------|-------------|
| `withAnnotationListeners()` | Enable discovery via `@EventListener` annotation |
| `withInterfaceListeners()` | Enable discovery via `EventSubscriber` interface |
| `withCustomRegistry(registry)` | Add a custom registry |
| `withDecorator(fn)` | Add a decorator |
| `build()` | Build the registry |
| `buildAndLog()` | Build the registry and log the configuration |

---

## 📦 Serialization

### EventSerializer

Serialization interface with magic byte prefix:
- `0x01` — JSON
- `0x02` — MessagePack

### Register Custom Serializer

```java
EventSerializerFactory.getInstance().register(new MyCustomSerializer());
```

Registration is atomic. A conflict with an existing name or code fails fast; use
`register(serializer, true)` to replace a built-in serializer deliberately. `getJson()`,
`getMsgPack()` and `getDefault()` throw `EventSerializationException` when the serializer
is not registered.

### Custom Serializer Example

```java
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
        byte[] data = serializeToProtobuf(event);
        return Bytes.concat(new byte[]{getCode()}, data);
    }

    @Override
    public <T extends Event> T deserialize(byte[] data, Class<T> eventType) {
        return deserializeFromProtobuf(
            Arrays.copyOfRange(data, 1, data.length), eventType
        );
    }
}
```

---

## 🔒 Security

### EventTypeRegistry

Security whitelist for allowed event classes:

```java
// Allow a package (default: io.github.vovten.eventflow.*)
EventTypeRegistry.allowPackage("com.example.events");

// Allow a specific class
EventTypeRegistry.allowClass(MyEvent.class);
```

---

## 🔌 Extension Points

### Custom Transport

```java
public class RabbitMQOutTransport implements OutTransport {

    private final Channel channel;
    private final String exchange;

    public RabbitMQOutTransport(Channel channel, String exchange) {
        this.channel = channel;
        this.exchange = exchange;
    }

    @Override
    public String name() {
        return "rabbitmq";
    }

    @Override
    public CompletableFuture<SendResult> send(Event event) {
        // RabbitMQ sending logic
        return CompletableFuture.completedFuture(
            SendResult.success("rabbitmq", exchange)
        );
    }
}
```

### Custom Channel

```java
public class RabbitMQEventChannel implements EventChannel {

    private final List<OutTransport> transports;

    public RabbitMQEventChannel(OutTransport transport) {
        this.transports = List.of(transport);
    }

    @Override
    public String name() {
        return "rabbitmq";
    }

    @Override
    public List<OutTransport> transports() {
        return transports;
    }

    @Override
    public CompletableFuture<SendResults> send(Event event) {
        var futures = transports.stream()
                .map(t -> t.send(event))
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(futures)
                .thenApply(v -> SendResults.success());
    }
}
```

---

## 📚 See Also

- [Event Flow Spring](../event-flow-spring/README.md) — Spring Boot auto-configuration with YAML
- [Main README](../README.md) — Project overview and architecture
