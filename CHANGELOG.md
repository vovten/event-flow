# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `event-flow.publisher.lifecycle.ack-db-batching.*` coalesces `SuccessAck`/`AcceptedAck` database writes into one transaction and one JDBC batch (`max-batch-size` 100, `flush-interval` 10 ms, bounded queue, sharded workers). Enabled by default; only wired for JDBC stores whose dialect returns reliable batch update counts (PostgreSQL/H2/SQL Server; MySQL stays per-item). Set `event-flow.publisher.lifecycle.ack-db-batching.enabled=false` to opt out. The same batcher also coalesces the post-publish `UPDATE PUBLISHED`, so a successful managed publish no longer performs a separate per-event status transaction. Stale acks are filtered inside the batch transaction using a batched retry-attempt prefetch instead of one `SELECT` per ack, and the accepted-write prefetch reads only `event_id, service`. A failed batch is rolled back and retried per item with the same stale check.
- `event-flow.publisher.db-executor.parallelism` configures the shared bounded virtual-thread executor used for blocking publisher-side database work (lifecycle-store updates and after-commit transactional/outbox dispatch). It replaces the previous implicit bound with an explicit, documented setting and defaults to `32`. The legacy `event-flow.db-executor.parallelism` system property remains as a fallback for core and non-Spring applications.
- Configurable default log level for structured event logging: `event-flow.publisher.logging.default-level` and `event-flow.dispatcher.logging.default-level` (default `INFO`), `defaultLogLevel(level)` on `EventDispatcherBuilder` and `SpringEventPublisherBuilder`, and a `defaultLevel` constructor parameter on `LoggingEventPublisher`/`LoggingEventDispatcher`. Combined semantics: `TRACE`/`DEBUG` emit successful outcomes at that level instead of `INFO` (visible only when the logger allows it), `INFO` keeps the natural outcome-based mapping, `WARN` suppresses successful outcomes, `ERROR` suppresses successful and partial outcomes. Warn and error outcomes are never downgraded below their natural level. Invalid values fail fast at startup.

### Changed

- Per-event `log-levels` values `DEBUG` and `TRACE` now emit successful outcomes at that level instead of `INFO`. Previously they behaved like `INFO` (no suppression, natural level). `ERROR` and `WARN` threshold behaviour is unchanged.
- The `PERSISTED` lifecycle publish-completion is now coalesced into the ack DB batcher as a `CompletedWrite`, joining the same JDBC batch and transaction as the acknowledgment transitions. Previously each completion ran its own transaction and WAL fsync on the store-updater executor, capping persisted-publish throughput well below the managed path. The event keeps its `UNDEFINED` status and the update stays unconditional (retry flag cleared, `error_details` reset, matched by `event_id` only), so there is no behavioural change — only the per-event commit disappears. Batching applies only when the ack batcher is wired (JDBC stores whose dialect returns reliable batch update counts); other stores keep the former direct per-event update.
- Internal: `EventLifecyclePublisher` was decomposed into single-responsibility collaborators (`EventIdentity`, `PreparedEvent`, `EventPreparer`, `EventRegistrar`, `PublishOutcome*`, `StatusWriter`, `DeliveryRetryCoordinator`, `StoreUpdateExecutor`, `EventLifecyclePublisherConfig`). The facade is down to ~114 lines excluding javadoc and the retained constructor shims. **No public API or behavioural change** — all 11 public constructors and `EventLifecyclePublisherOptions` are kept. See [`docs/plans/event-lifecycle-publisher-refactoring.md`](docs/plans/event-lifecycle-publisher-refactoring.md).
- **Breaking (source):** the event persistence types moved from `io.github.vovten.eventflow.lifecycle.store` to `io.github.vovten.eventflow.store`. The package was a dependency leaf (it imported nothing else from the library) and the `lifecycle` prefix implied coordination it never did. Affected types: `EventStore`, `InMemoryEventStore`, `StoredEvent`, `EventStatus`, `JdbcEventStore`, `SchemaInitializer`, `SchemaSupport`, `StatusTransition`, `StoredEventMapper`, `UuidType`, and the `store.db.dialect` family. Migration is a package rename plus import update — no signatures changed. The configuration keys (`event-flow.publisher.lifecycle.store.*`) are **unchanged**. A new ArchUnit guard pins `store` as a dependency leaf.
- **Breaking (source):** the persisted retry queue moved from `io.github.vovten.eventflow.lifecycle.retry.store` to `io.github.vovten.eventflow.retry.store`. The abstraction depends only on `retry` (the vocabulary) and `store` (schema/UUID helpers), both below `lifecycle`, so it belongs next to the vocabulary it persists rather than inside the scheduler package that drives it. Affected types: `EventRetryStore`, `RetryKey`, `RetryReason`, `RetryState`, `RetryTask`, and the `store.jdbc` family (`RetryTaskMapper`, `JdbcEventRetryStore`, `RetrySchemaInitializer`). No signatures changed. Note that the **schedulers stay in `lifecycle.retry`** — they depend on `publisher`, `transport` and `channel`, and `retry_stays_at_the_bottom` deliberately forbids those edges.
- **Breaking (source):** the structured-logging helpers moved from `io.github.vovten.eventflow.util` to `io.github.vovten.eventflow.logging`. Affected types: `EventLogUtils` (and its nested `Outcome`), `LogLevel`, `LogEventContext`, `JsonBuilder`. They form a closed cluster — the publisher and the dispatcher are their only consumers, and they depend on nothing but `event` — so they no longer sit in a catch-all package. `EventUtils`, `ResultAggregate`, `DbExecutors` and `BlockingTaskExecutor` remain in `util`. A new ArchUnit guard pins `logging` as a dependency leaf.

### Fixed

- Structured event logging can no longer fail a successful publish or dispatch. The log entry is built inside the `whenComplete` callback, where a thrown exception would have completed the caller's future exceptionally; logging errors are now caught and reported to stderr instead.
- A negative `max-payload-length` is rejected at startup instead of failing later with a `StringIndexOutOfBoundsException` on the first truncated payload.
- `log-levels` keys given as fully-qualified class names are now resolved with the thread context class loader, so application classes are found under Spring Boot DevTools restart class loaders and shared-library setups instead of being rejected as unknown at startup.
- Per-event `log-levels` now also match superclasses and implemented interfaces of the payload type, so a level configured for a base event type applies to its subclasses and proxied instances.
- `ManualRetryFlagBridge` no longer rolls back the event transition when the target retry row is already `IN_PROGRESS` on PostgreSQL. The bridge now checks for an existing row before inserting, so a duplicate-key error cannot abort the transaction that moves the event to `NEW`.
- Lifecycle acknowledgment publication failures (a full local queue, a transport error or an all-failure result) are now logged at `ERROR` with the original event id, ack type and concrete failure details. Previously a lost `SuccessAck` could leave an event `ACCEPTED` without any diagnostic.

## [2.0.0] - Unreleased

### ⚠ Breaking Changes

- **Package reorganization (refactor!)** — internal/public packages were reorganized for clarity. Update imports:
  - `io.github.vovten.eventflow.retry.*` → `io.github.vovten.eventflow.retry.policy.*` / `io.github.vovten.eventflow.retry.local.*`
  - `io.github.vovten.eventflow.lifecycle.*Ack*`, `AckHandler`, `AckHandlerOptions` → `io.github.vovten.eventflow.lifecycle.ack.*`
  - `io.github.vovten.eventflow.event.EventBuilder`, `io.github.vovten.eventflow.event.DefaultEventBuilder` → `io.github.vovten.eventflow.publisher.*` (the builder is created by `EventPublisher.prepare()`, so it belongs to the publishing stack)
  - `io.github.vovten.eventflow.lifecycle.EventLifecycle` → `io.github.vovten.eventflow.event.*` (the tracking level is part of the event contract: it is returned by `Event.lifecycle()` and declared on the `@Event` annotation)
  - Durable retry engine/store/repository classes moved under `io.github.vovten.eventflow.lifecycle.retry.*` (`store`, `repository`, `payload`, `repository.jdbc/memory`, `store.jdbc`)
  - Custom code compiling against old package names must update imports.
- **Spring property rename**: `event-flow.dispatcher.lifecycle.retry.*` → `event-flow.dispatcher.processing-retry.*`. The publisher-side durable execution remains under `event-flow.publisher.lifecycle.retry.delivery.*` / `.processing.*`.
- **Lifecycle ACK protocol expanded**: managed lifecycle now uses four ack types: `AcceptedAck`, `SuccessAck`, `FailureAck`, `NoHandlerAck` (all in `lifecycle.ack`). `AckHandler` routes all four. Integrations that pattern-match/deserialize only `SuccessAck`/`FailureAck` must handle `AcceptedAck` and `NoHandlerAck`.
- **ACK payload/schema changes**: `SuccessAck` and `FailureAck` carry `retryKind` and `attempt`; `FailureAck` additionally carries `retryable`, `failedHandlers`, `errorType`, `retryAfterMs`, `policyName`; `AcceptedAck` carries `attempt` and `maxProcessingMs`. The deprecated backward-compatibility constructors of `SuccessAck`/`FailureAck` (which defaulted to `retryKind = PROCESSING`, `attempt = 1`) were removed — use the canonical constructors so the retry context is always explicit.
- **Event status model expanded**: `EventStatus.ACCEPTED` and `EventStatus.DEAD` added. Storage/status consumers must handle new status codes/transitions.
- **SPI/API extensions** (source-compatible for most users, breaking for implementers): `EventStore` adds conditional transition/manual-retry/ID-deletion/query methods with defaults; `EventDispatcher` adds `maxProcessingMs(Event)` default and `start(AsyncEventConsumer)`; `EventHandler` adds `resolvedRetryPolicy()` default; `EventHandlerRegistry` adds `retryPolicyFor(EventHandler)` and `knownEventTypes()` defaults. Custom implementations should review new contracts.
- **Retry policy rename**: processing policy budget attribute renamed from `maxRetries` to `totalRetries` (config/code naming aligned).
- **Envelope factory overloads removed**: `Envelope.of(UUID, T)`, `Envelope.of(UUID, UUID, T)` and `Envelope.of(T, UUID)` are gone — positional UUID arguments were ambiguous (a `UUID` payload could not be told apart from `eventId`/`processId`). Use `Envelope.builder(payload)` for explicit technical metadata; `Envelope.of(payload)` and `Envelope.of(payload, Class...)` remain.
- **Transactional publishers moved to core**: `TransactionalEventPublisher`, `OutboxTransactionalEventPublisher` and `PublisherExceptions` moved from `event-flow-spring` to `event-flow-core` under the same package names (`io.github.vovten.eventflow.publisher`) — imports are unchanged. The publishers no longer call Spring's `TransactionSynchronizationManager` directly: their constructors now require the framework-neutral `TransactionSupport` SPI (`io.github.vovten.eventflow.publisher.transaction.TransactionSupport`), and the old constructors are removed (deliberately without a `TransactionSupport.none()` default — it would silently stop deferring publication). Spring wiring through `SpringEventPublisherBuilder` is unaffected (`SpringTransactionSupport` is passed automatically); direct users provide an adapter for their transaction model. Outbox correctness still requires a transaction-aware `DataSource`.

### Removed

- `Event.asJson()` — removed in favor of `toString()`/`EventUtils.toJson(...)`.
- `AbstractTraceableEvent` — removed; extend nothing (implement `TraceableEvent`) or, preferably, wrap POJO/record payloads in `Envelope`.
- `EventRetryScheduler` — removed; use `DeliveryRetryScheduler` and `ProcessingRetryScheduler`.
- `BroadcastKafkaOutTransportFactory(EventSerializerFactory)` — removed; use the two-argument constructor with a `BeanFactory`.
- `SuccessAck`/`FailureAck` backward-compatibility constructors without retry metadata — use the canonical record constructors.
- `HandlerResult(boolean, String, Throwable, String)` and `EventListenerRegistry.MethodInvokingEventHandler(Object, Method)` — unused compatibility constructors removed.
- `StoredEvent.isReadyForRetry(Duration)` — removed together with the legacy scheduler; durable backoff is computed by the retry store.
- `EventStore.recordRetryFailure(UUID, String)` — removed from the SPI together with its JDBC/in-memory/dialect/mapper implementations; it was only used by the legacy scheduler.
- Dead API removed: `EventDispatcherException`, `LocalQueueProvider` (local-queue transports take a `BlockingDeque` directly), `EventPublisherBuilder.isLifecycleAware()`, `DbExecutors.parallelismLimit()`, `EventSerializerFactory.getDefault()` (use `getJson()`), `EventTypeRegistry.getAllowedClasses()`, `SpringEventListenerRegistry.getScanPackage()`, `HandlerResults.hasOnlyPermanentFailures()` and `ResolvedRetryPolicy.hasRetries()`.
- Built-in `SqlDialect` implementations and `RetryTaskMapper` are now package-private implementation details; use `SqlDialect.forDialect(DatabaseDialect)` to obtain a dialect.
- `EventBuilder.withChannel(Class)` — removed: the singular form duplicated `withChannels(Class)`; use `withChannels(channel)` instead.

### Migration from 1.3.x

1. **Bump dependency** to `2.0.0`.
2. **Update imports** moved by the package reorganization (see Breaking Changes). A simple IDE "Optimize Imports"/text replace for old package prefixes is usually enough. Replace removed APIs listed under [Removed](#removed): `Event.asJson()`, `AbstractTraceableEvent`, `EventRetryScheduler`, the single-argument `BroadcastKafkaOutTransportFactory` constructor and the legacy ack constructors.
3. **Rename config**: `event-flow.dispatcher.lifecycle.retry.*` → `event-flow.dispatcher.processing-retry.*`.
4. **Review ACK integrations**: if you consume lifecycle acks externally, handle `AcceptedAck` and `NoHandlerAck`; persist/deserialize new ack fields (`retryKind`, `attempt`, etc.).
5. **Review custom SPI implementations**: `EventStore`, `EventDispatcher`, `EventHandler`, `EventHandlerRegistry` gained default methods; verify behavior, especially if you rely on status transitions or dispatch start contracts.
6. **DB schema**: no mandatory data migration for the new `ACCEPTED`/`DEAD` status codes; only status comments changed. The durable retry feature adds `event_retry` table DDL when schema initialization is enabled.

### Added

- `@EventListener` now infers the payload type from an `Envelope<T>` parameter signature, so `@EventListener public void handle(Envelope<OrderShipped> event)` registers for `OrderShipped` without repeating the type in the annotation. An explicit annotation value still takes precedence; raw/wildcard envelopes without an explicit value fail fast with a clear message.
- Kafka partition keys via `EventKeyResolver`: the record key can now be resolved from the event's `processId`, event type, `Envelope` metadata, or a custom resolver. This lets all events of the same process/saga or type land in the same Kafka partition (ordering guarantee). The default `none` strategy preserves the previous round-robin behavior. Spring auto-configuration exposes the `key` transport option (`none`, `process-id`, `event-type`, `metadata:<name>`, `bean:<beanName>`).
- `AcceptedAck`: a consumer-side delivery confirmation published before handler execution. Together with `SuccessAck` / `FailureAck` it separates "was the event delivered?" from "was the event processed?".
- `NoHandlerAck`: published when a managed event is received but no listener is resolved. The event moves to the terminal `DEAD` status instead of being treated as successfully handled.
- `EventStatus.ACCEPTED` and `EventStatus.DEAD`: explicit delivery-confirmed and terminal dead-letter states. No schema migration is required; only status comments change.
- `EventStore.transitionStatus(...)`: conditional status updates that reject stale or out-of-order acknowledgments instead of overwriting a newer state.
- Named `@RetryPolicy` processing policies. The `name` attribute is required; a method-level declaration declares and binds the policy, a type-level declaration makes it reusable through `@EventListener(retryPolicy = "...")`. `EventSubscriber.retryPolicy()` supports programmatic subscribers.
- Local processing retry loop in `UnifiedEventDispatcher`: `totalRetries` is the total budget, `localMaxRetries` controls how many retries run in-process, `localMaxRetries = 0` means durable-only, and `localMaxRetries = totalRetries` means local-only. Processing retries are opt-in; the shipped policy uses 3 local retries followed by 12 durable retries, spanning at least 40 minutes. Retries are asynchronous, jittered and bounded by a global local-attempt cap.
- Renamed the processing-policy retry budget attribute from `maxRetries` to `totalRetries` for consistency with `total-retries`.
- Configurable processing policy via `event-flow.dispatcher.processing-retry.*`: the top-level settings are the default policy, named overrides are supported, and `total-retries` / `local-max-retries` split the budget between the local and durable layers. The publisher-side durable execution is configured independently via `event-flow.publisher.lifecycle.retry.processing.*`.
- `FailureAck.retryAfterMs` and `FailureAck.policyName`, plus `AcceptedAck.maxProcessingMs`, carry the listener's retry decision to the publisher.
- `HandlerResult` / `HandlerResults` now expose `failureKind`, `retryable`, `attempts`, `policyName` and `retryAfterMs`.
- Durable retry storage: the `event_retry` table (keyed by `event_id`, `retry_kind`) and the `EventRetryStore` SPI with JDBC and in-memory implementations. The table is created automatically when schema initialization is enabled.
- Transactional `LifecycleRepository`: coordinated `event_store` + `event_retry` writes with rollback on either side (`JdbcLifecycleRepository`, `InMemoryLifecycleRepository`).
- `DeliveryRetryScheduler` and `ProcessingRetryScheduler`: durable retries with lease-based claims, attempt counters, exponential backoff, jitter and hard caps. A shared `RetrySchedulerSupport` groups both retry kinds by `eventId` so an event is re-published once per cycle.
- Configurable durable backoff for both retry domains: `event-flow.publisher.lifecycle.retry.delivery.multiplier` / `.jitter` / `.max-retry-delay` and `event-flow.publisher.lifecycle.retry.processing.multiplier` / `.jitter` (all default to `2.0` / `0.5` / `10m`). Delivery retries now reschedule with exponential backoff (`retry-delay × multiplier^(attempt-1)`, capped by `max-retry-delay`) and jitter instead of re-publishing on every scheduler cycle; durable processing retries honour the configured multiplier and jitter instead of a fixed delay.
- `RetryWatchdog`: creates `DELIVERY` rows for stale `PUBLISHED` events and `PROCESSING` rows for stale `ACCEPTED` events. Created rows are seeded at attempt `1` and the stale-event scan filters by service in the database (`EventStore.findByStatusesAndService`), so events of other services cannot consume the batch. The watchdog never reschedules an existing row: a `PENDING` row keeps its scheduled backoff delay, `IN_PROGRESS` / `DEAD` rows are left as is.
- Retry-aware `AckHandler`: routes all four acks through `LifecycleRepository`, applies stale-ack guards by `retryKind` and `attempt`, persists `retryAfterMs`/`policyName`, and supports delivery-only mode.
- Retry-aware `EventLifecyclePublisher`: creates a `DELIVERY` retry row on publish failure, supports `require-accepted-ack = false` (publish success equals `ACCEPTED`), and never rolls back terminal statuses.
- Spring properties split by ownership: publisher-side `event-flow.publisher.lifecycle.retry.delivery.*` / `.processing.*` (shared interval, ack-timeout, batch-size, table) and dispatcher-side `event-flow.dispatcher.processing-retry.*` (processing policy). The publisher no longer reads the dispatcher policy; it enforces its own `processing.max-attempts` safety cap.
- Manual resurrection of `DEAD` events via `markForRetry(eventId)`, which resets the retry row to `PENDING` and the event to `NEW` atomically.
- `ManualRetryFlagBridge`: bridges the legacy `UPDATE event_store SET retry = TRUE` trigger into the two-domain durable retry model. Flagged events move to `NEW` without consuming `retry_count`, and a `PENDING` `event_retry` row is created or revived with `attempt = 1`; `IN_PROGRESS` rows are skipped. Auto-configured when a retry domain is enabled, with `event-flow.publisher.lifecycle.retry.manual-flag.*` settings (`enabled`, `interval`, `batch-size`, falling back to the shared retry settings).
- `EventStore.findManualRetryFlagged(service, batchSize)` and `LifecycleRepository.ensureManualRetryFromFlag(...)` for custom integrations.
- Retry-aware cleanup: events with `PENDING`/`IN_PROGRESS` retry rows are never deleted, and dead-lettered events use a separate `dead-letter-max-age` retention.
- `RetryClassifier` extension point and `DefaultRetryClassifier`: deterministic publish failures (configuration/programmer errors, serialization failures and oversized records) no longer spend the retry budget.
- `payloadRetryThreshold` for unreadable-payload retries in the delivery and processing schedulers (default `3`): a transient deserialization failure is rescheduled, a permanently malformed payload is dead-lettered.
- Incoming Kafka: configurable `commit-timeout` (default `5s`), `max-in-flight-records-per-partition` (default `5000`) and `max-buffered-records-per-partition` (default `10000`).
- `event-flow.serialization.overwrite-builtins` (default `false`) for deliberately replacing a built-in serializer; conflicts fail fast at startup.
- Partial publish handling: an event delivered to only some destinations becomes `FAILED` with the failed destinations in `errorDetails`, and `LifecycleRepository.onDeliveryAbandoned` clears its delivery retry without scheduling another attempt.
- `Envelope.builder(payload)`: fluent builder for envelope technical metadata (`eventId`, `processId`, `occurredAt`, `metadata`, `channels`); unset values default exactly like `Envelope.of(payload)`.
- `event-flow.publisher.channel-validation` (`off`/`warn`/`fail`, default `warn`): startup validation that every event type known to the handler registry declares channels with configured channel beans. `@Event`-annotated types are read reflectively without instantiation; non-instantiable types are skipped with a debug log; missing channels fail fast in `fail` mode. Powered by the new `EventHandlerRegistry.knownEventTypes()` SPI default (empty set for custom registries).
- `event-flow.publisher.outbox-mode` (`immediate`/`polling`, default `immediate`): `polling` outbox mode persists lifecycle intent in the business transaction and leaves delivery entirely to the relay (watchdog + delivery retry) — no transaction adapter required, so outbox works on any stack. Backed by core `PersistOnlyEventPublisher`/`OutboxMode`: publish futures in polling mode complete with the fact of persistence — before commit and before delivery. `polling` fails fast without `lifecycle.enabled` + `retry.delivery.enabled`; degraded outbox configurations (outbox without lifecycle, crash-window insurance off) log warnings instead of failing (defaults must not break startup). In polling mode the retry schedulers receive a dedicated `dispatchEventPublisher` bean — the application-facing publisher is persist-only and must never re-persist relayed events.
- Core-builder outbox convenience: `EventPublisherBuilder.transactional(TransactionSupport)` and `EventPublisherBuilder.outboxMode(POLLING|IMMEDIATE)` let non-Spring stacks compose the same outbox decoration — `transactional(support)` implies IMMEDIATE, `outboxMode(POLLING)` needs no adapter, both require lifecycle-aware configuration and fail fast otherwise. `outboxDeferredExecutor(Executor)` optionally bounds the IMMEDIATE after-commit dispatch work (it performs blocking lifecycle-store updates — keep it near the JDBC pool size; default: a shared `DbExecutors` executor). Spring auto-configuration remains property-driven; the two APIs must not be mixed on one builder.
- Publish-failure observability (ADR-0005): core `PublishFailureListener`/`PublishFailure` hook — `EventLifecyclePublisher` reports every failed publish attempt (PERSISTED and MANAGED, including partial and retry publications, exactly once per attempt; a throwing listener is logged and swallowed); `EventPublisherBuilder.publishFailureListener(...)` wires it for non-Spring stacks. Spring auto-configuration registers `MicrometerPublishFailureListener` (counter `eventflow.publish.failures`, tags `lifecycle`/`reason`/`service`/`retry` — no unbounded tags) when Micrometer is on the classpath (`io.micrometer:micrometer-core` is now an optional dependency; the listener is a no-op without a `MeterRegistry`).

### Changed

- `EventLifecycleDispatcher` now publishes `AcceptedAck` before handler execution and `SuccessAck` / `FailureAck` / `NoHandlerAck` afterwards.
- `AckHandler` handles all four lifecycle acks through conditional transitions. Late acks cannot roll back `HANDLED` or `DEAD`, and a late `AcceptedAck` after a processing failure keeps `FAILED`.
- Lifecycle ack events (`AcceptedAck`, `NoHandlerAck`, `SuccessAck`, `FailureAck`) are excluded from structured logs by default.
- `SuccessAck` and `FailureAck` carry `retryKind` and `attempt`, identifying the retry context of the dispatch that produced the ack.
- `UnifiedEventDispatcher` retries only the failing handler locally; other handlers of the same event are not re-run.
- `ListenerRetryPolicyResolver` centralizes policy declaration, named-reference resolution, default-policy fallback and fail-fast validation. `SpringEventListenerRegistry` performs a two-phase policy scan so cross-bean references work.
- `EventDispatcherBuilder` exposes `retryDelayScheduler(...)` and `localRetryCap(...)`.
- `AckHandler` now defaults to the legacy status-only constructor when no `LifecycleRepository` bean is present, preserving backward compatibility.
- The legacy `EventRetryScheduler` is no longer auto-configured; the two-domain durable schedulers replace it.
- `EventCleanupScheduler` accepts an optional `EventRetryStore` and honours dead-letter retention; the legacy constructor is retained.
- SQL Server timestamps use `DATETIME2`, which carries no zone. The JDBC driver converts `Instant` values with the JVM default zone, so a JVM/database session zone mismatch shifts `created_at` and `updated_at` silently. Keep both zones identical (UTC is recommended).
- `EventSerializerFactory` publishes an immutable registry snapshot, so concurrent registrations are atomic; `getJson()`, `getMsgPack()` and `getDefault()` fail fast on an empty factory instead of returning `null`.
- Schema initialization resolves indexes in the table's own schema and ensures missing indexes when the table already exists, including the concurrent/recovery path.
- `BroadcastKafkaOutTransport` drops the cached partition metadata after a failed broadcast, so a recreated topic is re-read before the TTL expires.
- The legacy `EventRetryScheduler` skips events already owned by `event_retry`, preventing a double retry when both mechanisms are wired.
- `EventPublisher.publish` documents that lifecycle-store updates are applied asynchronously after the delivery future completes.
- `EventMetadataResolver` is now scoped to instance-level resolution only (channels and lifecycle). Type-level inspection that needs reflection and may instantiate a probe object — `resolveChannelsForType`, `hasConflict`, `describeConflict` — moved to the new `EventTypeIntrospection`, so the publish path stays free of reflection and each class owns a single decision. `EventTypeIntrospection` is source-compatible with the old call sites (same method names and signatures), but the declaring class changed: code calling `EventMetadataResolver.hasConflict(...)` must import `EventTypeIntrospection` instead.
- `LifecycleResolver.standard()` no longer special-cases `Envelope`: it delegates directly to `EventMetadataResolver.resolveLifecycle`. The branch was redundant — `Envelope.lifecycle()` already unwraps the payload and applies the same order — and removing it leaves one lifecycle policy instead of two parallel implementations. Behaviour is unchanged for both `Envelope` and plain `Event` inputs.

### Fixed

- Retry-row claims now use compare-and-set (`EventRetryStore.claimNextAttempt`) instead of a blind upsert, eliminating the race where a completed retry row was resurrected and an already accepted event was re-published.
- The two retry domains no longer re-publish the same event concurrently: `DeliveryRetryScheduler` defers while a `PROCESSING` row is active, and `ProcessingRetryScheduler` now mirrors this by deferring while a `DELIVERY` row is in flight (previously only the delivery side deferred, so two due rows could produce two concurrent dispatches).
- A retry row whose dead-letter transition cannot be applied (event status outside the transition sources) is forced to `DEAD` in the retry store instead of looping forever on every `ack-timeout` cycle.
- Watchdog-created retry rows are seeded at attempt `1` (the first attempt of their own domain) instead of inheriting the cross-domain legacy `retry_count`, which could dead-letter an event without a single delivery attempt.
- `IdempotentEventDispatcher` now shares the in-flight outcome with duplicate deliveries: a duplicate completes with the original future instead of an immediate synthetic success, so the transport no longer commits the offset while the original processing is still running.
- `EventLifecycleDispatcher` no longer publishes `SuccessAck` for a skipped duplicate; the in-flight original owns the final ack.
- The watchdog no longer pulls a pending retry row's scheduled time forward to `now`, preserving the backoff delay computed from a consumer's `FailureAck.retryAfterMs`.
- `IdempotentEventDispatcher` now invalidates its cache on any handler failure, not only when all handlers fail. A partial failure is therefore eligible for a processing retry instead of being dropped as a duplicate.
- `EventStatus` status comments in all SQL dialects and `SchemaInitializer` now document the new `A` and `D` codes.
- Retry rows now persist the publish error type and message instead of dropping them.
- Delivery attempt numbers now count from the first publish, so stale acks from the original attempt cannot clear a newer delivery retry.
- `DeliveryRetryOptions` rejects a `maxRetryDelay` shorter than `retryDelay`; `EventCleanupScheduler` rejects unsafe retention settings (`max-age` / `dead-letter-max-age` must be positive, `dead-letter-max-age` must exceed `max-age`).
- Acks for unknown or terminal events are ignored (logged at info/debug) instead of failing; a duplicate manual `markForRetry` reset is rejected and reported.
- Cleanup now also deletes terminal events whose retry rows are already `DEAD`, so dead-lettered events no longer block retention.
- `TransactionalEventPublisher` returns a failed future when the transaction is active but synchronization is unavailable, instead of throwing from `publish()`; synchronous, asynchronous and rollback failures are reported as `EventPublisherException`.
- `AbstractEventChannel` converts a synchronous transport throw or a `null` future into a failed `SendResult` instead of leaking the exception to the caller.
- `AckHandler` no longer masks `NoSuchElementException` from the store as an "unknown event"; real store failures are logged at ERROR.
- `DefaultEventBuilder.withMetadata(Map)` validates a snapshot of the caller's map, closing a validation/copy race.
- `JsonBuilder` rejects a null field name instead of emitting an empty key.
- `EventLifecycleDispatcher` keeps the root cause in the error-chain message when the cause chain is truncated.
- A lifecycle-store update failure is logged without failing an otherwise successful publish future.
- `ResolvedRetryPolicy` rejects a non-positive `initialDelay`, so a zero-delay policy fails fast at startup.
- `KafkaOffsetCommitter` bounds every `commitSync` call by the configured commit timeout; a timed-out commit is retried on the next loop iteration.
- `EventCleanupScheduler` paginates terminal-event deletion by the `(updated_at, event_id)` keyset cursor (`EventStore.findByStatusesAfterCursor`, DEF-31): fully blocked batches no longer starve the deletable events behind them (head-of-line blocking), tied `updated_at` values are tie-broken by `event_id` in the same unsigned byte order in `JdbcEventStore` and `InMemoryEventStore` (no skipped or duplicated events across pages; the signed `UUID.compareTo` divergence is gone), and a single cycle is bounded by a per-cycle scan limit. UUID tie-break order is verified on H2 (native UUID byte order); MySQL/MSSQL/Oracle rely on the big-endian `BINARY(16)`/`RAW(16)` encoding and PostgreSQL on native UUID byte order. Custom `EventStore` implementations that do not override `findByStatusesAfterCursor` fall back to the pre-2.0.0 non-paginated scan (with a warning log).

## [1.3.1] - 2026-10-19

### Changed

- Upgrade `zstd-jni` (transitive via `kafka-clients`) from 1.5.6-4 to 1.5.7-24 to fix native-memory vulnerabilities: out-of-bounds reads, use-after-free, and missing bounds checks in dictionary and stream APIs (CVE-2026-87795, CVE-2026-87823, CVE-2026-87824, CVE-2026-87825, CVE-2026-87877, CVE-2026-89045, CVE-2026-89046, CVE-2026-90560, CVE-2026-90852)

## [1.3.0] - 2026-08-12

### Added

- Local routing metadata: explicit envelope channels are now persisted in the `channels` column of the event store, so a retry republishes the event on the originally requested channels even when the consumer does not know the envelope's channel contract. The wire format of the envelope is unchanged.
- Dialect-aware BOOLEAN column DDL for Oracle and SQL Server: the schema initializer now emits `BOOLEAN` columns via the dialect layer instead of hard-coded `BIT`/`NUMBER` types, so `is_manual`-style flags are created correctly on every supported database.

### Changed

- New installations get the `channels` column automatically from the DDL scripts. Existing installations must migrate the event store table manually:

```sql
-- PostgreSQL / H2 / MySQL
ALTER TABLE event_store ADD COLUMN channels TEXT NULL;

-- Oracle
ALTER TABLE event_store ADD (channels CLOB NULL);

-- SQL Server
ALTER TABLE event_store ADD channels NVARCHAR(MAX) NULL;
```

- Log-levels config now accepts fully-qualified class names as keys (e.g. `io.example.HeartbeatEvent`) in addition to simple class names, and entries with unknown/invalid keys are rejected at startup with `IllegalArgumentException` instead of failing silently at runtime.

### Fixed

- `Envelope` now rejects another `Envelope` as payload, preventing double-wrapping
- `EventRetryScheduler` now requires a service name so retries are limited to events owned by the current service
- Manual retries no longer increment the retry count: the counter reflects only automatic retry attempts, so operator-initiated retries do not consume the `maxRetries` budget or inflate the exponential backoff
- Manual retries now bypass the updated-at cutoff: an event explicitly marked for retry is retried even when it has been recently updated, so operators can force re-delivery without waiting for the staleness window
- Stored timestamps are now read in UTC: previously `StoredEvent` instants could be shifted by the local timezone, which distorted retry/cleanup age calculations
- Spring: lifecycle persistence is deferred until after transaction commit, so the event store is not written when the surrounding transaction rolls back
- Spring: the publication future now completes exceptionally on transaction rollback instead of succeeding silently while no event was actually published

## [1.2.3] - 2026-08-06

### Fixed

- `Envelope.channels()` now honors the `channels()` override when the payload implements the `Event` interface and has no `@Event` annotation; previously the payload's channel list was silently lost and the event fell back to the internal channel

## [1.2.2] - 2026-08-04

### Changed

- Upgrade Jackson to 2.22.1 (`jackson-bom` 2.18.2 → 2.22.1) to fix known vulnerabilities in `jackson-databind` (CVE-2026-54512–54518, CVE-2026-59888, CVE-2026-59889)

## [1.2.1] - 2026-08-02

### Changed

- Upgrade Spring Boot from 3.5.14 to 3.5.16
- Upgrade `commons-lang3` from 3.18.0 to 3.20.0
- Upgrade `jackson-dataformat-msgpack` from 0.9.11 to 0.9.12

## [1.2.0] - 2026-07-12

### Added

- Lifecycle tracking with persistent storage, status tracking, and acknowledgment-based monitoring
- `EventLifecyclePublisher` and `EventLifecycleDispatcher` for end-to-end event tracking
- `EventStore` interface with `JdbcEventStore` (PostgreSQL, H2, MySQL) and `InMemoryEventStore`
- Automatic retry of failed events with exponential backoff
- Cleanup scheduler for old terminal events
- Per-event log level overrides in structured logging
- Manual retry mechanism via `markForRetry()`
- Cross-database DDL scripts and dialect support

## [1.1.0] - 2025-01-01

### Added

- Initial stable release with core event-driven architecture
- `EventPublisher` and `EventDispatcher` with builder pattern
- Structured logging, retry mechanism, transports, serialization
- Spring Boot auto-configuration and transactional publishing

[2.0.0]: https://github.com/vovten/event-flow/compare/v1.3.1...HEAD
[1.3.1]: https://github.com/vovten/event-flow/compare/v1.3.0...v1.3.1
[1.3.0]: https://github.com/vovten/event-flow/compare/v1.2.3...v1.3.0
[1.2.3]: https://github.com/vovten/event-flow/compare/v1.2.2...v1.2.3
[1.2.2]: https://github.com/vovten/event-flow/compare/v1.2.1...v1.2.2
[1.2.1]: https://github.com/vovten/event-flow/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/vovten/event-flow/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/vovten/event-flow/releases/tag/v1.1.0
