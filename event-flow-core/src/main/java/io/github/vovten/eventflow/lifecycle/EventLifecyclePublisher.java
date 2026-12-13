package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.ack.LifecycleAckEvent;
import io.github.vovten.eventflow.lifecycle.ack.PublishedWrite;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.PublishFailure;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.retry.RetryMetadata;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.util.DbExecutors;
import io.github.vovten.eventflow.util.EventUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.stream.Collectors;

/**
 * A decorator for {@link EventPublisher} that persists events to an {@link EventStore}
 * and manages their lifecycle status according to the event's {@link EventLifecycle} level.
 * <p>
 * Behaviour by lifecycle level:
 * <ul>
 *   <li>{@link EventLifecycle#NONE} — passes through without persistence</li>
 *   <li>{@link EventLifecycle#PERSISTED} — persists the event with
 *       {@link EventStatus#UNDEFINED} status, no further tracking</li>
 *   <li>{@link EventLifecycle#MANAGED} — persists with {@link EventStatus#NEW},
 *       tracks publication outcome ({@link EventStatus#PUBLISHED} / {@link EventStatus#FAILED})
 *       and publishes lifecycle ack events for end-to-end tracking</li>
 * </ul>
 * <p>
 * If configured with a {@code service} name, it enriches the event's
 * {@link Envelope} metadata with the service identity ({@code pubSrv})
 * so that acknowledgment events can be filtered by the originating service.
 * <p>
 * {@link LifecycleAckEvent} instances are passed through without persistence
 * (they are technical events used for lifecycle tracking, not business events).
 * <p>
 * A publish that reaches only some destinations is marked {@link EventStatus#FAILED}
 * with the failed destinations in the error details. No automatic retry is
 * scheduled, because it would duplicate delivery to the destinations that already
 * received the event; an operator decides how to recover.
 * <p>
 * Lifecycle-store updates after a publish complete are executed on a bounded
 * virtual-thread executor ({@link DbExecutors}), so transport completion
 * threads (Kafka producer callbacks, Netty event loops) are never blocked by a
 * synchronous JDBC update and the number of blocking database tasks is capped.
 * Spring wiring supplies a shared executor configured by
 * {@code event-flow.publisher.db-executor.parallelism}; other callers get the
 * default shared executor.
 * <p>
 * <b>Publish contract:</b> the future returned by {@link #publish(Event)}
 * carries the transport {@link SendResults}. Its completion also covers the
 * post-publish store-update callback: without batching the status transition
 * has been applied when the future completes; with an active write batcher the
 * write may only have been queued, so the stored status can still change after
 * completion. Do not assert on the stored status immediately after
 * {@code join()}; rely on lifecycle acknowledgments or read the store again
 * when the persisted state matters. If a transactional/outbox decorator wraps
 * this publisher, the future completes only after commit; do not call
 * {@code join()} inside that transaction.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public final class EventLifecyclePublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(EventLifecyclePublisher.class);

    private static final String PUBLISHER_SERVICE_KEY = "pubSrv";

    /**
     * Statuses from which a retry publish may reset the event to {@code NEW}.
     * Terminal statuses are intentionally excluded.
     */
    private static final Set<EventStatus> RETRY_RESET_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.FAILED);

    /**
     * A manual retry is an explicit operator override and may resurrect any
     * status, including {@code UNDEFINED}, {@code HANDLED} and {@code DEAD}.
     */
    private static final Set<EventStatus> MANUAL_RETRY_SOURCES =
            Set.of(EventStatus.values());

    /**
     * Statuses from which the result of the current publish may update the
     * event. A late publish result must not overwrite {@code ACCEPTED},
     * {@code HANDLED} or {@code DEAD}.
     */
    private static final Set<EventStatus> PUBLISH_RESULT_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.FAILED);

    private final String service;
    private final EventPublisher origin;
    private final EventStore eventStore;
    private final LifecycleResolver lifecycleResolver;
    private final LifecycleRepository lifecycleRepository;
    private final EventLifecyclePublisherOptions options;
    private final InsertStrategy insertStrategy;
    private final Executor storeUpdater;
    private final AckWriteBatcher publishResultBatcher;
    private final PublishFailureListener publishFailureListener;

    /**
     * Creates a new EventLifecyclePublisher with the standard lifecycle resolver.
     *
     * @param origin     the underlying publisher to delegate to
     * @param eventStore the event store for persistence
     * @param service    the service name for ack filtering, or null/empty to disable
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service) {
        this(origin, eventStore, service, LifecycleResolver.standard(), null, null);
    }

    /**
     * Creates a new EventLifecyclePublisher with the standard lifecycle resolver
     * and an explicit insert strategy.
     *
     * @param origin         the underlying publisher to delegate to
     * @param eventStore     the event store for persistence
     * @param service        the service name for ack filtering, or null/empty to disable
     * @param insertStrategy strategy used for the fresh-insert path
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   InsertStrategy insertStrategy) {
        this(origin, eventStore, service, LifecycleResolver.standard(), null, null, insertStrategy);
    }

    /**
     * Creates a new EventLifecyclePublisher with a custom lifecycle resolver.
     *
     * @param origin            the underlying publisher to delegate to
     * @param eventStore        the event store for persistence
     * @param service           the service name for ack filtering, or null/empty to disable
     * @param lifecycleResolver the lifecycle resolver strategy (must not be null)
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                    LifecycleResolver lifecycleResolver) {
        this(origin, eventStore, service, lifecycleResolver, null, null);
    }

    /**
     * Creates a new EventLifecyclePublisher with a custom lifecycle resolver
     * and an explicit insert strategy.
     *
     * @param origin            the underlying publisher to delegate to
     * @param eventStore        the event store for persistence
     * @param service           the service name for ack filtering, or null/empty to disable
     * @param lifecycleResolver the lifecycle resolver strategy (must not be null)
     * @param insertStrategy    strategy used for the fresh-insert path
     * @since 2.0.0
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                    LifecycleResolver lifecycleResolver, InsertStrategy insertStrategy) {
        this(origin, eventStore, service, lifecycleResolver, null, null, insertStrategy);
    }

    /**
     * Creates a retry-aware publisher with the standard lifecycle resolver.
     *
     * @param origin              the underlying publisher to delegate to
     * @param eventStore          the event store for persistence
     * @param service             the service name for ack filtering and retry ownership
     *                            (must not be blank)
     * @param lifecycleRepository transactional lifecycle facade for durable delivery retries
     * @param options             publisher retry options
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options) {
        this(origin, eventStore, service, LifecycleResolver.standard(), lifecycleRepository, options);
    }

    /**
     * Creates a retry-aware publisher with the standard lifecycle resolver and an
     * explicit insert strategy.
     *
     * @param origin              the underlying publisher to delegate to
     * @param eventStore          the event store for persistence
     * @param service             the service name for ack filtering and retry ownership
     *                            (must not be blank)
     * @param lifecycleRepository transactional lifecycle facade for durable delivery retries
     * @param options             publisher retry options
     * @param insertStrategy      strategy used for the fresh-insert path
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options,
                                   InsertStrategy insertStrategy) {
        this(origin, eventStore, service, LifecycleResolver.standard(), lifecycleRepository, options, insertStrategy);
    }

    /**
     * Creates a retry-aware publisher with a custom lifecycle resolver.
     *
     * @param origin              the underlying publisher to delegate to
     * @param eventStore          the event store for persistence
     * @param service             the service name for ack filtering and retry ownership
     *                            (must not be blank when retry routing is enabled)
     * @param lifecycleResolver   the lifecycle resolver strategy (must not be null)
     * @param lifecycleRepository transactional lifecycle facade, or null to disable durable retry routing
     * @param options             publisher retry options, or null to disable durable retry routing
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleResolver lifecycleResolver,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options) {
        this(origin, eventStore, service, lifecycleResolver, lifecycleRepository, options, InsertStrategy.AUTO);
    }

    /**
     * Creates a retry-aware publisher with a custom lifecycle resolver and an
     * explicit insert strategy.
     *
     * @param origin              the underlying publisher to delegate to
     * @param eventStore          the event store for persistence
     * @param service             the service name for ack filtering and retry ownership
     *                            (must not be blank when retry routing is enabled)
     * @param lifecycleResolver   the lifecycle resolver strategy (must not be null)
     * @param lifecycleRepository transactional lifecycle facade, or null to disable durable retry routing
     * @param options             publisher retry options, or null to disable durable retry routing
     * @param insertStrategy      strategy used for the fresh-insert path
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleResolver lifecycleResolver,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options,
                                   InsertStrategy insertStrategy) {
        this(origin, eventStore, service, lifecycleResolver, lifecycleRepository, options, insertStrategy,
                DbExecutors.executor("event-flow-store-updater"));
    }

    /**
     * Creates a retry-aware publisher with a custom lifecycle resolver, an
     * explicit insert strategy and a caller-supplied store-update executor.
     * <p>
     * The executor must run blocking store updates away from transport
     * completion threads. Spring wiring passes the shared publisher database
     * executor so the concurrency limit is configured by
     * {@code event-flow.publisher.db-executor.parallelism}.
     *
     * @param origin              the underlying publisher to delegate to
     * @param eventStore          the event store for persistence
     * @param service             the service name for ack filtering and retry ownership
     *                            (must not be blank when retry routing is enabled)
     * @param lifecycleResolver   the lifecycle resolver strategy (must not be null)
     * @param lifecycleRepository transactional lifecycle facade, or null to disable durable retry routing
     * @param options             publisher retry options, or null to disable durable retry routing
     * @param insertStrategy      strategy used for the fresh-insert path
     * @param storeUpdater        executor for blocking lifecycle-store updates (must not be null)
     * @since 2.0.0
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleResolver lifecycleResolver,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options,
                                   InsertStrategy insertStrategy,
                                   Executor storeUpdater) {
        this(origin, eventStore, service, lifecycleResolver, lifecycleRepository, options,
                insertStrategy, storeUpdater, null);
    }

    /**
     * Creates a retry-aware publisher that may batch post-publish status updates.
     * <p>
     * When {@code publishResultBatcher} is set, a successful publish submits a
     * {@link PublishedWrite} so the {@code UPDATE PUBLISHED} is coalesced with
     * acknowledgment transitions. When it is {@code null}, the update runs on
     * the store updater thread as before.
     *
     * @param origin               the underlying publisher to delegate to
     * @param eventStore           the event store for persistence
     * @param service              the service name for ack filtering and retry ownership
     *                             (must not be blank when retry routing is enabled)
     * @param lifecycleResolver    the lifecycle resolver strategy (must not be null)
     * @param lifecycleRepository  transactional lifecycle facade, or null to disable durable retry routing
     * @param options              publisher retry options, or null to disable durable retry routing
     * @param insertStrategy       strategy used for the fresh-insert path
     * @param storeUpdater         executor for blocking lifecycle-store updates (must not be null)
     * @param publishResultBatcher optional batcher for publish-result status updates
     * @since 2.0.0
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleResolver lifecycleResolver,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options,
                                   InsertStrategy insertStrategy,
                                   Executor storeUpdater,
                                   AckWriteBatcher publishResultBatcher) {
        this(origin, eventStore, service, lifecycleResolver, lifecycleRepository, options,
                insertStrategy, storeUpdater, publishResultBatcher, null);
    }

    /**
     * Creates a new EventLifecyclePublisher with a publish-failure listener.
     * <p>
     * The listener receives exactly one notification per failed publish attempt
     * (PERSISTED and MANAGED, including partial and retry publications);
     * {@code null} keeps the no-op behavior. See ADR-0005: the PERSISTED
     * lifecycle tracks no status after dispatch, so its failures surface here.
     *
     * @param origin                 the underlying publisher to delegate to
     * @param eventStore             the event store for persistence
     * @param service                the service name for ack filtering, or null/empty to disable
     * @param lifecycleResolver      the lifecycle resolver strategy (must not be null)
     * @param lifecycleRepository    transactional lifecycle facade, or null to disable durable retry routing
     * @param options                publisher retry options, or null to disable durable retry routing
     * @param insertStrategy         strategy used for the fresh-insert path
     * @param storeUpdater           executor for blocking lifecycle-store updates (must not be null)
     * @param publishResultBatcher   optional batcher for publish-result status updates
     * @param publishFailureListener optional publish-failure listener, or null for no-op
     * @since 2.0.0
     */
    public EventLifecyclePublisher(EventPublisher origin, EventStore eventStore, String service,
                                   LifecycleResolver lifecycleResolver,
                                   LifecycleRepository lifecycleRepository,
                                   EventLifecyclePublisherOptions options,
                                   InsertStrategy insertStrategy,
                                   Executor storeUpdater,
                                   AckWriteBatcher publishResultBatcher,
                                   PublishFailureListener publishFailureListener) {
        this.service = service;
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.lifecycleResolver = Objects.requireNonNull(lifecycleResolver, "lifecycleResolver must not be null");
        if ((lifecycleRepository == null) != (options == null)) {
            throw new IllegalArgumentException(
                    "lifecycleRepository and options must be either both set or both null");
        }
        if (lifecycleRepository != null && (service == null || service.isBlank())) {
            throw new IllegalArgumentException("service must not be blank when retry routing is enabled");
        }
        this.lifecycleRepository = lifecycleRepository;
        this.options = options;
        this.insertStrategy = Objects.requireNonNull(insertStrategy, "insertStrategy must not be null");
        this.storeUpdater = Objects.requireNonNull(storeUpdater, "storeUpdater must not be null");
        this.publishResultBatcher = publishResultBatcher;
        this.publishFailureListener = publishFailureListener;
    }

    /**
     * Publishes the event and persists its lifecycle state.
     * <p>
     * The returned future carries the transport result and completes after the
     * post-publish store-update callback. Without batching the status transition
     * has been applied by then; with an active write batcher the write may only
     * be queued and the stored status can still change. A publish that is not
     * eligible for retry completes with empty results and leaves the stored
     * status unchanged.
     *
     * @param event the event to publish
     * @return the delivery result; lifecycle updates may still be in flight when
     *         the future completes
     */
    @Override
    public CompletableFuture<SendResults> publish(Event event) {
        Objects.requireNonNull(event, "event must not be null");
        PersistDecision decision = persistPhase(event);
        return dispatchPhase(decision);
    }

    /**
     * Phase A: resolves lifecycle policy and persists durable intent when needed.
     * <p>
     * This phase is safe to call in the caller thread. In Spring transactional
     * outbox mode it runs inside the business transaction so the event row is
     * committed or rolled back atomically with business data.
     * <p>
     * This method performs no transport dispatch.
     *
     * @param event event to publish
     * @return decision describing what dispatch phase should do
     */
    public PersistDecision persistPhase(Event event) {
        Objects.requireNonNull(event, "event must not be null");

        if (shouldSkipPersistence(event)) {
            return new PersistDecision(event, DispatchKind.PLAIN);
        }

        Event enriched = enrichWithService(ensureEnvelope(event));
        UUID eventId = resolveEventId(enriched);
        EventLifecycle lifecycle = lifecycleResolver.resolve(event);

        if (lifecycle == EventLifecycle.PERSISTED) {
            persistNewOnly(eventId, enriched);
            return new PersistDecision(enriched, DispatchKind.PERSISTED);
        }

        if (!persistOrReset(eventId, enriched)) {
            log.debug("Skipping publish: event {} is not eligible for retry", eventId);
            return new PersistDecision(enriched, DispatchKind.NO_DISPATCH);
        }
        return new PersistDecision(enriched, DispatchKind.MANAGED);
    }

    /**
     * Phase B: dispatches an event according to a previous {@link #persistPhase(Event)} decision.
     * <p>
     * This phase performs no store operations before dispatch. Post-dispatch status updates
     * are applied asynchronously on the store updater executor.
     *
     * @param decision persistence-phase decision
     * @return delivery result future; lifecycle status updates may complete asynchronously
     */
    public CompletableFuture<SendResults> dispatchPhase(PersistDecision decision) {
        Objects.requireNonNull(decision, "decision must not be null");
        Event event = decision.dispatchEvent();
        return switch (decision.kind()) {
            case NO_DISPATCH -> CompletableFuture.completedFuture(SendResults.empty());
            case PLAIN -> origin.publish(event);
            case PERSISTED -> {
                UUID eventId = resolveEventId(event);
                String eventType = resolveEventType(event);
                int attempt = RetryMetadata.attempt(event);
                boolean schedulerInitiated = RetryMetadata.hasContext(event);
                yield origin.publish(event)
                        .whenCompleteAsync((result, error) -> {
                            runStoreUpdate(eventId, () -> completePersistedRetry(eventId));
                            firePublishFailure(EventLifecycle.PERSISTED, eventType, attempt,
                                    schedulerInitiated, result, error);
                        }, storeUpdater);
            }
            case MANAGED -> {
                UUID eventId = resolveEventId(event);
                String eventType = resolveEventType(event);
                int attempt = RetryMetadata.attempt(event);
                boolean schedulerInitiated = RetryMetadata.hasContext(event);
                yield origin.publish(event)
                        .whenCompleteAsync((result, error) ->
                                        runStoreUpdate(eventId, () ->
                                                updatePublishResult(eventId, eventType, attempt,
                                                        schedulerInitiated, result, error)),
                                storeUpdater);
            }
        };
    }

    /**
     * Runs a lifecycle-store update without letting its failure escape the
     * asynchronous completion stage.
     * <p>
     * The returned publish future describes transport delivery. A store failure
     * is logged but must not turn a successful delivery into an exceptional
     * future; the durable retry machinery or the watchdog handles the lifecycle
     * side later.
     *
     * @param eventId the event identifier used in the diagnostic
     * @param update  the store update action
     */
    private static void runStoreUpdate(UUID eventId, Runnable update) {
        try {
            update.run();
        } catch (RuntimeException e) {
            log.error("Failed to update lifecycle store for event {}", eventId, e);
        }
    }

    private boolean shouldSkipPersistence(Event event) {
        if (event instanceof LifecycleAckEvent) {
            log.trace("Skipping persistence for lifecycle ack event: {}", event);
            return true;
        }
        EventLifecycle lifecycle = lifecycleResolver.resolve(event);
        if (lifecycle == EventLifecycle.NONE) {
            log.trace("Skipping persistence for NONE lifecycle event: {}", event);
            return true;
        }
        return false;
    }

    /**
     * Wraps raw non-traceable events into an {@link Envelope} before persistence.
     * <p>
     * A raw event that is not {@link TraceableEvent} cannot receive a lifecycle ack
     * from {@link EventLifecycleDispatcher}; it would stay {@link EventStatus#PUBLISHED}
     * forever and be re-published by the retry scheduler in a storm. Wrapping gives
     * the delivery an envelope identity, enriched payload metadata and documented
     * wire format, matching the {@code prepare()}-path envelope flow.
     * <p>
     * Raw {@link TraceableEvent} instances and envelopes pass through unchanged:
     * they already carry stable identifiers and consume/produce acks correctly
     * (preserves the 1.3.x wire format for those events).
     *
     * @param event the event being published
     * @return an envelope, or the original event if no wrapping is needed
     */
    private Event ensureEnvelope(Event event) {
        if (event instanceof Envelope<?> || event instanceof TraceableEvent) {
            return event;
        }
        log.debug("Wrapping non-traceable raw event for lifecycle tracking: {}", event.getClass().getName());
        return Envelope.of(event);
    }

    private void persistNewOnly(UUID eventId, Event event) {
        if (shouldUseInsertOrIgnore()) {
            String eventType = resolveEventType(event);
            if (eventStore.saveOrIgnore(newStoredEvent(eventId, event, EventStatus.UNDEFINED))) {
                log.debug("Saved new event with UNDEFINED status: {} ({})", eventId, eventType);
            } else {
                log.trace("Event already persisted, skipping: {} ({})", eventId, eventType);
            }
            return;
        }
        Optional<StoredEvent> existing = eventStore.findById(eventId);
        if (existing.isPresent()) {
            log.trace("Event already persisted, skipping: {} ({})", eventId, resolveEventType(event));
            return;
        }
        String eventType = resolveEventType(event);
        eventStore.save(newStoredEvent(eventId, event, EventStatus.UNDEFINED));
        log.debug("Saved new event with UNDEFINED status: {} ({})", eventId, eventType);
    }

    private boolean persistOrReset(UUID eventId, Event event) {
        String eventType = resolveEventType(event);
        if (shouldUseInsertOrIgnore()) {
            if (eventStore.saveOrIgnore(newStoredEvent(eventId, event, EventStatus.NEW))) {
                log.debug("Saved new event to store: {} ({})", eventId, eventType);
                return true;
            }
            log.trace("Existing event detected via insert-or-ignore: {} ({})", eventId, eventType);
            return resetExisting(eventId, eventType);
        }
        Optional<StoredEvent> existing = eventStore.findById(eventId);
        if (existing.isPresent()) {
            return resetExisting(eventId, existing.get(), eventType);
        }
        eventStore.save(newStoredEvent(eventId, event, EventStatus.NEW));
        log.debug("Saved new event to store: {} ({})", eventId, eventType);
        return true;
    }

    /**
     * Applies the existing-row policy after an insert-or-ignore conflict.
     * <p>
     * The conflicting row must still be present; if it disappeared in the
     * meantime (for example, a concurrent cleanup), the reset is rejected so the
     * caller does not dispatch an event that has no durable row.
     *
     * @param eventId   event identifier
     * @param eventType event type for diagnostics
     * @return {@code true} if the existing row was reset to {@code NEW}
     */
    private boolean resetExisting(UUID eventId, String eventType) {
        Optional<StoredEvent> existing = eventStore.findById(eventId);
        if (existing.isEmpty()) {
            log.warn("Insert-or-ignore reported a conflict but event {} is no longer present", eventId);
            return false;
        }
        return resetExisting(eventId, existing.get(), eventType);
    }

    private boolean resetExisting(UUID eventId, StoredEvent existing, String eventType) {
        Set<EventStatus> allowedSources = existing.retry()
                ? MANUAL_RETRY_SOURCES
                : RETRY_RESET_SOURCES;
        boolean reset = eventStore.transitionStatus(
                eventId, allowedSources, EventStatus.NEW, null);
        if (!reset) {
            log.debug("Cannot reset event for retry: {} ({})", eventId, eventType);
        }
        return reset;
    }

    private boolean shouldUseInsertOrIgnore() {
        return insertStrategy == InsertStrategy.AUTO && eventStore.supportsInsertOrIgnore();
    }

    private StoredEvent newStoredEvent(UUID eventId, Event event, EventStatus status) {
        return StoredEvent.newEvent(eventId, resolveEventType(event), service,
                EventUtils.toJson(event), resolveChannels(event), resolveProcessId(event), status);
    }

    private void updatePublishResult(UUID eventId, String eventType, int attempt,
                                     boolean schedulerInitiated,
                                     SendResults result, Throwable error) {
        firePublishFailure(EventLifecycle.MANAGED, eventType, attempt, schedulerInitiated, result, error);
        if (error != null) {
            updatePublishFailed(eventId, schedulerInitiated,
                    error.getClass().getName(), error.getMessage());
            return;
        }
        if (result == null || result.isAllFailure()) {
            updatePublishFailed(eventId, schedulerInitiated, null,
                    result != null ? result.getSummary() : "null result");
            return;
        }
        if (result.isPartialSuccess()) {
            markPartiallyFailed(eventId, result);
            return;
        }
        if (options != null && !options.requireAcceptedAck()) {
            acceptAfterPublish(eventId, attempt);
        } else {
            markPublished(eventId, eventType, attempt);
        }
    }

    /**
     * Marks an event whose publish reached only some destinations as
     * {@link EventStatus#FAILED} and abandons its delivery retry.
     * <p>
     * A retry would duplicate delivery to the destinations that already received
     * the event, so it is never scheduled automatically. The failure details list
     * the destinations that missed the event so that an operator can decide how
     * to recover.
     *
     * @param eventId the event identifier
     * @param result  the partial publish result
     */
    private void markPartiallyFailed(UUID eventId, SendResults result) {
        String details = describePartialFailure(result);
        if (lifecycleRepository != null) {
            lifecycleRepository.onDeliveryAbandoned(eventId);
        }
        boolean applied = eventStore.transitionStatus(
                eventId, PUBLISH_RESULT_SOURCES, EventStatus.FAILED, details);
        if (applied) {
            log.error("Event delivered partially: {} — {} (no automatic retry; "
                    + "a manual retry may duplicate delivery)", eventId, details);
        } else {
            log.debug("Ignoring late partial publish result for event {}: "
                    + "status is already newer or terminal", eventId);
        }
    }

    private static String describePartialFailure(SendResults result) {
        String failed = result.getFailures().stream()
                .map(failure -> failure.destination() + ": " + failure.errorDetails())
                .collect(Collectors.joining("; "));
        return String.format("partial delivery: %d/%d succeeded; failed: %s",
                result.getSuccessfulCount(), result.getTotalCount(), failed);
    }

    private void markPublished(UUID eventId, String eventType, int attempt) {
        if (publishResultBatcher != null) {
            publishResultBatcher.submit(new PublishedWrite(eventId, eventType, attempt));
            log.debug("Event {} publish result queued for batched persistence ({})",
                    eventId, eventType);
            return;
        }
        boolean applied = eventStore.transitionStatus(
                eventId, PUBLISH_RESULT_SOURCES, EventStatus.PUBLISHED, null);
        if (applied) {
            log.debug("Event published successfully: {}", eventId);
        } else {
            log.debug("Ignoring late publish success for event {}: status is already newer or terminal", eventId);
        }
    }

    private void acceptAfterPublish(UUID eventId, int attempt) {
        if (lifecycleRepository != null) {
            lifecycleRepository.onAccepted(eventId, attempt);
            log.debug("Event {} treated as ACCEPTED after successful publish", eventId);
            return;
        }
        boolean applied = eventStore.transitionStatus(
                eventId, PUBLISH_RESULT_SOURCES, EventStatus.ACCEPTED, null);
        if (applied) {
            log.debug("Event published and accepted: {}", eventId);
        } else {
            log.debug("Ignoring late publish success for event {}: status is already newer or terminal", eventId);
        }
    }

    private void updatePublishFailed(UUID eventId, boolean schedulerInitiated,
                                     String errorType, String errorMessage) {
        if (lifecycleRepository != null && !schedulerInitiated) {
            Instant nextAttemptAt = Instant.now().plus(options.deliveryRetryDelay());
            lifecycleRepository.onPublishFailed(eventId, service, RetryReason.PUBLISH_FAILED,
                    nextAttemptAt, errorType, errorMessage);
            log.warn("Event publication failed: {} — {} (delivery retry scheduled)",
                    eventId, errorMessage);
            return;
        }
        boolean applied = eventStore.transitionStatus(
                eventId, PUBLISH_RESULT_SOURCES, EventStatus.FAILED, errorMessage);
        if (applied) {
            log.warn("Event publication failed: {} — {}", eventId, errorMessage);
        } else {
            log.debug("Ignoring late publish failure for event {}: status is already newer or terminal", eventId);
        }
    }

    private void completePersistedRetry(UUID eventId) {
        eventStore.updateStatus(eventId, EventStatus.UNDEFINED, null);
    }

    /**
     * Reports a failed publish attempt to the listener, if any. Called exactly once
     * per attempt: MANAGED dispatches funnel through {@code updatePublishResult},
     * PERSISTED dispatches through their completion callback. A throwing listener
     * is logged and swallowed — observability must never break the lifecycle flow.
     *
     * @param lifecycle          the lifecycle being dispatched
     * @param eventType          the resolved event type name
     * @param attempt            the retry attempt number (0 without retry context)
     * @param schedulerInitiated whether a retry scheduler triggered the attempt
     * @param result             the dispatch result, or null
     * @param error              the dispatch error, or null
     */
    private void firePublishFailure(EventLifecycle lifecycle, String eventType, int attempt,
                                    boolean schedulerInitiated, SendResults result, Throwable error) {
        if (publishFailureListener == null) {
            return;
        }
        PublishFailure.FailureReason reason = classifyFailure(result, error);
        if (reason == null) {
            return;
        }
        try {
            publishFailureListener.onPublishFailure(new PublishFailure(lifecycle, reason, service,
                    eventType, attempt, schedulerInitiated,
                    error != null ? error.getClass().getName() : null));
        } catch (RuntimeException e) {
            log.warn("PublishFailureListener failed for event type {}", eventType, e);
        }
    }

    /**
     * Classifies a dispatch outcome into a failure reason.
     *
     * @param result the dispatch result, or null
     * @param error  the dispatch error, or null
     * @return the failure reason, or {@code null} when the attempt succeeded
     */
    private static PublishFailure.FailureReason classifyFailure(SendResults result, Throwable error) {
        if (error != null) {
            return PublishFailure.FailureReason.EXCEPTION;
        }
        if (result == null) {
            return PublishFailure.FailureReason.NULL_RESULT;
        }
        if (result.isAllFailure()) {
            return PublishFailure.FailureReason.ALL_FAILURE;
        }
        if (result.isPartialSuccess()) {
            return PublishFailure.FailureReason.PARTIAL_FAILURE;
        }
        return null;
    }

    private Event enrichWithService(Event event) {
        if (StringUtils.isEmpty(service) || !(event instanceof Envelope<?> env)) {
            return event;
        }
        return env.withAdditionalMetadata(PUBLISHER_SERVICE_KEY, service);
    }

    /**
     * Resolves the channels to persist as local routing metadata for retry.
     * Only envelopes carry explicit channels, so plain events return null.
     *
     * @param event the event being persisted
     * @return comma-separated channel class names, or null if not applicable
     */
    private String resolveChannels(Event event) {
        if (event instanceof Envelope<?> envelope) {
            return String.join(",", envelope.channels().stream().map(Class::getName).toList());
        }
        return null;
    }

    private UUID resolveEventId(Event event) {
        if (event instanceof TraceableEvent traceable) {
            return traceable.eventId();
        }
        return UUID.randomUUID();
    }

    private UUID resolveProcessId(Event event) {
        if (event instanceof TraceableEvent traceable) {
            return traceable.processId();
        }
        return null;
    }

    private String resolveEventType(Event event) {
        if (event instanceof Envelope<?> envelope) {
            return envelope.payload().getClass().getSimpleName();
        }
        return event.getClass().getSimpleName();
    }

    /**
     * Outcome of the persistence phase.
     */
    public enum DispatchKind {
        /** Managed event is not eligible for retry/reset; dispatch must be skipped. */
        NO_DISPATCH,
        /** Lifecycle ack or NONE event: dispatch original event as-is, no persistence/hook. */
        PLAIN,
        /** PERSISTED event: dispatch enriched event and complete persisted retry state. */
        PERSISTED,
        /** MANAGED event: dispatch enriched event and apply publish-result status update. */
        MANAGED
    }

    /**
     * Insert strategy for the fresh-row path of the persistence phase.
     */
    public enum InsertStrategy {
        /** Use an atomic insert-or-ignore when the store supports it. */
        AUTO,
        /** Always check for an existing row before inserting (legacy path). */
        SELECT_FIRST;

        private static final String CONFIG_AUTO = "auto";
        private static final String CONFIG_SELECT_FIRST = "select-first";

        /**
         * Parses the {@code event-flow.publisher.lifecycle.store.insert-strategy} value.
         *
         * @param value configured value ({@code auto} or {@code select-first});
         *              null/blank is treated as {@code auto}
         * @return the parsed strategy
         * @throws IllegalArgumentException on an unknown value
         */
        public static InsertStrategy fromConfig(String value) {
            if (value == null || value.isBlank() || CONFIG_AUTO.equalsIgnoreCase(value)) {
                return AUTO;
            }
            if (CONFIG_SELECT_FIRST.equalsIgnoreCase(value)) {
                return SELECT_FIRST;
            }
            throw new IllegalArgumentException(
                    "Unknown insert strategy '" + value + "'; allowed values: auto, select-first");
        }
    }

    /**
     * Result of {@link #persistPhase(Event)}.
     *
     * @param dispatchEvent event to pass to dispatch phase
     * @param kind          dispatch strategy
     */
    public record PersistDecision(Event dispatchEvent, DispatchKind kind) {
        public PersistDecision {
            Objects.requireNonNull(dispatchEvent, "dispatchEvent must not be null");
            Objects.requireNonNull(kind, "kind must not be null");
        }
    }

}
