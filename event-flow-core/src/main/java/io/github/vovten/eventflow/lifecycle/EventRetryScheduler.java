package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.retry.DeliveryRetryScheduler;
import io.github.vovten.eventflow.lifecycle.retry.ProcessingRetryScheduler;
import io.github.vovten.eventflow.lifecycle.retry.payload.PayloadFailure;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.util.EventUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Scheduled retry mechanism for failed, stuck, and orphaned events in the {@link EventStore}.
 * <p>
 * Periodically scans for events with status {@link EventStatus#FAILED},
 * {@link EventStatus#PUBLISHED}, {@link EventStatus#ACCEPTED}, or
 * {@link EventStatus#NEW}
 * that are older than a configured minimum age
 * and have not exceeded the maximum retry count. Eligible events are:
 * <ol>
 *   <li>Deserialized from JSON payload</li>
 *   <li>Re-published via the configured {@link EventPublisher}</li>
 *   <li>Status reset to {@link EventStatus#NEW} and retry count incremented
 *       by the {@link io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher}</li>
 * </ol>
 * <p>
 * {@link EventStatus#PUBLISHED} events are retried to handle cases where
 * the acknowledgment event (ack) was lost and the event is stuck in the
 * published state. {@link EventStatus#ACCEPTED} events are retried to handle
 * cases where the consumer accepted the event but the final ack was lost or
 * the consumer crashed before processing completed. {@link EventStatus#NEW}
 * events are retried to handle cases where the application crashed before the
 * initial publish completed. The same backoff and retry limit apply for all
 * statuses.
 * <p>
 * The delay between retry attempts increases exponentially:
 * {@code minAge × 2^retryCount}. The first retry waits {@code minAge},
 * the second waits {@code 2 × minAge}, the third {@code 4 × minAge}, and so on.
 * <p>
 * Implements {@link AutoCloseable} for resource management.
 * <p>
 * This class is not connected to the runtime auto-configuration. Durable retries
 * are handled by {@link DeliveryRetryScheduler} and
 * {@link ProcessingRetryScheduler}; the unreadable-payload semantics introduced
 * here live in those active schedulers.
 * <p>
 * When constructed with an {@link EventRetryStore}, events already owned by the
 * durable retry store are skipped, so the legacy loop and the two-domain
 * mechanism cannot both retry the same event.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 * @deprecated use {@link DeliveryRetryScheduler} or {@link ProcessingRetryScheduler};
 *             this class is kept for source compatibility only
 */
@Deprecated
public final class EventRetryScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(EventRetryScheduler.class);

    /**
     * Caps the exponential shift. A retry count of 64 or more would wrap
     * {@code 1L << retryCount} around the long width and produce a negative
     * or zero backoff, so the legacy scheduler could retry immediately.
     */
    private static final int MAX_BACKOFF_SHIFT = 20;

    private final EventStore eventStore;
    private final EventPublisher publisher;
    private final Duration interval;
    private final Duration minAge;
    private final int maxRetries;
    private final int batchSize;
    private final String service;
    private final EventRetryStore retryStore;
    private final ScheduledExecutorService scheduler;

    /**
     * Creates a new EventRetryScheduler that only retries events attributed to
     * the given service name.
     * <p>
     * When the event store is shared between multiple services, the scheduler
     * must only re-publish events it originally published itself. The service
     * name is therefore required — retrying events from all services is not
     * supported.
     *
     * @param eventStore the event store to scan for failed events
     * @param publisher  the publisher for re-publishing failed events
     * @param interval   delay between retry cycles
     * @param minAge     base backoff interval for retries (delay = minAge × 2^retryCount)
     * @param maxRetries maximum number of retry attempts before giving up
     * @param batchSize  maximum number of events to fetch per retry cycle
     * @param service    the local service name to filter retry candidates by
     *                   (must not be null or blank)
     * @throws IllegalArgumentException if service is null or blank
     */
    public EventRetryScheduler(EventStore eventStore,
                                EventPublisher publisher,
                                Duration interval,
                                Duration minAge,
                                int maxRetries,
                                int batchSize,
                                String service) {
        this(eventStore, publisher, interval, minAge, maxRetries, batchSize, service, null);
    }

    /**
     * Creates a new EventRetryScheduler that skips events owned by the durable
     * retry store.
     * <p>
     * Pass the active {@link EventRetryStore} when the two-domain retry
     * mechanism is enabled: an event with a pending {@code DELIVERY} or
     * {@code PROCESSING} row is left to the new schedulers, preventing a double
     * retry for the same event id.
     *
     * @param eventStore the event store to scan for failed events
     * @param publisher  the publisher for re-publishing failed events
     * @param interval   delay between retry cycles
     * @param minAge     base backoff interval for retries (delay = minAge × 2^retryCount)
     * @param maxRetries maximum number of retry attempts before giving up
     * @param batchSize  maximum number of events to fetch per retry cycle
     * @param service    the local service name to filter retry candidates by
     *                   (must not be null or blank)
     * @param retryStore the durable retry store whose events must be skipped,
     *                   or {@code null} to keep the legacy behaviour
     * @throws IllegalArgumentException if service is null or blank
     */
    public EventRetryScheduler(EventStore eventStore,
                                EventPublisher publisher,
                                Duration interval,
                                Duration minAge,
                                int maxRetries,
                                int batchSize,
                                String service,
                                EventRetryStore retryStore) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.publisher = Objects.requireNonNull(publisher, "publisher must not be null");
        this.interval = Objects.requireNonNull(interval, "interval must not be null");
        this.minAge = Objects.requireNonNull(minAge, "minAge must not be null");
        this.maxRetries = maxRetries;
        this.batchSize = batchSize;
        if (service == null || service.isBlank()) {
            throw new IllegalArgumentException("service must not be null or blank");
        }
        this.service = service;
        this.retryStore = retryStore;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "event-retry-scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Starts the retry scheduler. It will begin scanning for failed events
     * after the configured interval.
     */
    public void start() {
        scheduler.scheduleWithFixedDelay(
                this::retryCycle,
                interval.toMillis(),
                interval.toMillis(),
                TimeUnit.MILLISECONDS
        );
        log.info("Event retry scheduler started: interval={}, minAge={}, maxRetries={}, batchSize={} (FAILED, PUBLISHED, ACCEPTED, NEW)",
                interval, minAge, maxRetries, batchSize);
    }

    /**
     * Stops the retry scheduler gracefully.
     */
    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Event retry scheduler stopped");
    }

    /**
     * Performs a single retry cycle: scans for events eligible for retry
     * (FAILED, PUBLISHED, ACCEPTED, NEW, or manually marked with {@code retry = true})
     * and retries them.
     * <p>
     * Events manually marked for retry ({@code retry = true}) are retried
     * regardless of their current status and bypass the maxRetries and backoff
     * checks. Manual retries do not increment the retry count — the counter
     * reflects only automatic retry attempts.
     * <p>
     * NEW events are included to handle cases where the event was persisted
     * but the application crashed before the publish completed. These events
     * would otherwise be stuck in the NEW state indefinitely.
     */
    void retryCycle() {
        try {
            Instant deadline = Instant.now().minus(minAge);
            List<EventStatus> statuses = List.of(
                    EventStatus.FAILED, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.NEW);
            List<StoredEvent> events = eventStore.findRetryableEvents(statuses, deadline, batchSize, service);
            if (events.isEmpty()) {
                log.trace("No events to retry");
                return;
            }
            if (log.isDebugEnabled()) {
                log.debug("Found {} events eligible for retry ({} with retry flag)",
                        events.size(), events.stream().filter(StoredEvent::retry).count());
            }
            for (StoredEvent event : events) {
                if (isOwnedByNewRetryStore(event)) {
                    log.debug("Skipping event {}: a durable retry row already owns it", event.eventId());
                    continue;
                }
                if (event.retry()) {
                    log.info("Manual retry for event id={}", event.eventId());
                    retryEvent(event);
                } else {
                    retryIfEligible(event);
                }
            }
        } catch (Exception e) {
            log.error("Error during retry cycle", e);
        }
    }

    private boolean isOwnedByNewRetryStore(StoredEvent event) {
        return retryStore != null
                && (retryStore.find(event.eventId(), RetryKind.DELIVERY).isPresent()
                || retryStore.find(event.eventId(), RetryKind.PROCESSING).isPresent());
    }

    private void retryIfEligible(StoredEvent event) {
        if (event.retryCount() >= maxRetries) {
            log.warn("Event {} exceeded max retries ({}/{}), skipping",
                    event.eventId(), event.retryCount(), maxRetries);
            return;
        }
        if (!event.isReadyForRetry(minAge)) {
            if (log.isTraceEnabled()) {
                log.trace("Backoff not elapsed for event {}, retry #{}, retryAt={}",
                        event.eventId(), event.retryCount() + 1, computeRetryAt(event));
            }
            return;
        }
        retryEvent(event);
    }

    /**
     * Computes the earliest retry time for an event based on exponential backoff.
     *
     * @param event the event to check
     * @return the instant when this event becomes eligible for retry
     */
    private Instant computeRetryAt(StoredEvent event) {
        int shift = Math.min(Math.max(0, event.retryCount()), MAX_BACKOFF_SHIFT);
        Duration backoff = minAge.multipliedBy(1L << shift);
        return event.updatedAt().plus(backoff);
    }

    /**
     * Re-publishes one stored event and waits for the delivery result.
     * <p>
     * The publish is awaited with {@link java.util.concurrent.CompletableFuture#join()},
     * so a retry cycle can block for the transport delivery timeout (for Kafka,
     * {@code delivery.timeout.ms}) per event. Keep {@code batchSize} small enough
     * for the configured cycle interval, or raise the transport timeout
     * deliberately; the wait is what makes the next cycle observe the applied
     * state.
     *
     * @param stored the stored event to re-publish
     */
    private void retryEvent(StoredEvent stored) {
        Event event;
        try {
            event = EventUtils.fromJson(stored.payload(), Event.class);
            event = restoreChannels(event, stored.channels());
        } catch (RuntimeException | LinkageError e) {
            if (isTransientPayloadFailure(stored, e)) {
                log.warn("Transient payload failure for event id={}; the attempt is counted",
                        stored.eventId(), e);
                recordRetryFailure(stored, e);
                return;
            }
            // The payload can never be deserialized: counting the attempt would
            // only keep an undecodable event in the retry loop. Move it to the
            // terminal DEAD state (manual markForRetry can resurrect it).
            log.error("Failed to deserialize retry payload for event id={}; moving it to DEAD",
                    stored.eventId(), e);
            markAsDead(stored, e);
            return;
        }
        try {
            // Wait for the publish result (and the lifecycle status update that
            // follows it) so the next retry cycle sees the applied state and a
            // failed delivery is accounted for in this attempt.
            publisher.publish(event).join();
            log.info("Retried event id={} (attempt {}/{})", stored.eventId(), stored.retryCount() + 1, maxRetries);
        } catch (Exception e) {
            // Count the attempt so the exponential backoff grows and the retry
            // budget is eventually exhausted instead of looping forever.
            log.error("Failed to retry event id={}; the attempt is counted", stored.eventId(), e);
            recordRetryFailure(stored, e);
        }
    }

    private boolean isTransientPayloadFailure(StoredEvent stored, Throwable error) {
        int nextAttempt = stored.retryCount() + 1;
        return PayloadFailure.isTransient(error)
                && nextAttempt < PayloadFailure.DEFAULT_RETRY_THRESHOLD
                && nextAttempt < maxRetries;
    }

    private void markAsDead(StoredEvent stored, Throwable failure) {
        try {
            eventStore.updateStatus(stored.eventId(), EventStatus.DEAD,
                    "Retry payload cannot be deserialized: " + PayloadFailure.describe(failure));
        } catch (Exception e) {
            log.warn("Failed to move event id={} to DEAD", stored.eventId(), e);
        }
    }

    private void recordRetryFailure(StoredEvent stored, Throwable failure) {
        try {
            eventStore.recordRetryFailure(stored.eventId(), PayloadFailure.describe(failure));
        } catch (Exception e) {
            log.warn("Failed to record the retry failure for event id={}", stored.eventId(), e);
        }
    }

    /**
     * Re-applies the channels that were routed when the event was first published.
     * The channels are stored separately in the event store (not in the wire
     * format), so a deserialized envelope needs them restored before re-publishing.
     *
     * @param event    the deserialized event
     * @param channels comma-separated channel class names from the store, may be null
     * @return the event with channels restored, or the original if not applicable
     */
    private Event restoreChannels(Event event, String channels) {
        if (channels == null || channels.isBlank() || !(event instanceof Envelope<?> envelope)) {
            return event;
        }
        List<Class<? extends EventChannel>> parsed = parseChannels(channels);
        if (parsed.isEmpty()) {
            return event;
        }
        return new Envelope<>(
                envelope.eventId(), envelope.processId(), envelope.occurredAt(),
                envelope.payload(), envelope.metadata(), parsed);
    }

    /**
     * Parses a comma-separated string of channel class names into channel classes.
     * <p>
     * Unknown or non-{@link EventChannel} class names are skipped, so an
     * unresolvable value falls back to annotation-based resolution.
     *
     * @param names comma-separated channel class names, may be null or blank
     * @return the resolved channel classes (empty list if none could be resolved)
     */
    private static List<Class<? extends EventChannel>> parseChannels(String names) {
        if (names == null || names.isBlank()) {
            return List.of();
        }
        List<Class<? extends EventChannel>> result = new ArrayList<>();
        for (String name : names.split(",")) {
            String trimmed = name.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            try {
                Class<?> type = Class.forName(trimmed, false, EventRetryScheduler.class.getClassLoader());
                if (EventChannel.class.isAssignableFrom(type)) {
                    result.add(type.asSubclass(EventChannel.class));
                }
            } catch (ClassNotFoundException e) {
                // Unknown channel class — skip, annotation-based resolution applies
            }
        }
        return List.copyOf(result);
    }

    @Override
    public void close() {
        stop();
    }
}
