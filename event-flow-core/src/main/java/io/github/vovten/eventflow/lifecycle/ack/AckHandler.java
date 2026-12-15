package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.EventSubscriber;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.retry.RetryKind;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import static io.github.vovten.eventflow.lifecycle.store.EventStatus.ACCEPTED;
import static io.github.vovten.eventflow.lifecycle.store.EventStatus.DEAD;
import static io.github.vovten.eventflow.lifecycle.store.EventStatus.FAILED;
import static io.github.vovten.eventflow.lifecycle.store.EventStatus.HANDLED;
import static io.github.vovten.eventflow.lifecycle.store.EventStatus.NEW;
import static io.github.vovten.eventflow.lifecycle.store.EventStatus.PUBLISHED;

/**
 * Processes acknowledgment events ({@link AcceptedAck}, {@link NoHandlerAck},
 * {@link SuccessAck} and {@link FailureAck}) and updates event lifecycle state.
 * <p>
 * A retry-aware handler coordinates {@code event_store} and {@code event_retry}
 * through the {@link LifecycleRepository}. It resolves the retry row for the
 * ack's retry context and ignores an ack whose attempt is older than the row's
 * current attempt, with one deliberate exception: a {@link SuccessAck} is never
 * discarded as stale, because success is terminal and monotone — after a crash
 * the broker can redeliver the original message with {@code attempt = 1} while
 * the retry row has already advanced. Acks that prove delivery clear the
 * {@code DELIVERY} row, even when the event status is already terminal.
 * <p>
 * A status-only constructor without a retry store preserves the original
 * behaviour for integrations that do not enable durable retries.
 * <p>
 * This handler filters acks by comparing the {@code originalService} field of
 * the ack event with the configured {@code service} name. If the service names
 * don't match, the ack is silently ignored — this allows multiple publisher
 * instances to share the same ack channel without interfering with each
 * other's lifecycle state.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public final class AckHandler implements EventSubscriber {

    private static final Logger log = LoggerFactory.getLogger(AckHandler.class);

    /**
     * A delivery confirmation can only move an event out of the pre-consumer
     * states. From {@code FAILED} the status is deliberately unchanged: the
     * failure may already describe a processing outcome that must stay visible.
     */
    private static final Set<EventStatus> ACCEPTANCE_SOURCES = Set.of(NEW, PUBLISHED);

    /**
     * Processing outcomes and terminal failures may arrive from any
     * non-terminal state, including a late {@code FAILED} after a publish error.
     */
    private static final Set<EventStatus> PROCESSING_SOURCES =
            Set.of(NEW, PUBLISHED, ACCEPTED, FAILED);

    /**
     * Upper bound for a consumer-provided processing estimate. A malicious or
     * buggy ack must not be able to park a row for centuries.
     */
    private static final Duration MAX_PROCESSING_DEADLINE = Duration.ofDays(365);

    /**
     * Minimum grace period added to the consumer's local-campaign estimate.
     */
    private static final long MIN_PROCESSING_MARGIN_MS = 1_000L;

    private final String serviceName;
    private final EventStore eventStore;
    private final LifecycleRepository lifecycleRepository;
    private final EventRetryStore retryStore;
    private final AckHandlerOptions options;
    private final AckWriteBatcher batcher;

    /**
     * Creates a status-only handler without durable retry routing.
     *
     * @param eventStore  the event store to update
     * @param serviceName the local service name for ack filtering, or empty to accept all acks
     */
    public AckHandler(EventStore eventStore, String serviceName) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.lifecycleRepository = null;
        this.retryStore = null;
        this.options = null;
        this.batcher = null;
        this.serviceName = serviceName;
    }

    /**
     * Creates a retry-aware handler with synchronous persistence.
     *
     * @param lifecycleRepository transactional lifecycle facade
     * @param retryStore          durable retry store used for stale-ack guards
     * @param serviceName         the local service name for ack filtering (must not be blank)
     * @param options             retry-aware options
     */
    public AckHandler(LifecycleRepository lifecycleRepository,
                      EventRetryStore retryStore,
                      String serviceName,
                      AckHandlerOptions options) {
        this(lifecycleRepository, retryStore, serviceName, options, null);
    }

    /**
     * Creates a retry-aware handler with optional batched persistence.
     *
     * @param lifecycleRepository transactional lifecycle facade
     * @param retryStore          durable retry store used for stale-ack guards
     * @param serviceName         the local service name for ack filtering (must not be blank)
     * @param options             retry-aware options
     * @param batcher             batcher for {@code SuccessAck}/{@code AcceptedAck}
     *                            persistence, or {@code null} to persist synchronously
     */
    public AckHandler(LifecycleRepository lifecycleRepository,
                      EventRetryStore retryStore,
                      String serviceName,
                      AckHandlerOptions options,
                      AckWriteBatcher batcher) {
        this.lifecycleRepository = Objects.requireNonNull(lifecycleRepository,
                "lifecycleRepository must not be null");
        this.retryStore = Objects.requireNonNull(retryStore, "retryStore must not be null");
        this.options = Objects.requireNonNull(options, "options must not be null");
        if (serviceName == null || serviceName.isBlank()) {
            throw new IllegalArgumentException("serviceName must not be null or blank");
        }
        this.serviceName = serviceName;
        this.eventStore = null;
        this.batcher = batcher;
    }

    @Override
    public List<Class<?>> events() {
        return List.of(AcceptedAck.class, NoHandlerAck.class, SuccessAck.class, FailureAck.class,
                AckBatchEvent.class);
    }

    @Override
    public void onEvent(Event event) {
        try {
            switch (event) {
                case AckBatchEvent batch -> batch.acks().forEach(this::onEvent);
                case AcceptedAck acceptedAck -> handle(acceptedAck);
                case NoHandlerAck noHandlerAck -> handle(noHandlerAck);
                case SuccessAck successAck -> handle(successAck);
                case FailureAck failureAck -> handle(failureAck);
                default -> log.trace("Ignoring non-ack event: {}", event);
            }
        } catch (Exception e) {
            // A missing event is handled explicitly (the repository reports it
            // through a false result and the store through findById().isEmpty()).
            // Any exception here is a real store or processing failure, so it
            // must not be downgraded to an INFO "unknown event" message.
            log.error("Failed to process ack event: {}", event, e);
        }
    }

    private void handle(AcceptedAck ack) {
        if (!isRetryAware()) {
            updateEventStatus(ack.originalEventId(), ack.eventType(), ack.originalService(),
                    ACCEPTANCE_SOURCES, ACCEPTED, null);
            return;
        }
        if (shouldSkipForForeignService(ack.originalService())) {
            return;
        }
        if (batcher != null) {
            batcher.submit(new AcceptedWrite(ack.originalEventId(), ack.eventType(),
                    ack.attempt(), serviceName, processingDeadline(ack)));
            log.debug("Event {} acceptance queued for batched persistence ({})",
                    ack.originalEventId(), ack.eventType());
            return;
        }
        if (isStale(ack.originalEventId(), RetryKind.DELIVERY, ack.attempt(), ack.eventType())) {
            return;
        }
        boolean applied = lifecycleRepository.tryOnAccepted(
                ack.originalEventId(), ack.attempt(), serviceName, processingDeadline(ack));
        if (applied) {
            log.debug("Event {} accepted on delivery attempt {} ({})",
                    ack.originalEventId(), ack.attempt(), ack.eventType());
        } else {
            log.info("Ignoring ack for unknown event: {}", ack.originalEventId());
        }
    }

    private void handle(NoHandlerAck ack) {
        if (!isRetryAware()) {
            updateEventStatus(ack.originalEventId(), ack.eventType(), ack.originalService(),
                    PROCESSING_SOURCES, DEAD, "No handler resolved for event type: " + ack.eventType());
            return;
        }
        if (shouldSkipForForeignService(ack.originalService())) {
            return;
        }
        if (isStale(ack.originalEventId(), RetryKind.DELIVERY, ack.attempt(), ack.eventType())) {
            return;
        }
        boolean applied = lifecycleRepository.tryOnNoHandler(ack.originalEventId(), serviceName,
                ack.attempt(), null, "No handler resolved for event type: " + ack.eventType());
        if (applied) {
            log.warn("Event {} dead-lettered: no handler resolved ({})",
                    ack.originalEventId(), ack.eventType());
        } else {
            log.info("Ignoring ack for unknown event: {}", ack.originalEventId());
        }
    }

    private void handle(SuccessAck ack) {
        if (!isRetryAware()) {
            updateEventStatus(ack.originalEventId(), ack.eventType(), ack.originalService(),
                    PROCESSING_SOURCES, HANDLED, null);
            return;
        }
        if (shouldSkipForForeignService(ack.originalService())) {
            return;
        }
        if (batcher != null) {
            batcher.submit(new HandledWrite(ack.originalEventId(), ack.eventType(),
                    ack.attempt(), ack.retryKind()));
            log.debug("Event {} success queued for batched persistence ({}, retryKind={})",
                    ack.originalEventId(), ack.eventType(), ack.retryKind());
            return;
        }
        // A success acknowledgment is deliberately not stale-filtered. Success is
        // terminal and monotone: once a handler has completed the work, the event
        // is done, regardless of which attempt number produced the ack. The retry
        // row may already have advanced past this attempt (the watchdog or a
        // scheduler claim increments it before the re-publication round-trip
        // completes), and a crash makes it worse: the consumer offset was never
        // committed, so the broker redelivers the original message without retry
        // metadata, i.e. with attempt 1, while the row already sits at attempt N.
        // Dropping such an ack left the event ACCEPTED until the budget ran out and
        // dead-lettered an event that had in fact been handled. Re-applying is safe
        // because HANDLED is not accepted as a source status by any other
        // transition, so a late success cannot be overwritten by a later failure.
        boolean applied = lifecycleRepository.tryOnHandled(ack.originalEventId(), ack.attempt());
        if (applied) {
            log.debug("Event {} handled on {} attempt {} ({})",
                    ack.originalEventId(), ack.retryKind(), ack.attempt(), ack.eventType());
        } else {
            log.info("Ignoring ack for unknown or terminal event: {}", ack.originalEventId());
        }
    }

    private void handle(FailureAck ack) {
        if (!isRetryAware()) {
            EventStatus target = ack.retryable() ? FAILED : DEAD;
            updateEventStatus(ack.originalEventId(), ack.eventType(), ack.originalService(),
                    PROCESSING_SOURCES, target, ack.error());
            return;
        }
        if (shouldSkipForForeignService(ack.originalService())) {
            return;
        }
        if (isStale(ack.originalEventId(), ack.retryKind(), ack.attempt(), ack.eventType())) {
            return;
        }
        int processingAttempt = processingAttempt(ack);
        if (!options.processingEnabled()) {
            awaitPendingWrites(ack.originalEventId());
            boolean applied = lifecycleRepository.tryOnProcessingDisabled(
                    ack.originalEventId(), ack.errorType(), ack.error());
            if (!applied) {
                log.info("Ignoring ack for unknown event: {}", ack.originalEventId());
                return;
            }
            if (ack.retryable()) {
                log.warn("Processing retries are disabled; retry request for event {} ignored "
                                + "({} attempt {}, policy={})",
                        ack.originalEventId(), ack.retryKind(), ack.attempt(), ack.policyName());
            } else {
                log.debug("Processing retries are disabled; event {} recorded as FAILED",
                        ack.originalEventId());
            }
            return;
        }
        boolean retryable = ack.retryable()
                && processingAttempt <= options.maxProcessingRetries();
        Instant nextAttemptAt = retryable ? nextAttemptAt(ack) : Instant.now();
        awaitPendingWrites(ack.originalEventId());
        boolean applied = lifecycleRepository.tryOnProcessingFailed(
                ack.originalEventId(), serviceName, processingAttempt,
                retryable, nextAttemptAt, ack.policyName(), ack.errorType(), ack.error());
        if (!applied) {
            log.info("Ignoring ack for unknown event: {}", ack.originalEventId());
            return;
        }
        if (!retryable) {
            log.warn("Event {} dead-lettered after {} processing attempt(s) ({})",
                    ack.originalEventId(), processingAttempt, ack.eventType());
        }
    }

    private int processingAttempt(FailureAck ack) {
        return ack.retryKind() == RetryKind.DELIVERY ? 1 : ack.attempt();
    }

    /**
     * Applies the batched writes already queued for the event before a
     * synchronous {@code FAILED} transition.
     * <p>
     * A {@code FailureAck} is applied synchronously while publish results and
     * consumer acknowledgments may still sit in the {@link AckWriteBatcher}
     * queue. Their conditional updates accept {@code FAILED} as a source status
     * (a delivery retry legitimately republishes a failed event), so a queued
     * {@code PublishedWrite} flushed after the failure would silently move the
     * event back to {@code PUBLISHED} — and a queued {@code AcceptedWrite}
     * would then push it to {@code ACCEPTED}, hiding the failure entirely.
     * Waiting for the barrier restores the intended order: queued writes are
     * applied first, the failure last.
     * <p>
     * Only the failure path needs this: {@code HANDLED} and {@code DEAD} are
     * not accepted as source statuses by any batched write, so a late flush
     * cannot revert them.
     * <p>
     * The wait is best-effort and deliberately fails open: when the barrier
     * cannot be reached (timeout, interruption or a call from the batcher
     * worker thread) the {@code FAILED} transition still proceeds, so a write
     * that is flushed late may still revert it. Blocking the ack path
     * indefinitely is worse than tolerating this narrow residual race.
     *
     * @param eventId the event about to be marked {@code FAILED}
     */
    private void awaitPendingWrites(UUID eventId) {
        if (batcher != null) {
            batcher.drain(eventId);
        }
    }

    private Instant nextAttemptAt(FailureAck ack) {
        long retryAfterMs = ack.retryAfterMs();
        if (retryAfterMs <= 0) {
            return Instant.now().plus(options.defaultProcessingDelay());
        }
        long capped = Math.min(retryAfterMs, options.maxProcessingDelay().toMillis());
        return Instant.now().plusMillis(capped);
    }

    /**
     * Derives the processing watchdog deadline from the consumer's estimate.
     * <p>
     * Returns {@code null} when the configured ack timeout already covers the
     * campaign (or processing is disabled), so a {@code PROCESSING} row is not
     * created for every accepted event. When the estimate is longer, a margin
     * of 10% (at least one second) is added and capped at one year.
     *
     * @param ack the acceptance ack
     * @return the watchdog deadline, or {@code null} to use the fixed timeout
     */
    private Instant processingDeadline(AcceptedAck ack) {
        if (!options.processingEnabled()) {
            return null;
        }
        long maxProcessingMs = ack.maxProcessingMs();
        if (maxProcessingMs <= 0) {
            return null;
        }
        long capped = Math.min(maxProcessingMs, MAX_PROCESSING_DEADLINE.toMillis());
        long margin = Math.max(MIN_PROCESSING_MARGIN_MS, capped / 10);
        long deadlineMs = Math.min(capped + margin, MAX_PROCESSING_DEADLINE.toMillis());
        if (deadlineMs <= options.processingAckTimeout().toMillis()) {
            return null;
        }
        return Instant.now().plusMillis(deadlineMs);
    }

    private boolean isStale(UUID eventId, RetryKind retryKind, int attempt, String eventType) {
        return retryStore.find(eventId, retryKind)
                .filter(row -> attempt < row.attempt())
                .map(row -> {
                    log.debug("Ignoring stale {} ack for event {}: attempt {} < {} ({})",
                            retryKind, eventId, attempt, row.attempt(), eventType);
                    return true;
                })
                .orElse(false);
    }

    private boolean isRetryAware() {
        return lifecycleRepository != null;
    }

    private void updateEventStatus(UUID originalEventId, String eventType, String originalService,
                                   Set<EventStatus> allowedSources, EventStatus target, String error) {
        if (shouldSkipForForeignService(originalService)) {
            return;
        }
        if (eventStore.findById(originalEventId).isEmpty()) {
            log.info("Ignoring ack for unknown event: {}", originalEventId);
            return;
        }
        boolean applied = eventStore.transitionStatus(originalEventId, allowedSources, target, error);
        if (applied) {
            log.debug("Event {} status updated to {} ({})", originalEventId, target, eventType);
        } else {
            log.debug("Rejected ack transition for event {} to {}: current status is not in {} ({})",
                    originalEventId, target, allowedSources, eventType);
        }
    }

    private boolean shouldSkipForForeignService(String ackService) {
        if (StringUtils.isEmpty(serviceName)) {
            return false;
        }
        if (!serviceName.equals(ackService)) {
            // WARN, not TRACE: an ack addressed to another service is normal in a
            // shared topic, but the event then stays in its current status forever.
            // Silence here is what turns a misrouted ack into "event stuck in U/N"
            // with no trace in the log.
            log.warn("Skipping ack for foreign service (local: {}, ack: {})", serviceName, ackService);
            return true;
        }
        return false;
    }

    @Override
    public String name() {
        return "AckHandler";
    }
}
