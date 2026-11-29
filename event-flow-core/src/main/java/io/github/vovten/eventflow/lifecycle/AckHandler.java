package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.EventSubscriber;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.retry.EventRetryStore;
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
 * current attempt. Acks that prove delivery clear the {@code DELIVERY} row,
 * even when the event status is already terminal.
 * <p>
 * A legacy constructor without a retry store preserves the original
 * status-only behaviour.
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
        this.serviceName = serviceName;
    }

    /**
     * Creates a retry-aware handler.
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
        this(lifecycleRepository, retryStore, serviceName, options, true);
    }

    /**
     * Creates a status-only, retry-aware handler without a retry store.
     * <p>
     * Used when durable retries are disabled but the ack transitions must keep the
     * retry-aware processing-disabled semantics (for example, a terminal
     * {@code FailureAck} leaves the event {@code FAILED} instead of {@code DEAD}).
     * Stale-ack guards are not applied because there is no retry row to compare
     * against; the conditional store transition remains the source of truth.
     *
     * @param lifecycleRepository status-only lifecycle facade
     * @param serviceName         the local service name for ack filtering (must not be blank)
     * @param options             ack handling options
     */
    public AckHandler(LifecycleRepository lifecycleRepository,
                      String serviceName,
                      AckHandlerOptions options) {
        this(lifecycleRepository, null, serviceName, options, false);
    }

    private AckHandler(LifecycleRepository lifecycleRepository,
                       EventRetryStore retryStore,
                       String serviceName,
                       AckHandlerOptions options,
                       boolean requireRetryStore) {
        this.lifecycleRepository = Objects.requireNonNull(lifecycleRepository,
                "lifecycleRepository must not be null");
        if (requireRetryStore) {
            this.retryStore = Objects.requireNonNull(retryStore, "retryStore must not be null");
        } else {
            this.retryStore = retryStore;
        }
        this.options = Objects.requireNonNull(options, "options must not be null");
        if (serviceName == null || serviceName.isBlank()) {
            throw new IllegalArgumentException("serviceName must not be null or blank");
        }
        this.serviceName = serviceName;
        this.eventStore = null;
    }

    @Override
    public List<Class<?>> events() {
        return List.of(AcceptedAck.class, NoHandlerAck.class, SuccessAck.class, FailureAck.class);
    }

    @Override
    public void onEvent(Event event) {
        try {
            switch (event) {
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
        if (isStale(ack.originalEventId(), ack.retryKind(), ack.attempt(), ack.eventType())) {
            return;
        }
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
        if (retryStore == null) {
            return false;
        }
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
            log.trace("Skipping ack for foreign service (local: {})", serviceName);
            return true;
        }
        return false;
    }

    @Override
    public String name() {
        return "AckHandler";
    }
}
