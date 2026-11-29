package io.github.vovten.eventflow.lifecycle.store;

import io.github.vovten.eventflow.lifecycle.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.RetryTask;
import io.github.vovten.eventflow.retry.RetryKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * In-memory {@link LifecycleRepository}.
 * <p>
 * Lifecycle transitions are guarded by per-event striped locks: transitions for
 * the same event stay ordered and atomic across the two in-memory stores, while
 * transitions for different events run concurrently. A single global monitor
 * would serialize all acknowledgments, including the blocking JDBC calls made
 * when the underlying {@link EventStore} is a database store.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class InMemoryLifecycleRepository implements LifecycleRepository {

    /**
     * Number of lock stripes. Must be a power of two so that the index can be
     * computed with a mask. Large enough to keep unrelated acknowledgments
     * concurrent, small enough to stay allocation-free.
     */
    private static final int LOCK_STRIPES = 256;

    private static final Set<EventStatus> PUBLISH_FAILURE_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.FAILED);

    private static final Set<EventStatus> ACCEPTANCE_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED);

    private static final Set<EventStatus> PROCESSING_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.FAILED);

    /**
     * Manual retry may resurrect any terminal or failed status, but never
     * an event that is already {@code NEW}: a second manual retry while the
     * retry is already scheduled must not increment {@code retry_count} again.
     */
    private static final Set<EventStatus> MANUAL_RETRY_SOURCES = Set.of(
            EventStatus.UNDEFINED, EventStatus.PUBLISHED, EventStatus.ACCEPTED,
            EventStatus.HANDLED, EventStatus.FAILED, EventStatus.DEAD);

    private final EventStore eventStore;
    private final EventRetryStore retryStore;
    private final Object[] locks = new Object[LOCK_STRIPES];

    /**
     * Creates a repository over the given stores.
     *
     * @param eventStore the event store
     * @param retryStore the durable retry store
     */
    public InMemoryLifecycleRepository(EventStore eventStore, EventRetryStore retryStore) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.retryStore = Objects.requireNonNull(retryStore, "retryStore must not be null");
        for (int i = 0; i < LOCK_STRIPES; i++) {
            locks[i] = new Object();
        }
    }

    @Override
    public void onPublishFailed(UUID eventId, String service, RetryReason reason,
                                Instant nextAttemptAt, String errorType, String error) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, PUBLISH_FAILURE_SOURCES, EventStatus.FAILED, error);
            if (applied) {
                schedule(eventId, service, RetryKind.DELIVERY, 1, reason, nextAttemptAt, null,
                        errorType, error);
            }
        }
    }

    @Override
    public void onAccepted(UUID eventId, int deliveryAttempt) {
        tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public boolean tryOnAccepted(UUID eventId, int deliveryAttempt) {
        return tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public boolean tryOnAccepted(UUID eventId, int deliveryAttempt, String service,
                                 Instant processingDeadline) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, ACCEPTANCE_SOURCES, EventStatus.ACCEPTED, null);
            // A delivery confirmation for a terminal event preserves the status
            // but must still clear the DELIVERY row.
            retryStore.complete(eventId, RetryKind.DELIVERY);
            if (applied) {
                scheduleProcessingWatchdogIfNeeded(eventId, service, processingDeadline);
                return true;
            }
            // The transition did not apply either because the event is already
            // terminal (a valid late ack) or because it is unknown.
            return eventStore.findById(eventId).isPresent();
        }
    }

    private void scheduleProcessingWatchdogIfNeeded(UUID eventId, String service,
                                                    Instant processingDeadline) {
        if (processingDeadline == null
                || retryStore.find(eventId, RetryKind.PROCESSING).isPresent()) {
            return;
        }
        Optional<StoredEvent> event = eventStore.findById(eventId);
        if (event.isEmpty()) {
            return;
        }
        String owner = service != null ? service : event.get().service();
        if (owner != null && !owner.isBlank()) {
            schedule(eventId, owner, RetryKind.PROCESSING, 1,
                    RetryReason.PROCESSING_TIMEOUT, processingDeadline, null, null, null);
        }
    }

    @Override
    public void onDeliveryAbandoned(UUID eventId) {
        synchronized (lockFor(eventId)) {
            retryStore.complete(eventId, RetryKind.DELIVERY);
        }
    }

    @Override
    public void onProcessingFailed(UUID eventId, String service, int attempt,
                                   boolean retryable, Instant nextAttemptAt,
                                   String policyName, String errorType, String error) {
        tryOnProcessingFailed(eventId, service, attempt, retryable, nextAttemptAt,
                policyName, errorType, error);
    }

    @Override
    public boolean tryOnProcessingFailed(UUID eventId, String service, int attempt,
                                         boolean retryable, Instant nextAttemptAt,
                                         String policyName, String errorType, String error) {
        synchronized (lockFor(eventId)) {
            EventStatus target = retryable ? EventStatus.FAILED : EventStatus.DEAD;
            boolean applied = eventStore.transitionStatus(
                    eventId, PROCESSING_SOURCES, target, error);
            if (!applied) {
                return false;
            }
            retryStore.complete(eventId, RetryKind.DELIVERY);
            if (retryable) {
                schedule(eventId, service, RetryKind.PROCESSING, attempt,
                        RetryReason.HANDLER_FAILED, nextAttemptAt, policyName, errorType, error);
            } else {
                deadOrSchedule(eventId, service, RetryKind.PROCESSING,
                        RetryReason.HANDLER_FAILED, policyName, errorType, error);
            }
            return true;
        }
    }

    @Override
    public void onProcessingDisabled(UUID eventId, String errorType, String error) {
        tryOnProcessingDisabled(eventId, errorType, error);
    }

    @Override
    public boolean tryOnProcessingDisabled(UUID eventId, String errorType, String error) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, PROCESSING_SOURCES, EventStatus.FAILED, error);
            if (applied) {
                retryStore.complete(eventId, RetryKind.DELIVERY);
            }
            return applied;
        }
    }

    @Override
    public void onHandled(UUID eventId, int attempt) {
        tryOnHandled(eventId, attempt);
    }

    @Override
    public boolean tryOnHandled(UUID eventId, int attempt) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, PROCESSING_SOURCES, EventStatus.HANDLED, null);
            if (applied) {
                retryStore.complete(eventId, RetryKind.DELIVERY);
                retryStore.complete(eventId, RetryKind.PROCESSING);
            }
            return applied;
        }
    }

    @Override
    public void onNoHandler(UUID eventId, String service, int attempt,
                            String errorType, String error) {
        tryOnNoHandler(eventId, service, attempt, errorType, error);
    }

    @Override
    public boolean tryOnNoHandler(UUID eventId, String service, int attempt,
                                  String errorType, String error) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
            if (applied) {
                retryStore.complete(eventId, RetryKind.DELIVERY);
                deadOrSchedule(eventId, service, RetryKind.PROCESSING,
                        RetryReason.NO_HANDLER, null, errorType, error);
            }
            return applied;
        }
    }

    @Override
    public void onDeadLetter(UUID eventId, String service, RetryKind kind,
                             RetryReason reason, String errorType, String error) {
        tryOnDeadLetter(eventId, service, kind, reason, errorType, error);
    }

    @Override
    public boolean tryOnDeadLetter(UUID eventId, String service, RetryKind kind,
                                   RetryReason reason, String errorType, String error) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
            if (applied) {
                deadOrSchedule(eventId, service, kind, reason, null, errorType, error);
            }
            return applied;
        }
    }

    @Override
    public void markForRetry(UUID eventId, String service) {
        tryMarkForRetry(eventId, service);
    }

    @Override
    public boolean tryMarkForRetry(UUID eventId, String service) {
        synchronized (lockFor(eventId)) {
            boolean applied = eventStore.transitionStatus(
                    eventId, MANUAL_RETRY_SOURCES, EventStatus.NEW, null);
            if (!applied) {
                return false;
            }
            RetryKind kind = resolveKind(eventId);
            Optional<RetryTask> existing = retryStore.find(eventId, kind);
            String policyName = existing.map(RetryTask::policyName).orElse(null);
            schedule(eventId, service, kind, 1, RetryReason.HANDLER_FAILED,
                    Instant.now(), policyName, null, null);
            return true;
        }
    }

    private Object lockFor(UUID eventId) {
        return locks[eventId.hashCode() & (LOCK_STRIPES - 1)];
    }

    private void schedule(UUID eventId, String service, RetryKind kind, int attempt,
                          RetryReason reason, Instant nextAttemptAt, String policyName,
                          String errorType, String error) {
        RetryTask task = RetryTask.pending(
                        eventId, service, kind, attempt, reason, nextAttemptAt, policyName)
                .withNextAttempt(attempt, reason, nextAttemptAt, errorType, error);
        retryStore.schedule(task);
    }

    private void deadOrSchedule(UUID eventId, String service, RetryKind kind,
                                RetryReason reason, String policyName,
                                String errorType, String error) {
        if (retryStore.find(eventId, kind).isPresent()) {
            retryStore.dead(eventId, kind, reason, errorType, error);
            return;
        }
        RetryTask dead = RetryTask.pending(
                        eventId, service, kind, 1, reason, Instant.now(), policyName)
                .withDead(reason, errorType, error);
        retryStore.schedule(dead);
    }

    private RetryKind resolveKind(UUID eventId) {
        if (retryStore.find(eventId, RetryKind.PROCESSING).isPresent()) {
            return RetryKind.PROCESSING;
        }
        if (retryStore.find(eventId, RetryKind.DELIVERY).isPresent()) {
            return RetryKind.DELIVERY;
        }
        return RetryKind.PROCESSING;
    }
}
