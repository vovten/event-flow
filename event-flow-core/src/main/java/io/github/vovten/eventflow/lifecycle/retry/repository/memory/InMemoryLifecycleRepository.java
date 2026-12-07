package io.github.vovten.eventflow.lifecycle.retry.repository.memory;

import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.retry.RetryKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * In-memory {@link LifecycleRepository}.
 * <p>
 * The public methods are synchronized, providing atomicity across the two
 * in-memory stores for lifecycle transitions performed through this repository.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class InMemoryLifecycleRepository implements LifecycleRepository {

    private static final Set<EventStatus> PUBLISH_SOURCES =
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

    /**
     * Creates a repository over the given stores.
     *
     * @param eventStore the event store
     * @param retryStore the durable retry store
     */
    public InMemoryLifecycleRepository(EventStore eventStore, EventRetryStore retryStore) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.retryStore = Objects.requireNonNull(retryStore, "retryStore must not be null");
    }

    @Override
    public synchronized void onPublishFailed(UUID eventId, String service, RetryReason reason,
                                             Instant nextAttemptAt, String errorType, String error) {
        boolean applied = eventStore.transitionStatus(
                eventId, PUBLISH_SOURCES, EventStatus.FAILED, error);
        if (applied) {
            schedule(eventId, service, RetryKind.DELIVERY, 1, reason, nextAttemptAt, null,
                    errorType, error);
        }
    }

    @Override
    public synchronized void onAccepted(UUID eventId, int deliveryAttempt) {
        tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public synchronized boolean tryOnAccepted(UUID eventId, int deliveryAttempt) {
        return tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public synchronized boolean tryOnAccepted(UUID eventId, int deliveryAttempt, String service,
                                              Instant processingDeadline) {
        if (isAttemptMismatch(eventId, RetryKind.DELIVERY, deliveryAttempt)) {
            return false;
        }
        Optional<StoredEvent> event = eventStore.findById(eventId);
        if (event.isEmpty()) {
            return false;
        }
        // A delivery confirmation for a terminal event preserves the status
        // but must still clear the DELIVERY row.
        boolean applied = eventStore.transitionStatus(
                eventId, ACCEPTANCE_SOURCES, EventStatus.ACCEPTED, null);
        retryStore.complete(eventId, RetryKind.DELIVERY);
        if (applied && processingDeadline != null
                && retryStore.find(eventId, RetryKind.PROCESSING).isEmpty()) {
            String owner = service != null ? service : event.get().service();
            if (owner != null && !owner.isBlank()) {
                schedule(eventId, owner, RetryKind.PROCESSING, 1,
                        RetryReason.PROCESSING_TIMEOUT, processingDeadline, null, null, null);
            }
        }
        return true;
    }

    @Override
    public synchronized void onDeliveryAbandoned(UUID eventId) {
        retryStore.complete(eventId, RetryKind.DELIVERY);
    }

    @Override
    public synchronized void onProcessingFailed(UUID eventId, String service, int attempt,
                                                boolean retryable, Instant nextAttemptAt,
                                                String policyName, String errorType, String error) {
        tryOnProcessingFailed(eventId, service, attempt, retryable, nextAttemptAt,
                policyName, errorType, error);
    }

    @Override
    public synchronized boolean tryOnProcessingFailed(UUID eventId, String service, int attempt,
                                                      boolean retryable, Instant nextAttemptAt,
                                                      String policyName, String errorType, String error) {
        if (isAttemptMismatch(eventId, RetryKind.PROCESSING, attempt)) {
            return false;
        }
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

    @Override
    public synchronized void onProcessingDisabled(UUID eventId, String errorType, String error) {
        tryOnProcessingDisabled(eventId, errorType, error);
    }

    @Override
    public synchronized boolean tryOnProcessingDisabled(UUID eventId, String errorType, String error) {
        boolean applied = eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.FAILED, error);
        if (applied) {
            retryStore.complete(eventId, RetryKind.DELIVERY);
        }
        return applied;
    }

    @Override
    public synchronized void onHandled(UUID eventId, int attempt) {
        tryOnHandled(eventId, attempt);
    }

    @Override
    public synchronized boolean tryOnHandled(UUID eventId, int attempt) {
        boolean applied = eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.HANDLED, null);
        if (applied) {
            retryStore.complete(eventId, RetryKind.DELIVERY);
            retryStore.complete(eventId, RetryKind.PROCESSING);
        }
        return applied;
    }

    @Override
    public synchronized boolean tryOnPublished(UUID eventId) {
        return eventStore.transitionStatus(
                eventId, PUBLISH_SOURCES, EventStatus.PUBLISHED, null);
    }

    @Override
    public synchronized void onNoHandler(UUID eventId, String service, int attempt,
                                         String errorType, String error) {
        tryOnNoHandler(eventId, service, attempt, errorType, error);
    }

    @Override
    public synchronized boolean tryOnNoHandler(UUID eventId, String service, int attempt,
                                               String errorType, String error) {
        if (isAttemptMismatch(eventId, RetryKind.DELIVERY, attempt)) {
            return false;
        }
        boolean applied = eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
        if (applied) {
            retryStore.complete(eventId, RetryKind.DELIVERY);
            deadOrSchedule(eventId, service, RetryKind.PROCESSING,
                    RetryReason.NO_HANDLER, null, errorType, error);
        }
        return applied;
    }

    @Override
    public synchronized void onDeadLetter(UUID eventId, String service, RetryKind kind,
                                          RetryReason reason, String errorType, String error) {
        tryOnDeadLetter(eventId, service, kind, reason, errorType, error);
    }

    @Override
    public synchronized boolean tryOnDeadLetter(UUID eventId, String service, RetryKind kind,
                                                RetryReason reason, String errorType, String error) {
        boolean applied = eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
        if (applied) {
            deadOrSchedule(eventId, service, kind, reason, null, errorType, error);
        }
        return applied;
    }

    @Override
    public synchronized void markForRetry(UUID eventId, String service) {
        tryMarkForRetry(eventId, service);
    }

    @Override
    public synchronized boolean tryMarkForRetry(UUID eventId, String service) {
        Optional<StoredEvent> current = eventStore.findById(eventId);
        if (current.isEmpty()
                || !MANUAL_RETRY_SOURCES.contains(current.get().status())) {
            return false;
        }
        eventStore.markForRetry(eventId);
        if (!eventStore.transitionStatus(
                eventId, MANUAL_RETRY_SOURCES, EventStatus.NEW, null)) {
            return false;
        }
        RetryKind kind = resolveKind(eventId);
        Optional<RetryTask> existing = retryStore.find(eventId, kind);
        String policyName = existing.map(RetryTask::policyName).orElse(null);
        schedule(eventId, service, kind, 1, RetryReason.HANDLER_FAILED,
                Instant.now(), policyName, null, null);
        return true;
    }

    @Override
    public synchronized boolean ensureManualRetryFromFlag(UUID eventId, String service,
                                                          RetryKind retryKind) {
        if (!eventStore.transitionFromManualRetryFlag(eventId, MANUAL_RETRY_SOURCES)) {
            return false;
        }
        return retryStore.ensureManualRetry(
                eventId, service, resolveKind(eventId, retryKind), Instant.now());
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

    private boolean isAttemptMismatch(UUID eventId, RetryKind kind, int attempt) {
        return retryStore.find(eventId, kind)
                .filter(row -> row.attempt() != attempt)
                .isPresent();
    }

    private RetryKind resolveKind(UUID eventId) {
        return resolveKind(eventId, RetryKind.PROCESSING);
    }

    private RetryKind resolveKind(UUID eventId, RetryKind fallback) {
        if (retryStore.find(eventId, RetryKind.PROCESSING).isPresent()) {
            return RetryKind.PROCESSING;
        }
        if (retryStore.find(eventId, RetryKind.DELIVERY).isPresent()) {
            return RetryKind.DELIVERY;
        }
        return fallback;
    }
}
