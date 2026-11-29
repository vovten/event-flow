package io.github.vovten.eventflow.lifecycle.store;

import io.github.vovten.eventflow.lifecycle.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.RetryReason;
import io.github.vovten.eventflow.retry.RetryKind;

import java.time.Instant;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Status-only {@link LifecycleRepository} for deployments without durable retries.
 * <p>
 * This repository updates only the {@code event_store} status. It deliberately has
 * no {@code event_retry} store: durable delivery and processing retries are disabled
 * in this mode, so there is no retry row to schedule, claim or complete.
 * <p>
 * The conditional {@link EventStore#transitionStatus(UUID, Set, EventStatus, String)}
 * update is the synchronization point. No locks are used: each transition is a single
 * atomic compare-and-set in the store, and the repository keeps no mutable state that
 * would need to be coordinated across acknowledgments.
 * <p>
 * Processing deadlines and retry metadata are ignored because there is no retry
 * store to hold them. A deployment that enables processing or delivery retries must
 * use {@link io.github.vovten.eventflow.lifecycle.store.db.JdbcLifecycleRepository}
 * instead.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class StatusOnlyLifecycleRepository implements LifecycleRepository {

    private static final Set<EventStatus> PUBLISH_FAILURE_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.FAILED);

    private static final Set<EventStatus> ACCEPTANCE_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED);

    private static final Set<EventStatus> PROCESSING_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.FAILED);

    /**
     * Manual retry may resurrect any terminal or failed status, but never an event
     * that is already {@code NEW}: a second manual retry while the retry is already
     * scheduled must not reset the status twice.
     */
    private static final Set<EventStatus> MANUAL_RETRY_SOURCES = Set.of(
            EventStatus.UNDEFINED, EventStatus.PUBLISHED, EventStatus.ACCEPTED,
            EventStatus.HANDLED, EventStatus.FAILED, EventStatus.DEAD);

    private final EventStore eventStore;

    /**
     * Creates a status-only repository over the given event store.
     *
     * @param eventStore the event store to update (must not be null)
     */
    public StatusOnlyLifecycleRepository(EventStore eventStore) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
    }

    @Override
    public void onPublishFailed(UUID eventId, String service, RetryReason reason,
                                Instant nextAttemptAt, String errorType, String error) {
        eventStore.transitionStatus(eventId, PUBLISH_FAILURE_SOURCES, EventStatus.FAILED, error);
    }

    @Override
    public void onAccepted(UUID eventId, int deliveryAttempt) {
        tryOnAccepted(eventId, deliveryAttempt);
    }

    @Override
    public boolean tryOnAccepted(UUID eventId, int deliveryAttempt) {
        return tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public boolean tryOnAccepted(UUID eventId, int deliveryAttempt, String service,
                                 Instant processingDeadline) {
        boolean applied = eventStore.transitionStatus(
                eventId, ACCEPTANCE_SOURCES, EventStatus.ACCEPTED, null);
        if (applied) {
            return true;
        }
        // The transition did not apply either because the event is already terminal
        // (a valid late ack) or because it is unknown.
        return eventStore.findById(eventId).isPresent();
    }

    @Override
    public void onDeliveryAbandoned(UUID eventId) {
        // No durable delivery retry row exists in status-only mode.
    }

    @Override
    public void onProcessingFailed(UUID eventId, String service, int attempt, boolean retryable,
                                   Instant nextAttemptAt, String policyName,
                                   String errorType, String error) {
        tryOnProcessingFailed(eventId, service, attempt, retryable, nextAttemptAt,
                policyName, errorType, error);
    }

    @Override
    public boolean tryOnProcessingFailed(UUID eventId, String service, int attempt,
                                         boolean retryable, Instant nextAttemptAt,
                                         String policyName, String errorType, String error) {
        EventStatus target = retryable ? EventStatus.FAILED : EventStatus.DEAD;
        return eventStore.transitionStatus(eventId, PROCESSING_SOURCES, target, error);
    }

    @Override
    public void onProcessingDisabled(UUID eventId, String errorType, String error) {
        tryOnProcessingDisabled(eventId, errorType, error);
    }

    @Override
    public boolean tryOnProcessingDisabled(UUID eventId, String errorType, String error) {
        return eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.FAILED, error);
    }

    @Override
    public void onHandled(UUID eventId, int attempt) {
        tryOnHandled(eventId, attempt);
    }

    @Override
    public boolean tryOnHandled(UUID eventId, int attempt) {
        return eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.HANDLED, null);
    }

    @Override
    public void onNoHandler(UUID eventId, String service, int attempt,
                            String errorType, String error) {
        tryOnNoHandler(eventId, service, attempt, errorType, error);
    }

    @Override
    public boolean tryOnNoHandler(UUID eventId, String service, int attempt,
                                  String errorType, String error) {
        return eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
    }

    @Override
    public void onDeadLetter(UUID eventId, String service, RetryKind kind,
                             RetryReason reason, String errorType, String error) {
        tryOnDeadLetter(eventId, service, kind, reason, errorType, error);
    }

    @Override
    public boolean tryOnDeadLetter(UUID eventId, String service, RetryKind kind,
                                   RetryReason reason, String errorType, String error) {
        return eventStore.transitionStatus(
                eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
    }

    @Override
    public void markForRetry(UUID eventId, String service) {
        tryMarkForRetry(eventId, service);
    }

    @Override
    public boolean tryMarkForRetry(UUID eventId, String service) {
        return eventStore.transitionStatus(
                eventId, MANUAL_RETRY_SOURCES, EventStatus.NEW, null);
    }
}
