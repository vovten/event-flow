package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.ack.CompletedWrite;
import io.github.vovten.eventflow.lifecycle.ack.PublishedWrite;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * Records publish-result status transitions in the {@link EventStore}: the
 * published marker (directly or through the write batcher), a failed marker and
 * the persisted-retry completion. It knows nothing about retry routing or
 * partial-delivery policy — that composition belongs to
 * {@link DeliveryRetryCoordinator}.
 * <p>
 * The published write and the persisted-retry completion are direct or batched
 * via a {@link PublishedWriter} / {@link CompletionWriter} strategy chosen once
 * in the {@link #create} composition root, so {@link #markPublished} and
 * {@link #completePersistedRetry} carry no {@code null} branch.
 * {@code AckWriteBatcher.submit} already applies a write synchronously after
 * close, so no special case is needed here, and no drain barrier is introduced
 * (the semantics are unchanged).
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class StatusWriter {

    private static final Logger log = LoggerFactory.getLogger(StatusWriter.class);

    /**
     * Statuses from which the result of the current publish may update the
     * event. A late publish result must not overwrite {@code ACCEPTED},
     * {@code HANDLED} or {@code DEAD}.
     */
    private static final Set<EventStatus> PUBLISH_RESULT_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.FAILED);

    private final EventStore eventStore;
    private final PublishedWriter publishedWriter;
    private final CompletionWriter completionWriter;

    private StatusWriter(EventStore eventStore, PublishedWriter publishedWriter,
                         CompletionWriter completionWriter) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.publishedWriter = Objects.requireNonNull(publishedWriter, "publishedWriter must not be null");
        this.completionWriter = Objects.requireNonNull(completionWriter,
                "completionWriter must not be null");
    }

    /**
     * Composition root: chooses the batched or direct write strategies.
     * The only {@code null} check is here, at the boundary — never in behaviour.
     *
     * @param eventStore the event store (must not be null)
     * @param batcher    the write batcher, or {@code null} for direct writes
     * @return a status writer (never null)
     */
    static StatusWriter create(EventStore eventStore, AckWriteBatcher batcher) {
        Objects.requireNonNull(eventStore, "eventStore must not be null");
        return batcher != null
                ? new StatusWriter(eventStore, batchedWriter(batcher), batchedCompletion(batcher))
                : new StatusWriter(eventStore, directWriter(eventStore),
                        directCompletion(eventStore));
    }

    /**
     * Marks a successfully published event, batched or directly.
     *
     * @param eventId   the event identifier
     * @param eventType the event type for diagnostics
     * @param attempt   the retry attempt number
     */
    void markPublished(UUID eventId, String eventType, int attempt) {
        publishedWriter.write(eventId, eventType, attempt);
    }

    /**
     * Marks a publish failure as {@code FAILED}.
     *
     * @param eventId      the event identifier
     * @param errorMessage the failure message recorded on the event
     * @return {@code true} when the transition was applied, {@code false} when a
     *         late result was ignored (status already newer or terminal)
     */
    boolean markFailed(UUID eventId, String errorMessage) {
        return eventStore.transitionStatus(
                eventId, PUBLISH_RESULT_SOURCES, EventStatus.FAILED, errorMessage);
    }

    /**
     * Completes a persisted-retry publish: the event stays {@code UNDEFINED}.
     * <p>
     * Batched when a write batcher is configured. The direct variant ran one
     * transaction and one WAL fsync per event, which capped the PERSISTED
     * lifecycle at roughly half the throughput of the managed one.
     *
     * @param eventId   the event identifier
     * @param eventType the event type for diagnostics
     */
    void completePersistedRetry(UUID eventId, String eventType) {
        completionWriter.write(eventId, eventType);
    }

    private static PublishedWriter batchedWriter(AckWriteBatcher batcher) {
        return (eventId, eventType, attempt) -> {
            batcher.submit(new PublishedWrite(eventId, eventType, attempt));
            log.debug("Event {} publish result queued for batched persistence ({})", eventId, eventType);
        };
    }

    private static PublishedWriter directWriter(EventStore eventStore) {
        return (eventId, eventType, attempt) -> {
            boolean applied = eventStore.transitionStatus(
                    eventId, PUBLISH_RESULT_SOURCES, EventStatus.PUBLISHED, null);
            if (applied) {
                log.debug("Event published successfully: {}", eventId);
            } else {
                log.debug("Ignoring late publish success for event {}: "
                        + "status is already newer or terminal", eventId);
            }
        };
    }

    private static CompletionWriter batchedCompletion(AckWriteBatcher batcher) {
        return (eventId, eventType) -> {
            batcher.submit(new CompletedWrite(eventId, eventType));
            log.debug("Event {} persisted-retry completion queued for batched persistence ({})",
                    eventId, eventType);
        };
    }

    private static CompletionWriter directCompletion(EventStore eventStore) {
        return (eventId, eventType) -> {
            try {
                eventStore.updateStatus(eventId, EventStatus.UNDEFINED, null);
            } catch (java.util.NoSuchElementException e) {
                log.debug("Persisted-retry completion for unknown event {}: {}", eventId, e.getMessage());
            }
        };
    }

    /**
     * Strategy for writing the persisted-retry completion — batched (queue a
     * {@link CompletedWrite}) or direct (an unconditional update).
     */
    @FunctionalInterface
    interface CompletionWriter {
        /**
         * Writes the completion marker for one event.
         *
         * @param eventId   the event identifier
         * @param eventType the event type
         */
        void write(UUID eventId, String eventType);
    }

    /**
     * Strategy for writing the published marker — batched (queue a
     * {@link PublishedWrite}) or direct (a guarded status transition).
     */
    @FunctionalInterface
    interface PublishedWriter {
        /**
         * Writes the published marker for one event.
         *
         * @param eventId   the event identifier
         * @param eventType the event type
         * @param attempt   the retry attempt number
         */
        void write(UUID eventId, String eventType, int attempt);
    }
}