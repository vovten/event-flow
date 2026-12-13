package io.github.vovten.eventflow.lifecycle.ack;

import java.util.Objects;
import java.util.UUID;

/**
 * Write produced by a successful {@code PERSISTED}-lifecycle publish: the event
 * keeps {@code UNDEFINED} and only its {@code updated_at} marker is refreshed.
 * <p>
 * Before this write existed, the persisted-retry completion updated the store
 * directly on the store-updater executor: one connection, one transaction and
 * one commit per event. Because {@code synchronous_commit=on}, that cost one
 * WAL fsync per event and capped persisted throughput far below the managed
 * path. Routing the completion through the {@link AckWriteBatcher} coalesces
 * those touches into the same JDBC batch as acknowledgment transitions, so the
 * per-event commit (and its fsync) disappears.
 * <p>
 * This is not an acknowledgment and never changes the status. It carries no
 * attempt because the update is unconditional on the current status, exactly
 * like the direct {@code updateStatus(eventId, UNDEFINED, null)} call it
 * replaces. The event type is carried for debug logging only.
 *
 * @param eventId   the event whose completion marker is refreshed
 * @param eventType the original event type, used for logging only
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record CompletedWrite(UUID eventId, String eventType) implements AckWrite {

    public CompletedWrite {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
    }

    /**
     * The persisted completion is unconditional, so no attempt is meaningful.
     * {@code 1} keeps the {@link AckWrite} contract without affecting SQL.
     *
     * @return always {@code 1}
     */
    @Override
    public int attempt() {
        return 1;
    }
}
