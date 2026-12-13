package io.github.vovten.eventflow.lifecycle.ack;

import java.util.UUID;

/**
 * A database write produced by an acknowledgment after the ack has passed the
 * service, stale and attempt filters.
 * <p>
 * Writes are immutable and carry only the data required to persist the ack:
 * the event identity and the transition-specific payload. The event type is
 * carried for debug logging only and is <b>not</b> used by any SQL statement.
 * <p>
 * The write model exists so that {@link AckWriteBatcher} can coalesce many
 * lifecycle writes into one JDBC batch and one transaction. It also carries
 * non-ack publish-result writes ({@link PublishedWrite}) and persisted-retry
 * completions ({@link CompletedWrite}) so they share the same queue
 * and worker.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public sealed interface AckWrite permits HandledWrite, AcceptedWrite, PublishedWrite, CompletedWrite {

    /**
     * Event identifier the write applies to.
     *
     * @return the event id
     */
    UUID eventId();

    /**
     * Original event type name.
     * <p>
     * Used for logging only; it is never part of a SQL statement.
     *
     * @return the event type name
     */
    String eventType();

    /**
     * 1-based attempt number the acknowledgment refers to.
     *
     * @return the attempt number
     */
    int attempt();
}
