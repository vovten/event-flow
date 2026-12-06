package io.github.vovten.eventflow.lifecycle.store.db;

import io.github.vovten.eventflow.lifecycle.store.EventStatus;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * A conditional status transition to be applied in a JDBC batch.
 * <p>
 * Mirrors the per-item
 * {@link JdbcEventStore#transitionStatus(java.sql.Connection, UUID, Set, EventStatus, String)}
 * call: the update only applies when the current status is one of
 * {@code allowedSources}.
 *
 * @param eventId        the event to update
 * @param allowedSources current statuses from which the transition is allowed
 * @param target         the new status
 * @param errorDetails   optional error details
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record StatusTransition(
        UUID eventId,
        Set<EventStatus> allowedSources,
        EventStatus target,
        String errorDetails
) {

    public StatusTransition {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(allowedSources, "allowedSources must not be null");
        Objects.requireNonNull(target, "target must not be null");
        allowedSources = Set.copyOf(allowedSources);
    }
}
