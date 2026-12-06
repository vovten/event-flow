package io.github.vovten.eventflow.lifecycle.ack;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Ack write produced by an {@link AcceptedAck}: move the event to
 * {@code ACCEPTED}, clear its delivery retry row and optionally seed a
 * processing-timeout watchdog row.
 *
 * @param eventId            the event to update
 * @param eventType          the original event type, used for logging only
 * @param attempt            the accepted delivery attempt
 * @param service            owning service used for the watchdog row, may be null
 * @param processingDeadline when the processing watchdog should fire, or null
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record AcceptedWrite(UUID eventId, String eventType, int attempt,
                            String service, Instant processingDeadline) implements AckWrite {

    public AcceptedWrite {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
    }
}
