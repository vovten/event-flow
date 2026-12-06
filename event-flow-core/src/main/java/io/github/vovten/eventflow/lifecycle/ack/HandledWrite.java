package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.retry.RetryKind;

import java.util.Objects;
import java.util.UUID;

/**
 * Ack write produced by a {@link SuccessAck}: move the event to
 * {@code HANDLED} and clear its retry rows.
 *
 * @param eventId   the event to update
 * @param eventType the original event type, used for logging only
 * @param attempt   the attempt number that succeeded
 * @param retryKind retry domain of the successful attempt, used for logging only
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record HandledWrite(UUID eventId, String eventType, int attempt,
                           RetryKind retryKind) implements AckWrite {

    public HandledWrite {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
    }
}
