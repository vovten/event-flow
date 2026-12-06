package io.github.vovten.eventflow.lifecycle.ack;

import java.util.Objects;
import java.util.UUID;

/**
 * Write produced by a successful lifecycle-managed publish: move the event to
 * {@code PUBLISHED} while it is still {@code NEW} or {@code FAILED}.
 * <p>
 * This is not an acknowledgment. It is a publish-result write that shares the
 * {@link AckWriteBatcher} so post-publish status updates are coalesced with
 * acknowledgment transitions. It is never subject to the stale-ack check: the
 * conditional status transition already protects against late results.
 * <p>
 * The event type and attempt are carried for debug logging only and are not
 * used by any SQL statement.
 *
 * @param eventId   the event to update
 * @param eventType the original event type, used for logging only
 * @param attempt   the publish attempt, used for logging only
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record PublishedWrite(UUID eventId, String eventType, int attempt) implements AckWrite {

    public PublishedWrite {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(eventType, "eventType must not be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
    }
}
