package io.github.vovten.eventflow.lifecycle.retry.store;

import io.github.vovten.eventflow.retry.RetryKind;

import java.util.Objects;
import java.util.UUID;

/**
 * Identifies a durable retry row by event and retry domain.
 *
 * @param eventId   the event the retry row belongs to
 * @param retryKind delivery or processing
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record RetryKey(UUID eventId, RetryKind retryKind) {

    public RetryKey {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
    }
}
