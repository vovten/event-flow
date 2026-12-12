package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.retry.RetryMetadata;

/**
 * A single publish attempt: the resolved {@link EventIdentity}, the retry
 * attempt number and whether the attempt carries a retry context. It replaces
 * the {@code (eventId, eventType, attempt, schedulerInitiated)} parameter clump
 * threaded through the dispatch and result-recording paths.
 * <p>
 * {@code retryContextPresent} corresponds to the former {@code schedulerInitiated}
 * flag: it records that the attempt carries retry context, not that a scheduler
 * definitely launched it. The mapping is preserved for 1:1 behaviour.
 *
 * @param identity             resolved event identity
 * @param attempt              retry attempt number (defaults to {@code 1} without retry context)
 * @param retryContextPresent  whether the event carries a retry context
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
record PublishAttempt(EventIdentity identity, int attempt, boolean retryContextPresent) {

    /**
     * Builds an attempt from the event dispatched by a phase, resolving its
     * identity and reading the retry metadata.
     *
     * @param event the dispatched event (must not be null)
     * @return the publish attempt (never null)
     */
    static PublishAttempt from(Event event) {
        return new PublishAttempt(EventIdentity.of(event),
                RetryMetadata.attempt(event), RetryMetadata.hasContext(event));
    }
}