package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;

import java.util.UUID;

/**
 * Resolved event identity: the stable {@code eventId} and the human-readable
 * {@code eventType} used for diagnostics, lifecycle acknowledgments and
 * publish-failure reporting.
 * <p>
 * Single source of identity resolution for {@link PreparedEvent} and
 * (later) {@code PublishAttempt}, so the two never drift apart. Resolution is
 * deterministic for the {@link Envelope}/{@link TraceableEvent} events that
 * reach the persist/dispatch phases; the {@link UUID#randomUUID()} fallback
 * only applies to raw non-traceable events, which the preparer wraps before
 * persistence.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
record EventIdentity(UUID eventId, String eventType) {

    /**
     * Resolves the identity of an event: a traceable event keeps its own id,
     * an envelope reports its payload's simple name, any other event reports
     * its own simple name.
     *
     * @param event the event to resolve (must not be null)
     * @return the resolved identity (never null)
     */
    static EventIdentity of(Event event) {
        return new EventIdentity(resolveEventId(event), resolveEventType(event));
    }

    private static UUID resolveEventId(Event event) {
        if (event instanceof TraceableEvent traceable) {
            return traceable.eventId();
        }
        return UUID.randomUUID();
    }

    private static String resolveEventType(Event event) {
        if (event instanceof Envelope<?> envelope) {
            return envelope.payload().getClass().getSimpleName();
        }
        return event.getClass().getSimpleName();
    }
}