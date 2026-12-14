package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Normalizes a raw published event into a {@link PreparedEvent}: wraps
 * non-traceable events into an {@link Envelope} so delivery stays ackable, and
 * enriches envelopes with the originating service identity ({@code pubSrv}) for
 * ack filtering.
 * <p>
 * Single responsibility — event normalization. Persistence policy
 * ({@link EventRegistrar}) and lifecycle policy (the facade's skip checks) are
 * deliberately not mixed in here.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class EventPreparer {

    private static final Logger log = LoggerFactory.getLogger(EventPreparer.class);

    private static final String PUBLISHER_SERVICE_KEY = "pubSrv";

    private final String service;

    EventPreparer(String service) {
        this.service = service;
    }

    /**
     * Normalizes the event: ensures an envelope, enriches it with the service
     * identity and resolves identity/process/channels into a {@link PreparedEvent}.
     *
     * @param event the raw published event (must not be null)
     * @return the prepared event (never null)
     */
    PreparedEvent prepare(Event event) {
        return PreparedEvent.resolve(enrichWithService(ensureEnvelope(event)));
    }

    /**
     * Wraps raw non-traceable events into an {@link Envelope} before persistence.
     * <p>
     * A raw event that is not {@link TraceableEvent} cannot receive a lifecycle ack
     * from {@link EventLifecycleDispatcher}; it would stay {@link EventStatus#PUBLISHED}
     * forever and be re-published by the retry scheduler in a storm. Wrapping gives
     * the delivery an envelope identity, enriched payload metadata and documented
     * wire format, matching the {@code prepare()}-path envelope flow.
     * <p>
     * Raw {@link TraceableEvent} instances and envelopes pass through unchanged:
     * they already carry stable identifiers and consume/produce acks correctly
     * (preserves the 1.3.x wire format for those events).
     *
     * @param event the event being normalized
     * @return an envelope, or the original event if no wrapping is needed
     */
    private Event ensureEnvelope(Event event) {
        if (event instanceof Envelope<?> || event instanceof TraceableEvent) {
            return event;
        }
        log.debug("Wrapping non-traceable raw event for lifecycle tracking: {}", event.getClass().getName());
        return Envelope.of(event);
    }

    private Event enrichWithService(Event event) {
        if (StringUtils.isEmpty(service) || !(event instanceof Envelope<?> env)) {
            return event;
        }
        return env.withAdditionalMetadata(PUBLISHER_SERVICE_KEY, service);
    }
}