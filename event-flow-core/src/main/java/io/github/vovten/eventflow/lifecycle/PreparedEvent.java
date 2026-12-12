package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.util.EventUtils;

import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Normalized event ready for persistence and dispatch: the event to deliver,
 * its resolved {@link EventIdentity}, process id and routing channels held in
 * domain form.
 * <p>
 * Information Expert for event identity and routing metadata. The single
 * boundary method {@link #toStoredEvent(String, EventStatus)} is the only place
 * where the domain representation is converted to the storage format (JSON
 * payload, comma-joined channel names); everything else stays typed.
 *
 * @param dispatchEvent the event passed to the dispatch phase (enriched, wrapped)
 * @param identity      resolved event identity
 * @param processId     process id, or {@code null} when the event is not traceable
 * @param channels      routing channels in domain form; empty for non-envelope events
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
record PreparedEvent(Event dispatchEvent, EventIdentity identity, UUID processId,
                     List<Class<? extends EventChannel>> channels) {

    /**
     * Resolves a prepared event from an already normalized (enriched/wrapped)
     * event.
     *
     * @param event the normalized event (must not be null)
     * @return the prepared event (never null)
     */
    static PreparedEvent resolve(Event event) {
        List<Class<? extends EventChannel>> channels =
                event instanceof Envelope<?> envelope ? envelope.channels() : List.of();
        return new PreparedEvent(event, EventIdentity.of(event), resolveProcessId(event), channels);
    }

    /**
     * Converts this prepared event to its storage representation. Channel names
     * are persisted only for envelope events (matching the wire-format rule that
     * plain events carry no channel routing metadata); other events persist
     * {@code null}.
     *
     * @param service the originating service name for ack filtering
     * @param status  the initial lifecycle status
     * @return the stored event (never null)
     */
    StoredEvent toStoredEvent(String service, EventStatus status) {
        String channelsColumn = dispatchEvent instanceof Envelope<?>
                ? joinChannelNames(channels)
                : null;
        return StoredEvent.newEvent(identity.eventId(), identity.eventType(), service,
                EventUtils.toJson(dispatchEvent), channelsColumn, processId, status);
    }

    private static UUID resolveProcessId(Event event) {
        if (event instanceof TraceableEvent traceable) {
            return traceable.processId();
        }
        return null;
    }

    private static String joinChannelNames(List<Class<? extends EventChannel>> channels) {
        return channels.stream().map(Class::getName).collect(Collectors.joining(","));
    }
}