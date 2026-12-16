package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link EventIdentity}: the single identity-resolution rule
 * shared by {@link PreparedEvent} and {@link PublishAttempt}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("EventIdentity Tests")
class EventIdentityTest {

    @Test
    @DisplayName("A traceable event keeps its own eventId")
    void traceableEventKeepsId() {
        TraceablePayload event = new TraceablePayload("v");

        assertThat(EventIdentity.of(event).eventId()).isEqualTo(event.eventId());
    }

    @Test
    @DisplayName("A traceable event reports its own simple name")
    void traceableEventReportsOwnType() {
        assertThat(EventIdentity.of(new TraceablePayload("v")).eventType())
                .isEqualTo("TraceablePayload");
    }

    @Test
    @DisplayName("An envelope reports the payload's simple name, not its own")
    void envelopeReportsPayloadType() {
        Envelope<TraceablePayload> envelope = Envelope.of(new TraceablePayload("v"));

        assertThat(EventIdentity.of(envelope).eventType()).isEqualTo("TraceablePayload");
    }

    @Test
    @DisplayName("An envelope keeps its own eventId")
    void envelopeKeepsId() {
        Envelope<PlainEvent> envelope = Envelope.of(new PlainEvent());

        assertThat(EventIdentity.of(envelope).eventId()).isEqualTo(envelope.eventId());
    }

    @Test
    @DisplayName("A plain event gets a generated eventId")
    void plainEventGetsFreshId() {
        PlainEvent event = new PlainEvent();

        EventIdentity first = EventIdentity.of(event);
        EventIdentity second = EventIdentity.of(event);

        assertThat(first.eventId()).isNotNull();
        assertThat(first.eventId()).isNotEqualTo(second.eventId());
    }

    @Test
    @DisplayName("A plain event reports its own simple name")
    void plainEventReportsOwnType() {
        assertThat(EventIdentity.of(new PlainEvent()).eventType()).isEqualTo("PlainEvent");
    }

    /** Plain event: no identity of its own. */
    private static final class PlainEvent implements Event {

        @Override
        public Class<?> type() {
            return PlainEvent.class;
        }

        @Override
        public EventLifecycle lifecycle() {
            return EventLifecycle.PERSISTED;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(BroadcastEventChannel.class);
        }
    }

    /** Traceable event that is not an envelope. */
    private record TraceablePayload(String value) implements TraceableEvent {

        @Override
        public Class<?> type() {
            return TraceablePayload.class;
        }

        @Override
        public UUID eventId() {
            return UUID.fromString("11111111-1111-1111-1111-111111111111");
        }

        @Override
        public UUID processId() {
            return UUID.fromString("22222222-2222-2222-2222-222222222222");
        }

        @Override
        public Instant occurredAt() {
            return Instant.parse("2026-01-01T00:00:00Z");
        }
    }
}
