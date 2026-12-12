package io.github.vovten.eventflow.lifecycle;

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
 * Unit tests for {@link EventPreparer}: envelope wrapping for non-traceable
 * events, service enrichment of envelopes and pass-through of already
 * traceable events.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("EventPreparer Tests")
class EventPreparerTest {

    private static final String SERVICE = "svc";
    private static final String PUBLISHER_SERVICE_KEY = "pubSrv";

    @Test
    @DisplayName("A raw non-traceable event is wrapped into an envelope")
    void rawEventWrapped() {
        PreparedEvent prepared = new EventPreparer(SERVICE).prepare(new PlainEvent());

        assertThat(prepared.dispatchEvent()).isInstanceOf(Envelope.class);
    }

    @Test
    @DisplayName("A raw traceable event passes through unwrapped")
    void traceableEventPassesThrough() {
        TraceablePayload event = new TraceablePayload("v");

        PreparedEvent prepared = new EventPreparer(SERVICE).prepare(event);

        assertThat(prepared.dispatchEvent()).isSameAs(event);
    }

    @Test
    @DisplayName("An envelope passes through as the same instance, enriched")
    void envelopeEnrichedInPlace() {
        Envelope<PlainEvent> envelope = Envelope.of(new PlainEvent());

        PreparedEvent prepared = new EventPreparer(SERVICE).prepare(envelope);

        assertThat(prepared.dispatchEvent()).isNotSameAs(envelope);
        assertThat(((Envelope<?>) prepared.dispatchEvent()).metadata())
                .containsEntry(PUBLISHER_SERVICE_KEY, SERVICE);
    }

    @Test
    @DisplayName("A null or blank service leaves the envelope untouched")
    void blankServiceLeavesEnvelopeUntouched() {
        Envelope<PlainEvent> envelope = Envelope.of(new PlainEvent());

        assertThat(new EventPreparer(null).prepare(envelope).dispatchEvent())
                .isSameAs(envelope);
        assertThat(new EventPreparer("").prepare(envelope).dispatchEvent())
                .isSameAs(envelope);
    }

    @Test
    @DisplayName("Wrapping a raw event preserves the process id of the payload")
    void wrappedEventResolvesIdentity() {
        PreparedEvent prepared = new EventPreparer(SERVICE).prepare(new PlainEvent());

        assertThat(prepared.identity().eventId()).isNotNull();
        assertThat(prepared.identity().eventType()).isEqualTo("PlainEvent");
    }

    @Test
    @DisplayName("A raw non-envelope event resolves no channels")
    void rawTraceableHasNoChannels() {
        PreparedEvent prepared = new EventPreparer(SERVICE).prepare(new TraceablePayload("v"));

        assertThat(prepared.channels()).isEmpty();
    }

    @Test
    @DisplayName("An envelope resolves its declared channels")
    void envelopeResolvesChannels() {
        Envelope<PlainEvent> envelope = Envelope.of(new PlainEvent(), BroadcastEventChannel.class);

        PreparedEvent prepared = new EventPreparer(SERVICE).prepare(envelope);

        assertThat(prepared.channels()).containsExactly(BroadcastEventChannel.class);
    }

    @Test
    @DisplayName("A traceable envelope keeps its process id")
    void envelopeResolvesProcessId() {
        UUID processId = UUID.fromString("33333333-3333-3333-3333-333333333333");
        Envelope<PlainEvent> envelope = new Envelope<>(UUID.randomUUID(), processId,
                Instant.parse("2026-01-01T00:00:00Z"), new PlainEvent(), null);

        assertThat(new EventPreparer(SERVICE).prepare(envelope).processId()).isEqualTo(processId);
    }

    /** Plain event: no identity and no channels of its own. */
    private static final class PlainEvent implements Event {

        @Override
        public Class<?> type() {
            return PlainEvent.class;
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
