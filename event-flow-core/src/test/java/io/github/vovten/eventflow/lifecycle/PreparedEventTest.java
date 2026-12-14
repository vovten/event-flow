package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link PreparedEvent}: the storage boundary method that is the
 * only place where the domain representation becomes the persisted format.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("PreparedEvent Tests")
class PreparedEventTest {

    private static final String SERVICE = "svc";

    @Test
    @DisplayName("resolve() keeps the event, identity, process id and channels")
    void resolveKeepsDomainData() {
        UUID processId = UUID.fromString("66666666-6666-6666-6666-666666666666");
        Envelope<Payload> envelope = new Envelope<>(UUID.randomUUID(), processId,
                Instant.parse("2026-01-01T00:00:00Z"), new Payload("v"), null);

        PreparedEvent prepared = PreparedEvent.resolve(envelope);

        assertThat(prepared.dispatchEvent()).isSameAs(envelope);
        assertThat(prepared.identity().eventId()).isEqualTo(envelope.eventId());
        assertThat(prepared.identity().eventType()).isEqualTo("Payload");
        assertThat(prepared.processId()).isEqualTo(processId);
        assertThat(prepared.channels()).containsExactly(BroadcastEventChannel.class);
    }

    @Test
    @DisplayName("A non-envelope event resolves no channels and no process id")
    void nonEnvelopeHasNoRouting() {
        PreparedEvent prepared = PreparedEvent.resolve(new Payload("v"));

        assertThat(prepared.channels()).isEmpty();
        assertThat(prepared.processId()).isNull();
    }

    @Test
    @DisplayName("toStoredEvent persists the JSON payload and the requested status")
    void toStoredEventMapsFields() {
        Envelope<Payload> envelope = Envelope.of(new Payload("v"));

        StoredEvent stored = PreparedEvent.resolve(envelope)
                .toStoredEvent(SERVICE, EventStatus.NEW);

        assertThat(stored.eventId()).isEqualTo(envelope.eventId());
        assertThat(stored.eventType()).isEqualTo("Payload");
        assertThat(stored.service()).isEqualTo(SERVICE);
        assertThat(stored.status()).isEqualTo(EventStatus.NEW);
        assertThat(stored.payload()).contains("v");
    }

    @Test
    @DisplayName("toStoredEvent joins envelope channel names for the channels column")
    void toStoredEventJoinsChannels() {
        Envelope<Payload> envelope = Envelope.of(new Payload("v"),
                BroadcastEventChannel.class, BroadcastEventChannel.class);

        StoredEvent stored = PreparedEvent.resolve(envelope)
                .toStoredEvent(SERVICE, EventStatus.NEW);

        assertThat(stored.channels()).isEqualTo(
                BroadcastEventChannel.class.getName() + "," + BroadcastEventChannel.class.getName());
    }

    @Test
    @DisplayName("toStoredEvent leaves the channels column null for non-envelope events")
    void toStoredEventNullsChannelsForPlainEvents() {
        StoredEvent stored = PreparedEvent.resolve(new Payload("v"))
                .toStoredEvent(SERVICE, EventStatus.UNDEFINED);

        assertThat(stored.channels()).isNull();
        assertThat(stored.status()).isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("toStoredEvent preserves the process id")
    void toStoredEventKeepsProcessId() {
        UUID processId = UUID.fromString("77777777-7777-7777-7777-777777777777");
        Envelope<Payload> envelope = new Envelope<>(UUID.randomUUID(), processId,
                Instant.parse("2026-01-01T00:00:00Z"), new Payload("v"), null);

        assertThat(PreparedEvent.resolve(envelope).toStoredEvent(SERVICE, EventStatus.NEW).processId())
                .isEqualTo(processId);
    }

    /** Traceable payload used for both envelope and raw cases. */
    private record Payload(String value) implements TraceableEvent {

        @Override
        public Class<?> type() {
            return Payload.class;
        }

        @Override
        public UUID eventId() {
            return UUID.fromString("88888888-8888-8888-8888-888888888888");
        }

        @Override
        public UUID processId() {
            return null;
        }

        @Override
        public Instant occurredAt() {
            return Instant.parse("2026-01-01T00:00:00Z");
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(BroadcastEventChannel.class);
        }
    }
}
