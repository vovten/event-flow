package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link EventRegistrar}: the fresh-insert path, the
 * insert-or-ignore path and the existing-row reset policy for retry-eligible
 * versus manual-retry rows.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("EventRegistrar Tests")
class EventRegistrarTest {

    private static final String SERVICE = "svc";

    private InMemoryEventStore store;
    private EventRegistrar registrar;

    @BeforeEach
    void setUp() {
        store = new InMemoryEventStore();
        registrar = new EventRegistrar(store, EventLifecyclePublisher.InsertStrategy.SELECT_FIRST, SERVICE);
    }

    private PreparedEvent prepared() {
        return new EventPreparer(SERVICE).prepare(new StableEvent());
    }

    @Test
    @DisplayName("persistNewOnly inserts a fresh row as UNDEFINED")
    void persistNewOnlyInsertsUndefined() {
        PreparedEvent prepared = prepared();

        RegistrationOutcome outcome = registrar.persistNewOnly(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.REGISTERED);
        assertThat(store.findById(prepared.identity().eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("persistNewOnly leaves an existing row untouched")
    void persistNewOnlyKeepsExisting() {
        PreparedEvent prepared = prepared();
        registrar.persistNewOnly(prepared);

        RegistrationOutcome outcome = registrar.persistNewOnly(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.ALREADY_PRESENT);
    }

    @Test
    @DisplayName("persistOrReset inserts a fresh row as NEW")
    void persistOrResetInsertsNew() {
        PreparedEvent prepared = prepared();

        RegistrationOutcome outcome = registrar.persistOrReset(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.REGISTERED);
        assertThat(store.findById(prepared.identity().eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("persistOrReset resets a PUBLISHED row to NEW")
    void persistOrResetResetsPublished() {
        PreparedEvent prepared = prepared();
        registrar.persistOrReset(prepared);
        store.updateStatus(prepared.identity().eventId(), EventStatus.PUBLISHED, null);

        RegistrationOutcome outcome = registrar.persistOrReset(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.ALREADY_PRESENT);
        assertThat(store.findById(prepared.identity().eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("persistOrReset refuses to reset a terminal HANDLED row")
    void persistOrResetRejectsTerminal() {
        PreparedEvent prepared = prepared();
        registrar.persistOrReset(prepared);
        store.updateStatus(prepared.identity().eventId(), EventStatus.HANDLED, null);

        RegistrationOutcome outcome = registrar.persistOrReset(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.NOT_ELIGIBLE);
        assertThat(store.findById(prepared.identity().eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("persistOrReset resets a HANDLED row when the retry flag is set")
    void persistOrResetResetsManualRetryRow() {
        PreparedEvent prepared = prepared();
        registrar.persistOrReset(prepared);
        UUID eventId = prepared.identity().eventId();
        store.updateStatus(eventId, EventStatus.HANDLED, null);
        store.markForRetry(eventId);

        RegistrationOutcome outcome = registrar.persistOrReset(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.ALREADY_PRESENT);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("AUTO strategy uses insert-or-ignore when the store supports it")
    void autoStrategyUsesInsertOrIgnore() {
        EventStoreMock storeMock = new EventStoreMock();
        EventRegistrar autoRegistrar = new EventRegistrar(storeMock.store,
                EventLifecyclePublisher.InsertStrategy.AUTO, SERVICE);

        autoRegistrar.persistNewOnly(prepared());

        verify(storeMock.store).saveOrIgnore(any(StoredEvent.class));
        verify(storeMock.store, never()).save(any(StoredEvent.class));
    }

    @Test
    @DisplayName("AUTO strategy resets an existing row after an insert-or-ignore conflict")
    void autoStrategyResetsAfterConflict() {
        EventStoreMock storeMock = new EventStoreMock();
        PreparedEvent prepared = prepared();
        StoredEvent existing = StoredEvent.newEvent(prepared.identity().eventId(), "StableEvent",
                SERVICE, "{}", null, EventStatus.PUBLISHED);
        when(storeMock.store.saveOrIgnore(any(StoredEvent.class))).thenReturn(false);
        when(storeMock.store.findById(prepared.identity().eventId()))
                .thenReturn(java.util.Optional.of(existing));
        when(storeMock.store.transitionStatus(eq(prepared.identity().eventId()),
                any(), eq(EventStatus.NEW), eq(null))).thenReturn(true);
        EventRegistrar autoRegistrar = new EventRegistrar(storeMock.store,
                EventLifecyclePublisher.InsertStrategy.AUTO, SERVICE);

        RegistrationOutcome outcome = autoRegistrar.persistOrReset(prepared);

        assertThat(outcome).isEqualTo(RegistrationOutcome.ALREADY_PRESENT);
    }

    @Test
    @DisplayName("An insert-or-ignore conflict on a vanished row is not eligible")
    void autoStrategyConflictOnVanishedRow() {
        EventStoreMock storeMock = new EventStoreMock();
        PreparedEvent prepared = prepared();
        when(storeMock.store.saveOrIgnore(any(StoredEvent.class))).thenReturn(false);
        EventRegistrar autoRegistrar = new EventRegistrar(storeMock.store,
                EventLifecyclePublisher.InsertStrategy.AUTO, SERVICE);

        assertThat(autoRegistrar.persistOrReset(prepared))
                .isEqualTo(RegistrationOutcome.NOT_ELIGIBLE);
    }

    /** Traceable event with a fixed id, so repeated preparations share identity. */
    private record StableEvent() implements TraceableEvent {

        @Override
        public Class<?> type() {
            return StableEvent.class;
        }

        @Override
        public UUID eventId() {
            return UUID.fromString("44444444-4444-4444-4444-444444444444");
        }

        @Override
        public UUID processId() {
            return null;
        }

        @Override
        public Instant occurredAt() {
            return Instant.parse("2026-01-01T00:00:00Z");
        }
    }

    /** Container keeping the mocked store reachable for verification. */
    private static final class EventStoreMock {

        private final EventStore store = mock(EventStore.class);

        private EventStoreMock() {
            when(store.supportsInsertOrIgnore()).thenReturn(true);
        }
    }
}
