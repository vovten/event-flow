package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.ack.SuccessAck;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.test.AbstractTestEvent;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

/**
 * Characterization safety net for the {@code EventLifecyclePublisher} decomposition.
 * <p>
 * Pins the observable contract of {@code persistPhase} / {@code dispatchPhase} for
 * every {@link EventLifecyclePublisher.DispatchKind} so a move-only refactor cannot
 * drift: per-kind store state, what reaches the origin, the returned future, and the
 * "phases ≡ publish" invariant. The existing four contract test classes stay untouched;
 * this class only covers gaps they do not (phase split for PERSISTED/PLAIN/NO_DISPATCH,
 * identity stability between phases, a throwing {@code LifecycleRepository} on the async
 * path).
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("EventLifecyclePublisher phase contract Tests")
class EventLifecyclePublisherPhaseContractTest {

    private static final String SERVICE = "test-service";

    /**
     * Synchronous publisher (storeUpdater = {@code Runnable::run}) so phase tests are
     * deterministic: the post-dispatch store update completes before {@code join()}
     * returns.
     */
    private EventLifecyclePublisher syncPublisher(EventPublisher origin, EventStore store) {
        return new EventLifecyclePublisher(origin, store, SERVICE, LifecycleResolver.standard(),
                null, null, EventLifecyclePublisher.InsertStrategy.AUTO, Runnable::run);
    }

    private EventPublisher successfulOrigin(AtomicReference<Event> captured) {
        return e -> {
            captured.set(e);
            return CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
        };
    }

    private static boolean storeEmpty(EventStore store) {
        return store.findByStatuses(List.of(EventStatus.values()),
                Instant.now().plusSeconds(60), 100).isEmpty();
    }

    @Test
    @DisplayName("MANAGED: persistPhase stores NEW, dispatchPhase delivers and marks PUBLISHED")
    void managedPhaseContract() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicReference<Event> captured = new AtomicReference<>();
        EventLifecyclePublisher publisher = syncPublisher(successfulOrigin(captured), store);
        ManagedEvent event = new ManagedEvent();

        EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

        assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.MANAGED);
        assertThat(decision.dispatchEvent())
                .as("traceable event is dispatched unwrapped")
                .isSameAs(event);
        assertThat(store.findById(event.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.NEW);

        SendResults results = publisher.dispatchPhase(decision).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(captured.get()).isSameAs(event);
        assertThat(store.findById(event.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("PERSISTED: persistPhase stores UNDEFINED, dispatchPhase delivers without status tracking")
    void persistedPhaseContract() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicReference<Event> captured = new AtomicReference<>();
        EventLifecyclePublisher publisher = syncPublisher(successfulOrigin(captured), store);
        PersistedEvent event = new PersistedEvent();

        EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

        assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.PERSISTED);
        assertThat(store.findById(event.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.UNDEFINED);

        SendResults results = publisher.dispatchPhase(decision).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(captured.get()).isSameAs(event);
        assertThat(store.findById(event.eventId()).orElseThrow().status())
                .as("PERSISTED stays UNDEFINED after dispatch (ADR-0005)")
                .isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("NONE lifecycle: PLAIN decision, no persistence, original event dispatched as-is")
    void noneLifecyclePhaseContract() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicReference<Event> captured = new AtomicReference<>();
        EventLifecyclePublisher publisher = syncPublisher(successfulOrigin(captured), store);
        NoneEvent event = new NoneEvent();

        EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

        assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.PLAIN);
        assertThat(decision.dispatchEvent())
                .as("NONE event is not wrapped into an envelope")
                .isSameAs(event);

        SendResults results = publisher.dispatchPhase(decision).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(captured.get()).isSameAs(event);
        assertThat(storeEmpty(store)).isTrue();
    }

    @Test
    @DisplayName("LifecycleAckEvent: PLAIN decision, ack passes through without persistence")
    void ackEventPhaseContract() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicReference<Event> captured = new AtomicReference<>();
        EventLifecyclePublisher publisher = syncPublisher(successfulOrigin(captured), store);
        SuccessAck ack = new SuccessAck(UUID.randomUUID(), UUID.randomUUID(), "ManagedEvent", null,
                List.of(), null, Instant.now(), RetryKind.PROCESSING, 1);

        EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(ack);

        assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.PLAIN);
        assertThat(decision.dispatchEvent()).isSameAs(ack);

        publisher.dispatchPhase(decision).join();

        assertThat(captured.get()).isSameAs(ack);
        assertThat(storeEmpty(store)).isTrue();
    }

    @Test
    @DisplayName("Terminal conflict: NO_DISPATCH, origin not called, row untouched")
    void noDispatchPhaseContract() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicBoolean originCalled = new AtomicBoolean(false);
        EventPublisher origin = e -> {
            originCalled.set(true);
            return CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
        };
        EventLifecyclePublisher publisher = syncPublisher(origin, store);
        ManagedEvent event = new ManagedEvent();
        store.save(StoredEvent.newEvent(
                event.eventId(), "ManagedEvent", SERVICE, "{}", null, EventStatus.HANDLED));

        EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

        assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.NO_DISPATCH);

        SendResults results = publisher.dispatchPhase(decision).join();

        assertThat(results.isEmpty()).isTrue();
        assertThat(originCalled).as("NO_DISPATCH must not reach the transport").isFalse();
        assertThat(store.findById(event.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Raw non-traceable MANAGED: eventId is stable between persist and dispatch phases")
    void rawManagedIdStableBetweenPhases() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicReference<Event> captured = new AtomicReference<>();
        EventLifecyclePublisher publisher = syncPublisher(successfulOrigin(captured), store);
        RawManagedEvent raw = new RawManagedEvent();

        EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(raw);

        assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.MANAGED);
        assertThat(decision.dispatchEvent()).isInstanceOf(Envelope.class);
        UUID envelopeId = ((Envelope<?>) decision.dispatchEvent()).eventId();
        assertThat(store.findById(envelopeId))
                .as("persistPhase stored the row under the envelope id")
                .isPresent();
        assertThat(store.findById(envelopeId).orElseThrow().status()).isEqualTo(EventStatus.NEW);

        SendResults results = publisher.dispatchPhase(decision).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(captured.get()).isSameAs(decision.dispatchEvent());
        assertThat(store.findById(envelopeId).orElseThrow().status())
                .as("dispatchPhase updated the SAME row — no second id was invented")
                .isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("A throwing LifecycleRepository on the async path keeps a successful transport future successful")
    void repositoryThrowingInAsyncPathKeepsFutureSuccessful() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicReference<Event> captured = new AtomicReference<>();
        LifecycleRepository repository = mock(LifecycleRepository.class);
        doThrow(new RuntimeException("repository down"))
                .when(repository).onAccepted(any(UUID.class), anyInt());
        EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                successfulOrigin(captured), store, SERVICE, LifecycleResolver.standard(), repository,
                new EventLifecyclePublisherOptions(false, Duration.ofSeconds(5)),
                EventLifecyclePublisher.InsertStrategy.AUTO, Runnable::run);
        ManagedEvent event = new ManagedEvent();

        SendResults results = publisher.publish(event).join();

        assertThat(results.isAllSuccess())
                .as("a store/repository failure must not turn a successful delivery exceptional")
                .isTrue();
    }

    @Test
    @DisplayName("persistPhase + dispatchPhase is equivalent to publish for MANAGED")
    void phasesEquivalentToPublish() {
        ManagedEvent eventA = new ManagedEvent();
        AtomicReference<Event> dispatchedA = new AtomicReference<>();
        InMemoryEventStore storeA = new InMemoryEventStore();
        syncPublisher(successfulOrigin(dispatchedA), storeA).publish(eventA).join();

        ManagedEvent eventB = new ManagedEvent();
        AtomicReference<Event> dispatchedB = new AtomicReference<>();
        InMemoryEventStore storeB = new InMemoryEventStore();
        EventLifecyclePublisher publisherB = syncPublisher(successfulOrigin(dispatchedB), storeB);
        EventLifecyclePublisher.PersistDecision decision = publisherB.persistPhase(eventB);
        publisherB.dispatchPhase(decision).join();

        assertThat(dispatchedA.get()).isSameAs(eventA);
        assertThat(dispatchedB.get()).isSameAs(eventB);
        assertThat(storeA.findById(eventA.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.PUBLISHED);
        assertThat(storeB.findById(eventB.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.PUBLISHED);
    }

    // -------------------------------------------------------
    // Test fixtures
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    private static final class ManagedEvent extends AbstractTestEvent {
        @Override
        public Class<? extends Event> type() {
            return ManagedEvent.class;
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.PERSISTED)
    private static final class PersistedEvent extends AbstractTestEvent {
        @Override
        public Class<? extends Event> type() {
            return PersistedEvent.class;
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.NONE)
    private static final class NoneEvent implements Event {
        @Override
        public Class<?> type() {
            return NoneEvent.class;
        }
    }

    /** Non-traceable MANAGED event: exercises the envelope-wrapping path. */
    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    private static final class RawManagedEvent implements Event {
        @Override
        public Class<?> type() {
            return RawManagedEvent.class;
        }
    }
}