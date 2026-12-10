package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.test.TestEvent;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@DisplayName("PersistOnlyEventPublisher Tests")
class PersistOnlyEventPublisherTest {

    private InMemoryEventStore store;
    private AtomicBoolean sendCalled;
    private PersistOnlyEventPublisher publisher;

    @BeforeEach
    void setUp() {
        store = new InMemoryEventStore();
        sendCalled = new AtomicBoolean(false);
        OutTransport transport = new OutTransport() {
            @Override
            public String name() {
                return "test-transport";
            }

            @Override
            public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                sendCalled.set(true);
                return CompletableFuture.completedFuture(SendResult.success("test-destination"));
            }
        };
        EventChannel channel = new InternalEventChannel(transport);
        ChannelEventPublisher channelPublisher = new ChannelEventPublisher(List.of(channel));
        EventLifecyclePublisher lifecyclePublisher =
                new EventLifecyclePublisher(channelPublisher, store, "test-service");
        publisher = new PersistOnlyEventPublisher(lifecyclePublisher);
    }

    @Test
    @DisplayName("MANAGED: persists the intent as NEW and completes with the fact of persistence, without dispatching")
    void managedEventIsPersistedWithoutDispatch() {
        ManagedAnnotatedEvent event = new ManagedAnnotatedEvent();

        CompletableFuture<SendResults> future = publisher.publish(event);

        assertThat(future)
                .as("The MANAGED future must complete immediately — persist fact, not delivery")
                .isDone();
        assertThat(future.join().isEmpty())
                .as("The MANAGED future completes with empty results");
        assertThat(sendCalled)
                .as("MANAGED events must not be dispatched on publish in POLLING mode; the relay delivers them")
                .isFalse();
        List<StoredEvent> rows = store.findByStatuses(
                List.of(EventStatus.NEW), Instant.now().plusSeconds(1), 10);
        assertThat(rows).hasSize(1);
    }

    @Test
    @DisplayName("PERSISTED: persists the UNDEFINED row and dispatches immediately because the relay never delivers UNDEFINED")
    void persistedEventIsDispatchedImmediately() {
        TestEvent event = TestEvent.create("persisted");

        SendResults results = publisher.publish(event).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(sendCalled).isTrue();
        StoredEvent persisted = store.findById(event.eventId()).orElseThrow();
        assertThat(persisted.status())
                .as("PERSISTED events keep their UNDEFINED terminal row")
                .isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("NONE lifecycle: dispatches immediately without persisting a row")
    void noneEventIsDispatchedWithoutRow() {
        NoneAnnotatedEvent event = new NoneAnnotatedEvent();

        SendResults results = publisher.publish(event).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(sendCalled).isTrue();
        assertThat(store.findByStatuses(
                List.of(EventStatus.NEW), Instant.now().plusSeconds(1), 10)).isEmpty();
    }

    @Test
    @DisplayName("NO_DISPATCH: a terminal row is not reset and the event is not dispatched")
    void terminalRowIsNotRedispatched() {
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.ManagedEvent", "test-service", "{}", null));
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        Envelope<ManagedAnnotatedEvent> envelope = Envelope.builder(new ManagedAnnotatedEvent())
                .eventId(eventId)
                .build();

        CompletableFuture<SendResults> future = publisher.publish(envelope);

        assertThat(future).isDone();
        assertThat(sendCalled).isFalse();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("A persist failure propagates to the caller so the business transaction rolls back")
    void persistFailurePropagatesToCaller() {
        EventStore failingStore = mock(EventStore.class);
        when(failingStore.findById(any())).thenThrow(new IllegalStateException("db down"));
        ChannelEventPublisher channelPublisher = new ChannelEventPublisher(List.of(
                new InternalEventChannel(noopTransport())));
        EventLifecyclePublisher lifecyclePublisher =
                new EventLifecyclePublisher(channelPublisher, failingStore, "test-service");
        PersistOnlyEventPublisher failingPublisher = new PersistOnlyEventPublisher(lifecyclePublisher);

        assertThatThrownBy(() -> failingPublisher.publish(new ManagedAnnotatedEvent()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("db down");
    }

    @Test
    @DisplayName("The MANAGED future completes even though no delivery was attempted or awaited")
    void managedFutureDoesNotWaitForDelivery() {
        OutTransport hangingTransport = new OutTransport() {
            @Override
            public String name() {
                return "hanging";
            }

            @Override
            public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                return new CompletableFuture<>(); // never completes
            }
        };
        ChannelEventPublisher channelPublisher =
                new ChannelEventPublisher(List.of(new InternalEventChannel(hangingTransport)));
        EventLifecyclePublisher lifecyclePublisher =
                new EventLifecyclePublisher(channelPublisher, store, "test-service");
        PersistOnlyEventPublisher pollingPublisher = new PersistOnlyEventPublisher(lifecyclePublisher);

        CompletableFuture<SendResults> future = pollingPublisher.publish(new ManagedAnnotatedEvent());

        assertThat(future).isDone();
        assertThat(future.isCompletedExceptionally()).isFalse();
        assertThat(future.join().isEmpty()).isTrue();
    }

    private static OutTransport noopTransport() {
        return new OutTransport() {
            @Override
            public String name() {
                return "test-transport";
            }

            @Override
            public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                return CompletableFuture.completedFuture(SendResult.success("test-destination"));
            }
        };
    }

    // -------------------------------------------------------
    // Inner fixtures
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    static class ManagedAnnotatedEvent {
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.NONE)
    static class NoneAnnotatedEvent {
    }
}