package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Constructor matrix for {@link EventLifecyclePublisher}: every overload must
 * fold its positional arguments into the same configuration object and produce
 * the same observable behaviour. Guards the plan's "constructor → config field"
 * table and the delegating-shim contract.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("EventLifecyclePublisher constructor matrix")
class EventLifecyclePublisherConstructorTest {

    private static final String SERVICE = "test-service";

    private final Executor direct = Runnable::run;

    private InMemoryEventStore store;
    private ManagedEvent event;

    @BeforeEach
    void setUp() {
        store = new InMemoryEventStore();
        event = new ManagedEvent();
    }

    private static EventPublisher origin() {
        return e -> CompletableFuture.completedFuture(
                SendResults.of(List.of(SendResult.success("dest"))));
    }

    /**
     * Publishes through the given constructor and asserts the full MANAGED
     * lifecycle produced the expected terminal status.
     *
     * @param factory constructor under test
     */
    private void assertManagedLifecycle(Function<EventPublisher, EventLifecyclePublisher> factory) {
        factory.apply(origin()).publish(event).join();

        StoredEvent stored = store.findById(event.eventId()).orElseThrow();
        assertThat(stored.status()).isEqualTo(EventStatus.PUBLISHED);
        assertThat(stored.eventType()).isEqualTo("ManagedEvent");
        assertThat(stored.service()).isEqualTo(SERVICE);
    }

    @Test
    @DisplayName("3-arg constructor applies standard defaults")
    void threeArg() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE));
    }

    @Test
    @DisplayName("4-arg constructor with insert strategy")
    void fourArgInsertStrategy() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                EventLifecyclePublisher.InsertStrategy.SELECT_FIRST));
    }

    @Test
    @DisplayName("4-arg constructor with lifecycle resolver")
    void fourArgResolver() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard()));
    }

    @Test
    @DisplayName("5-arg constructor with resolver and insert strategy")
    void fiveArgResolverAndStrategy() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard(), EventLifecyclePublisher.InsertStrategy.AUTO));
    }

    @Test
    @DisplayName("5-arg retry-aware constructor")
    void fiveArgRetry() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                mock(LifecycleRepository.class), options()));
    }

    @Test
    @DisplayName("6-arg retry-aware constructor with insert strategy")
    void sixArgRetry() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                mock(LifecycleRepository.class), options(),
                EventLifecyclePublisher.InsertStrategy.SELECT_FIRST));
    }

    @Test
    @DisplayName("6-arg constructor with resolver and retry routing")
    void sixArgResolverRetry() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard(), mock(LifecycleRepository.class), options()));
    }

    @Test
    @DisplayName("7-arg constructor with resolver, retry routing and insert strategy")
    void sevenArg() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard(), mock(LifecycleRepository.class), options(),
                EventLifecyclePublisher.InsertStrategy.AUTO));
    }

    @Test
    @DisplayName("8-arg constructor with caller-supplied store executor")
    void eightArg() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard(), mock(LifecycleRepository.class), options(),
                EventLifecyclePublisher.InsertStrategy.AUTO, direct));
    }

    @Test
    @DisplayName("9-arg constructor with publish-result batcher")
    void nineArg() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard(), mock(LifecycleRepository.class), options(),
                EventLifecyclePublisher.InsertStrategy.AUTO, direct, null));
    }

    @Test
    @DisplayName("10-arg constructor with publish-failure listener")
    void tenArg() {
        assertManagedLifecycle(o -> new EventLifecyclePublisher(o, store, SERVICE,
                LifecycleResolver.standard(), mock(LifecycleRepository.class), options(),
                EventLifecyclePublisher.InsertStrategy.AUTO, direct, null,
                PublishFailureListener.none()));
    }

    @Test
    @DisplayName("Configuration-based constructor is the canonical path")
    void configConstructor() {
        EventLifecyclePublisherConfig config = EventLifecyclePublisherConfig.builder()
                .origin(origin())
                .eventStore(store)
                .service(SERVICE)
                .storeUpdater(direct)
                .build();

        new EventLifecyclePublisher(config).publish(event).join();

        assertThat(store.findById(event.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("A blank service with retry routing is rejected by the delegated config")
    void blankServiceWithRetryRejected() {
        assertThatThrownBy(() -> new EventLifecyclePublisher(origin(), store, " ",
                LifecycleResolver.standard(), mock(LifecycleRepository.class), options()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("service must not be blank");
    }

    @Test
    @DisplayName("A repository without options is rejected by the delegated config")
    void repositoryWithoutOptionsRejected() {
        assertThatThrownBy(() -> new EventLifecyclePublisher(origin(), store, SERVICE,
                LifecycleResolver.standard(), mock(LifecycleRepository.class), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("both set or both null");
    }

    private static EventLifecyclePublisherOptions options() {
        return new EventLifecyclePublisherOptions(true, Duration.ofSeconds(5));
    }

    /** MANAGED event with a stable identity. */
    private record ManagedEvent() implements TraceableEvent {

        @Override
        public Class<?> type() {
            return ManagedEvent.class;
        }

        @Override
        public EventLifecycle lifecycle() {
            return EventLifecycle.MANAGED;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(BroadcastEventChannel.class);
        }

        @Override
        public UUID eventId() {
            return UUID.fromString("99999999-9999-9999-9999-999999999999");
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
}
