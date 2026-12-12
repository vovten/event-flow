package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Unit tests for {@link EventLifecyclePublisherConfig}: defaults, the two
 * constructor invariants and the derivation of {@link RetryRouting}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("EventLifecyclePublisherConfig Tests")
class EventLifecyclePublisherConfigTest {

    private final EventPublisher origin = new NoopPublisher();
    private final EventStore store = new InMemoryEventStore();
    private final LifecycleRepository repository = mock(LifecycleRepository.class);
    private final EventLifecyclePublisherOptions options =
            new EventLifecyclePublisherOptions(false, Duration.ofSeconds(5));

    private EventLifecyclePublisherConfig.Builder minimal() {
        return EventLifecyclePublisherConfig.builder()
                .origin(origin)
                .eventStore(store)
                .service("svc");
    }

    @Test
    @DisplayName("Builder fills the legacy defaults")
    void builderAppliesDefaults() {
        EventLifecyclePublisherConfig config = minimal().build();

        assertThat(config.lifecycleResolver()).isEqualTo(LifecycleResolver.standard());
        assertThat(config.insertStrategy()).isEqualTo(EventLifecyclePublisher.InsertStrategy.AUTO);
        assertThat(config.storeUpdater()).isNotNull();
        assertThat(config.publishResultBatcher()).isNull();
        assertThat(config.publishFailureListener()).isNull();
        assertThat(config.lifecycleRepository()).isNull();
        assertThat(config.options()).isNull();
    }

    @Test
    @DisplayName("Builder overrides every default")
    void builderOverridesDefaults() {
        Executor executor = Runnable::run;
        AckWriteBatcher batcher = mock(AckWriteBatcher.class);
        PublishFailureListener listener = mock(PublishFailureListener.class);
        LifecycleResolver resolver = mock(LifecycleResolver.class);

        EventLifecyclePublisherConfig config = minimal()
                .lifecycleResolver(resolver)
                .lifecycleRepository(repository)
                .options(options)
                .insertStrategy(EventLifecyclePublisher.InsertStrategy.SELECT_FIRST)
                .storeUpdater(executor)
                .publishResultBatcher(batcher)
                .publishFailureListener(listener)
                .build();

        assertThat(config.lifecycleResolver()).isSameAs(resolver);
        assertThat(config.lifecycleRepository()).isSameAs(repository);
        assertThat(config.options()).isSameAs(options);
        assertThat(config.insertStrategy())
                .isEqualTo(EventLifecyclePublisher.InsertStrategy.SELECT_FIRST);
        assertThat(config.storeUpdater()).isSameAs(executor);
        assertThat(config.publishResultBatcher()).isSameAs(batcher);
        assertThat(config.publishFailureListener()).isSameAs(listener);
    }

    @Test
    @DisplayName("A repository without options violates the pair invariant")
    void repositoryWithoutOptionsRejected() {
        assertThatThrownBy(() -> minimal().lifecycleRepository(repository).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("both set or both null");
    }

    @Test
    @DisplayName("Options without a repository violates the pair invariant")
    void optionsWithoutRepositoryRejected() {
        assertThatThrownBy(() -> minimal().options(options).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("both set or both null");
    }

    @Test
    @DisplayName("Retry routing requires a non-blank service name")
    void blankServiceWithRetryRejected() {
        assertThatThrownBy(() -> EventLifecyclePublisherConfig.builder()
                .origin(origin)
                .eventStore(store)
                .service(" ")
                .lifecycleRepository(repository)
                .options(options)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("service must not be blank");
    }

    @Test
    @DisplayName("A blank service name is allowed without retry routing")
    void blankServiceWithoutRetryAllowed() {
        EventLifecyclePublisherConfig config = EventLifecyclePublisherConfig.builder()
                .origin(origin)
                .eventStore(store)
                .service(" ")
                .build();

        assertThat(config.service()).isEqualTo(" ");
        assertThat(config.retryRouting()).isInstanceOf(RetryRouting.None.class);
    }

    @Test
    @DisplayName("Mandatory components are rejected when missing")
    void mandatoryComponentsRejected() {
        assertThatThrownBy(() -> EventLifecyclePublisherConfig.builder()
                .eventStore(store)
                .build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("origin");

        assertThatThrownBy(() -> EventLifecyclePublisherConfig.builder()
                .origin(origin)
                .build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("eventStore");

        assertThatThrownBy(() -> minimal().lifecycleResolver(null).build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("lifecycleResolver");

        assertThatThrownBy(() -> minimal().storeUpdater(null).build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("storeUpdater");
    }

    @Test
    @DisplayName("retryRouting derives Durable from a configured repository")
    void retryRoutingDurable() {
        EventLifecyclePublisherConfig config = minimal()
                .lifecycleRepository(repository)
                .options(options)
                .build();

        assertThat(config.retryRouting())
                .isEqualTo(new RetryRouting.Durable(repository, options));
    }

    @Test
    @DisplayName("retryRouting derives None without a repository")
    void retryRoutingNone() {
        assertThat(minimal().build().retryRouting()).isInstanceOf(RetryRouting.None.class);
    }

    @Test
    @DisplayName("effectiveListener substitutes the no-op listener for absence")
    void effectiveListenerFallsBackToNone() {
        PublishFailureListener listener = mock(PublishFailureListener.class);

        assertThat(minimal().build().effectiveListener()).isSameAs(PublishFailureListener.none());
        assertThat(minimal().publishFailureListener(listener).build().effectiveListener())
                .isSameAs(listener);
    }

    @Test
    @DisplayName("Config is a value: equal components make equal records")
    void configEquality() {
        Executor executor = Runnable::run;

        assertThat(minimal().storeUpdater(executor).build())
                .isEqualTo(minimal().storeUpdater(executor).build());
    }

    /** Minimal publisher whose behaviour the config tests never exercise. */
    private static final class NoopPublisher implements EventPublisher {

        @Override
        public CompletableFuture<SendResults> publish(Event event) {
            return CompletableFuture.completedFuture(SendResults.empty());
        }
    }
}
