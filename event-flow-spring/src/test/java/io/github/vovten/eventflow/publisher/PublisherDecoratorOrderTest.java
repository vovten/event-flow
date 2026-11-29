package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherOptions;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.retry.InMemoryEventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryLifecycleRepository;
import io.github.vovten.eventflow.transport.outgoing.LocalQueueOutTransport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.concurrent.LinkedBlockingDeque;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Publisher decorator order")
class PublisherDecoratorOrderTest {

    @Test
    @DisplayName("Should apply retry inside lifecycle and transactional outermost")
    void shouldApplyRetryInsideLifecycleAndTransactionalOutermost() {
        EventChannel channel = new InternalEventChannel(
                new LocalQueueOutTransport(new LinkedBlockingDeque<>(10)));
        InMemoryEventStore eventStore = new InMemoryEventStore();
        InMemoryLifecycleRepository lifecycleRepository = new InMemoryLifecycleRepository(
                eventStore, new InMemoryEventRetryStore());

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .retryable(3, Duration.ofMillis(100), 2.0)
                .lifecycleAware(eventStore, lifecycleRepository,
                        new EventLifecyclePublisherOptions(true, Duration.ofSeconds(5)))
                .service("test-service")
                .transactional()
                .build();

        assertThat(publisher).isInstanceOf(TransactionalEventPublisher.class);

        EventPublisher lifecycle = (EventPublisher) ReflectionTestUtils.getField(publisher, "origin");
        assertThat(lifecycle).isInstanceOf(EventLifecyclePublisher.class);

        EventPublisher retry = (EventPublisher) ReflectionTestUtils.getField(lifecycle, "origin");
        assertThat(retry).isInstanceOf(RetryEventPublisher.class);

        EventPublisher base = (EventPublisher) ReflectionTestUtils.getField(retry, "origin");
        assertThat(base).isInstanceOf(ChannelEventPublisher.class);
    }
}
