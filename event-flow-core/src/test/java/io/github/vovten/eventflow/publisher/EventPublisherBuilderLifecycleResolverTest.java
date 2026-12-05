package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.transport.outgoing.LocalQueueOutTransport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link EventPublisherBuilder#lifecycleResolver(LifecycleResolver)}
 * is actually used by the lifecycle-aware publisher created by the builder.
 */
@DisplayName("EventPublisherBuilder lifecycle resolver")
class EventPublisherBuilderLifecycleResolverTest {

    @Test
    @DisplayName("Uses the custom resolver instead of the standard PERSISTED fallback")
    void usesCustomResolver() {
        EventChannel channel = new InternalEventChannel(
                new LocalQueueOutTransport(new LinkedBlockingDeque<>(16)));
        EventStore store = new InMemoryEventStore();
        AtomicReference<Event> resolvedEvent = new AtomicReference<>();
        LifecycleResolver resolver = event -> {
            resolvedEvent.set(event);
            return EventLifecycle.NONE;
        };
        TestEvent event = new TestEvent();

        EventPublisher publisher = EventPublisherBuilder.create(channel)
                .lifecycleAware(store)
                .lifecycleResolver(resolver)
                .build();

        SendResults results = publisher.publish(event).join();

        assertThat(results).isNotNull();
        assertThat(resolvedEvent.get())
                .as("the custom resolver must be invoked by the lifecycle publisher")
                .isNotNull();
        assertThat(store.findById(event.eventId()))
                .as("NONE lifecycle must not persist the event")
                .isEmpty();
    }

    static final class TestEvent implements TraceableEvent {

        private final UUID eventId = UUID.randomUUID();
        private final Instant occurredAt = Instant.now();

        @Override
        public Class<?> type() {
            return TestEvent.class;
        }

        @Override
        public UUID eventId() {
            return eventId;
        }

        @Override
        public UUID processId() {
            return null;
        }

        @Override
        public Instant occurredAt() {
            return occurredAt;
        }
    }
}
