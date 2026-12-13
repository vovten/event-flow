package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.incoming.LocalQueueInTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.outgoing.LocalQueueOutTransportFactory;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.registry.SpringEventSubscriberRegistry;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that an application-defined {@link LifecycleResolver} bean is wired
 * into both sides of the lifecycle: the publisher (persistence decision) and
 * the dispatcher (acknowledgment decision).
 */
@DisplayName("LifecycleResolver auto-configuration wiring")
class LifecycleResolverWiringTest {

    @Test
    @DisplayName("Publisher uses the application LifecycleResolver bean")
    void publisherUsesCustomResolverBean() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.publisher.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(false);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");
            addInternalLocalQueueChannel(properties);

            AtomicBoolean resolverInvoked = new AtomicBoolean();
            InMemoryEventStore store = new InMemoryEventStore();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(EventStore.class, () -> store);
            context.registerBean(LifecycleResolver.class, () -> event -> {
                resolverInvoked.set(true);
                return EventLifecycle.NONE;
            });
            registerPublisherInfrastructure(context, properties);
            context.refresh();

            EventPublisher publisher = context.getBean(EventPublisher.class);
            TestEvent event = new TestEvent();
            publisher.publish(event).join();

            assertThat(resolverInvoked)
                    .as("the application LifecycleResolver bean must be used by the publisher")
                    .isTrue();
            assertThat(store.findById(event.eventId()))
                    .as("NONE lifecycle must not persist the event")
                    .isEmpty();
        }
    }

    @Test
    @DisplayName("Dispatcher uses the application LifecycleResolver bean")
    void dispatcherUsesCustomResolverBean() throws InterruptedException {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getLifecycle().setEnabled(true);
            EventFlowProperties.TransportConfig transport = new EventFlowProperties.TransportConfig();
            transport.setName("local-queue");
            transport.setCapacity(100);
            properties.getDispatcher().getTransports().add(transport);

            AtomicBoolean resolverInvoked = new AtomicBoolean();
            AtomicInteger ackPublishes = new AtomicInteger();
            EventPublisher ackPublisher = event -> {
                ackPublishes.incrementAndGet();
                return CompletableFuture.completedFuture(SendResults.empty());
            };

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(100));
            context.registerBean("testDispatcherTransportFactory", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class,
                    () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.registerBean(EventPublisher.class, () -> ackPublisher);
            context.registerBean(LifecycleResolver.class, () -> event -> {
                resolverInvoked.set(true);
                return EventLifecycle.MANAGED;
            });
            context.register(DispatcherConfiguration.class);
            context.refresh();

            EventDispatcher dispatcher = context.getBean(EventDispatcher.class);
            dispatcher.dispatch(new TestEvent()).join();

            // Lifecycle acks are published in batches on a separate worker;
            // wait for the asynchronous flush before asserting.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (ackPublishes.get() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            assertThat(resolverInvoked)
                    .as("the application LifecycleResolver bean must be used by the dispatcher")
                    .isTrue();
            assertThat(ackPublishes.get())
                    .as("MANAGED lifecycle must produce lifecycle acknowledgments")
                    .isGreaterThan(0);
        }
    }

    private static void addInternalLocalQueueChannel(EventFlowProperties properties) {
        EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
        channelConfig.setName("internal");
        EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
        transportConfig.setName("local-queue");
        channelConfig.getTransports().add(transportConfig);
        properties.getPublisher().getChannels().add(channelConfig);
    }

    private static void registerPublisherInfrastructure(AnnotationConfigApplicationContext context,
                                                        EventFlowProperties properties) {
        context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
        context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
        context.registerBean(SerializerConfiguration.class,
                () -> new SerializerConfiguration(Map.of(), properties));
        context.register(ChannelConfiguration.class);
        context.register(PublisherConfiguration.class);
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
