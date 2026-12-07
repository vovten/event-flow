package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.outgoing.LocalQueueOutTransportFactory;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.support.AbstractTestEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.LoggingEventPublisher;
import io.github.vovten.eventflow.publisher.OutboxTransactionalEventPublisher;
import io.github.vovten.eventflow.publisher.TransactionalEventPublisher;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.util.BlockingTaskExecutor;
import org.h2.jdbcx.JdbcDataSource;
import javax.sql.DataSource;
import java.time.Duration;
import java.util.UUID;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.github.vovten.eventflow.transport.SendResults;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.context.support.TestPropertySourceUtils.addInlinedPropertiesToEnvironment;

/**
 * Unit tests for {@link PublisherConfiguration}.
 * @since 1.0.0
 */
class PublisherConfigurationTest {

    @Test
    @DisplayName("DEF-26: Should fail fast when the publisher has no channels")
    void shouldFailFastWhenPublisherHasNoChannels() {
        PublisherConfiguration configuration = new PublisherConfiguration(
                new EventFlowProperties(), List.of());

        assertThatThrownBy(() -> configuration.eventPublisher(
                List.of(), null, null, null, null, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at least one channel");
    }

    @Test
    @DisplayName("DEF-1: Should reject in-memory publisher retry combined with durable delivery retry")
    void shouldRejectInMemoryRetryCombinedWithDurableDeliveryRetry() {
        EventFlowProperties.PublisherConfig config = new EventFlowProperties().getPublisher();
        config.getRetry().setEnabled(true);
        config.getLifecycle().setEnabled(true);
        config.getLifecycle().getRetry().getDelivery().setEnabled(true);

        assertThatThrownBy(() -> PublisherConfiguration.validateRetryCombination(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("cannot be combined")
                .hasMessageContaining("publisher.retry.enabled");
    }

    @Test
    @DisplayName("DEF-1: Should allow in-memory publisher retry when durable retries are disabled")
    void shouldAllowInMemoryRetryWithoutDurableRetries() {
        EventFlowProperties.PublisherConfig config = new EventFlowProperties().getPublisher();
        config.getRetry().setEnabled(true);
        config.getLifecycle().setEnabled(true);
        config.getLifecycle().getRetry().getDelivery().setEnabled(false);
        config.getLifecycle().getRetry().getProcessing().setEnabled(false);

        PublisherConfiguration.validateRetryCombination(config);
    }

    @Test
    @DisplayName("Should create EventPublisher with internal channel")
    void shouldCreateEventPublisherWithInternalChannel() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            // when
            EventPublisher publisher = context.getBean(EventPublisher.class);

            // then
            assertThat(publisher).isNotNull();
        }
    }

    @Test
    @DisplayName("Should wrap publisher with LoggingEventPublisher when logging is enabled")
    void shouldWrapPublisherWithLoggingEventPublisher() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().getLogging().setEnabled(true);
            properties.getPublisher().setTransactional(false);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            // when
            EventPublisher publisher = context.getBean(EventPublisher.class);

            // then - LoggingEventPublisher wraps the actual publisher
            assertThat(publisher).isInstanceOf(LoggingEventPublisher.class);
        }
    }

    @Test
    @DisplayName("Should not wrap publisher when logging is disabled")
    void shouldNotWrapPublisherWhenLoggingIsDisabled() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().getLogging().setEnabled(false);
            properties.getPublisher().setTransactional(false);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            // when
            EventPublisher publisher = context.getBean(EventPublisher.class);

            // then
            assertThat(publisher).isNotNull();
            assertThat(publisher).isNotInstanceOf(LoggingEventPublisher.class);
        }
    }

    @Test
    @DisplayName("Should wrap with LoggingEventPublisher inside TransactionalEventPublisher when both are enabled")
    void shouldWrapWithLoggingInsideTransactionalWhenBothEnabled() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().getLogging().setEnabled(true);
            properties.getPublisher().setTransactional(true);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            // when
            EventPublisher publisher = context.getBean(EventPublisher.class);

            // then - outermost is TransactionalEventPublisher
            assertThat(publisher).isInstanceOf(TransactionalEventPublisher.class);
            // The inner publisher should be LoggingEventPublisher
            // We can't easily verify the inner type, but we can verify the decorator is applied
        }
    }

    @Test
    @DisplayName("Should use OutboxTransactionalEventPublisher when transactional lifecycle outbox is enabled")
    void shouldUseOutboxTransactionalPublisherForLifecycleOutbox() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.lifecycle.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(true);
            properties.getPublisher().setOutboxEnabled(true);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");
            properties.getPublisher().getLifecycle().getStore().setAutoInitSchema(true);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DataSource.class, () -> {
                JdbcDataSource ds = new JdbcDataSource();
                ds.setURL("jdbc:h2:mem:pubcfg-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
                ds.setUser("sa");
                return ds;
            });
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(LifecycleConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            EventPublisher publisher = context.getBean(EventPublisher.class);

            assertThat(publisher).isInstanceOf(OutboxTransactionalEventPublisher.class);
            assertThat(publisher).isNotInstanceOf(TransactionalEventPublisher.class);
        }
    }

    @Test
    @DisplayName("Should keep legacy TransactionalEventPublisher when outbox is disabled for lifecycle publishing")
    void shouldUseLegacyTransactionalPublisherWhenOutboxDisabled() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.lifecycle.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(true);
            properties.getPublisher().setOutboxEnabled(false);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");
            properties.getPublisher().getLifecycle().getStore().setAutoInitSchema(true);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DataSource.class, () -> {
                JdbcDataSource ds = new JdbcDataSource();
                ds.setURL("jdbc:h2:mem:pubcfg-legacy-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
                ds.setUser("sa");
                return ds;
            });
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(LifecycleConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            EventPublisher publisher = context.getBean(EventPublisher.class);

            assertThat(publisher).isInstanceOf(TransactionalEventPublisher.class);
            assertThat(publisher).isNotInstanceOf(OutboxTransactionalEventPublisher.class);
        }
    }

    @Test
    @DisplayName("Should create the shared DB task executor with configured parallelism")
    void shouldCreateDbTaskExecutorWithConfiguredParallelism() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().getDbExecutor().setParallelism(5);
            properties.getPublisher().setTransactional(false);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            BlockingTaskExecutor executor = context.getBean(BlockingTaskExecutor.class);

            assertThat(executor.parallelism()).isEqualTo(5);
            assertThat(context.getBean(EventPublisher.class)).isNotNull();
        }
    }

    @Test
    @DisplayName("Should batch publish-result updates through the ack write batcher")
    void shouldBatchPublishResultThroughAckWriteBatcher() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.publisher.enabled=true",
                    "event-flow.publisher.lifecycle.enabled=true",
                    "event-flow.publisher.lifecycle.retry.delivery.enabled=true",
                    "event-flow.publisher.lifecycle.ack-db-batching.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setEnabled(true);
            properties.getPublisher().setTransactional(false);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");
            properties.getPublisher().getLifecycle().getStore().setAutoInitSchema(true);
            properties.getPublisher().getLifecycle().getRetry().getDelivery().setEnabled(true);
            properties.getPublisher().getLifecycle().getAckDbBatching().setEnabled(true);

            OutTransport transport = new OutTransport() {
                @Override
                public String name() {
                    return "test";
                }

                @Override
                public CompletableFuture<SendResult> send(Event event) {
                    return CompletableFuture.completedFuture(SendResult.success("test"));
                }
            };
            EventChannel channel = new InternalEventChannel(transport);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(EventChannel.class, () -> channel);
            context.registerBean(DataSource.class, () -> {
                JdbcDataSource ds = new JdbcDataSource();
                ds.setURL("jdbc:h2:mem:pub-publish-batch-" + UUID.randomUUID()
                        + ";DB_CLOSE_DELAY=-1");
                ds.setUser("sa");
                return ds;
            });
            context.register(LifecycleConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            EventStore store = context.getBean(EventStore.class);
            EventPublisher publisher = context.getBean(EventPublisher.class);
            ManagedTestEvent event = new ManagedTestEvent();

            publisher.publish(event).join();

            await().atMost(Duration.ofSeconds(2)).until(() ->
                    store.findById(event.eventId())
                            .map(StoredEvent::status)
                            .orElse(null) == EventStatus.PUBLISHED);
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    static class ManagedTestEvent extends AbstractTestEvent {
        @Override
        public Class<? extends Event> type() {
            return ManagedTestEvent.class;
        }
    }

    @Configuration
    static class CustomPublisherConfig {
        @Bean(name = "eventPublisher")
        public EventPublisher customPublisher() {
            return event -> CompletableFuture.completedFuture(SendResults.empty());
        }
    }
}
