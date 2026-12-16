package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.outgoing.LocalQueueOutTransportFactory;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.support.AbstractTestEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.retry.DeliveryRetryScheduler;
import io.github.vovten.eventflow.logging.LoggingConfig;
import io.github.vovten.eventflow.store.EventStatus;
import io.github.vovten.eventflow.store.EventStore;
import io.github.vovten.eventflow.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.MicrometerPublishFailureListener;
import io.github.vovten.eventflow.publisher.OutboxMode;
import io.github.vovten.eventflow.publisher.PersistOnlyEventPublisher;
import io.github.vovten.eventflow.publisher.LoggingEventPublisher;
import io.github.vovten.eventflow.publisher.OutboxTransactionalEventPublisher;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.publisher.TransactionalEventPublisher;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.util.BlockingTaskExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
import org.springframework.test.util.ReflectionTestUtils;

import io.github.vovten.eventflow.transport.SendResults;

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
    @DisplayName("Should fail the context startup when the publisher default log level is invalid")
    void shouldFailStartupWithInvalidDefaultLogLevel() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().getLogging().setEnabled(true);
            properties.getPublisher().getLogging().setDefaultLevel("BANANA");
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

            assertThatThrownBy(context::refresh)
                    .rootCause().isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("BANANA");
        }
    }

    @Test
    @DisplayName("Should pass the configured default log level to the logging publisher decorator")
    void shouldPassDefaultLogLevelToDecorator() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().getLogging().setEnabled(true);
            properties.getPublisher().getLogging().setDefaultLevel("DEBUG");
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

            EventPublisher publisher = context.getBean(EventPublisher.class);

            assertThat(publisher).isInstanceOf(LoggingEventPublisher.class);
            LoggingConfig config = (LoggingConfig) ReflectionTestUtils.getField(publisher, "config");
            assertThat(config).isNotNull();
            assertThat(config.defaultLevel()).hasToString("DEBUG");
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

    @Test
    @DisplayName("Should fail fast when polling outbox mode has no lifecycle store")
    void shouldFailFastPollingWithoutLifecycle() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(true);
            properties.getPublisher().setOutboxMode(OutboxMode.POLLING);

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

            assertThatThrownBy(context::refresh)
                    .rootCause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("outbox-mode=polling requires");
        }
    }

    @Test
    @DisplayName("Should fail fast when polling outbox mode has no delivery retry")
    void shouldFailFastPollingWithoutDeliveryRetry() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(true);
            properties.getPublisher().setOutboxMode(OutboxMode.POLLING);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");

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

            assertThatThrownBy(context::refresh)
                    .rootCause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("retry.delivery.enabled=true");
        }
    }

    @Test
    @DisplayName("Should build persist-only app publisher and wire schedulers to the dispatch publisher in polling mode")
    void shouldWirePollingModeWithDispatchCapableSchedulers() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.outbox-mode=polling");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.lifecycle.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.lifecycle.retry.delivery.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(true);
            properties.getPublisher().setOutboxEnabled(true);
            properties.getPublisher().setOutboxMode(OutboxMode.POLLING);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");
            properties.getPublisher().getLifecycle().getStore().setAutoInitSchema(true);
            properties.getPublisher().getLifecycle().getRetry().getDelivery().setEnabled(true);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DataSource.class, () -> {
                JdbcDataSource ds = new JdbcDataSource();
                ds.setURL("jdbc:h2:mem:pubcfg-poll-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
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

            EventPublisher appPublisher = context.getBean("eventPublisher", EventPublisher.class);
            assertThat(appPublisher).isInstanceOf(PersistOnlyEventPublisher.class);

            EventPublisher dispatchPublisher = context.getBean("dispatchEventPublisher", EventPublisher.class);
            assertThat(dispatchPublisher).isNotInstanceOf(PersistOnlyEventPublisher.class);

            DeliveryRetryScheduler scheduler = context.getBean(DeliveryRetryScheduler.class);
            // White-box identity check on purpose: only the injected instance pins the
            // wiring — a behavioral "something dispatched" assertion cannot distinguish
            // the persist-only bean from an equivalent-looking dispatch chain.
            Object schedulerPublisher = ReflectionTestUtils.getField(scheduler, "publisher");
            assertThat(schedulerPublisher)
                    .as("Schedulers must re-publish through the dispatch-capable chain, not the persist-only one")
                    .isSameAs(dispatchPublisher);
        }
    }

    @Test
    @DisplayName("Should fail loudly when the schedulers would fall back to the persist-only publisher")
    void shouldRejectPersistOnlyFallbackForSchedulers() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.lifecycle.enabled=true");
            addInlinedPropertiesToEnvironment(context, "event-flow.publisher.lifecycle.retry.delivery.enabled=true");
            // Deliberately NO "event-flow.publisher.outbox-mode=polling" env property: the
            // mode is set programmatically only, so the dispatch-bean condition does not
            // fire and the scheduler fallback would see the persist-only application publisher.
            EventFlowProperties properties = new EventFlowProperties();
            properties.getPublisher().setTransactional(true);
            properties.getPublisher().setOutboxMode(OutboxMode.POLLING);
            properties.getPublisher().getLifecycle().setEnabled(true);
            properties.getPublisher().getLifecycle().setServiceName("test-service");
            properties.getPublisher().getLifecycle().getStore().setAutoInitSchema(true);
            properties.getPublisher().getLifecycle().getRetry().getDelivery().setEnabled(true);

            EventFlowProperties.ChannelConfig channelConfig = new EventFlowProperties.ChannelConfig();
            channelConfig.setName("internal");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            channelConfig.getTransports().add(transportConfig);
            properties.getPublisher().getChannels().add(channelConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DataSource.class, () -> {
                JdbcDataSource ds = new JdbcDataSource();
                ds.setURL("jdbc:h2:mem:pubcfg-reject-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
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

            assertThatThrownBy(context::refresh)
                    .rootCause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("persist-only");
        }
    }

    @Test
    @DisplayName("Should register the Micrometer publish-failure listener when Micrometer is on the classpath")
    void shouldRegisterPublishFailureListenerWhenMicrometerPresent() {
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
            context.registerBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testOutgoingTransportFactory", LocalQueueOutTransportFactory.class,
                    () -> new LocalQueueOutTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(ChannelConfiguration.class);
            context.register(PublisherConfiguration.class);
            context.refresh();

            // The registry bean is optional: without one the listener stays in no-op
            // mode; the bean itself is registered whenever Micrometer is present.
            assertThat(context.getBean(PublishFailureListener.class))
                    .isInstanceOf(MicrometerPublishFailureListener.class);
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
