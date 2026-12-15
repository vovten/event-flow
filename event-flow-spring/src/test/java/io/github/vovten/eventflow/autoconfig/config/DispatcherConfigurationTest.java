package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.incoming.LocalQueueInTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.incoming.KafkaInTransportFactory;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.dispatcher.LoggingEventDispatcher;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.registry.SpringEventSubscriberRegistry;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import io.github.vovten.eventflow.transport.InTransport;
import io.github.vovten.eventflow.transport.incoming.LocalQueueInTransport;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link DispatcherConfiguration}.
 * @since 1.0.0
 */
class DispatcherConfigurationTest {

    @Test
    @DisplayName("Should create EventDispatcher with explicitly configured local-queue transport")
    void shouldCreateEventDispatcherWithDefaultLocalQueueTransport() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(1000);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactory1", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when
            EventDispatcher dispatcher = context.getBean(EventDispatcher.class);
            List<InTransport> transports = context.getBean("dispatcherTransports", List.class);

            // then
            assertThat(dispatcher).isNotNull();
            assertThat(transports).hasSize(1);
            assertThat(transports.get(0)).isInstanceOf(LocalQueueInTransport.class);
        }
    }

    @Test
    @DisplayName("Should create EventDispatcher with configured transports")
    void shouldCreateEventDispatcherWithConfiguredTransports() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getTransports().clear();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(500);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactory2", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when
            EventDispatcher dispatcher = context.getBean(EventDispatcher.class);
            List<InTransport> transports = context.getBean("dispatcherTransports", List.class);

            // then
            assertThat(dispatcher).isNotNull();
            assertThat(transports).hasSize(1);
        }
    }

    @Test
    @DisplayName("Should create multiple dispatcher transports")
    void shouldCreateMultipleDispatcherTransports() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getTransports().clear();

            EventFlowProperties.TransportConfig transport1 = new EventFlowProperties.TransportConfig();
            transport1.setName("local-queue");

            EventFlowProperties.TransportConfig transport2 = new EventFlowProperties.TransportConfig();
            transport2.setName("local-queue");

            properties.getDispatcher().getTransports().add(transport1);
            properties.getDispatcher().getTransports().add(transport2);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactory3", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when
            List<InTransport> transports = context.getBean("dispatcherTransports", List.class);

            // then
            assertThat(transports).hasSize(2);
        }
    }

    @Test
    @DisplayName("Should throw exception when no factory found for transport type")
    void shouldThrowExceptionWhenNoFactoryFoundForTransportType() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("kafka");
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            // Only local-queue factory, not kafka
            context.registerBean("testDispatcherTransportFactory4", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);

            // when & then
            assertThatThrownBy(context::refresh)
                    .rootCause().isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unsupported transport type 'kafka'");
        }
    }

    @Test
    @DisplayName("Should create Kafka dispatcher transport when kafka factory is available")
    void shouldCreateKafkaDispatcherTransportWhenKafkaFactoryIsAvailable() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getTransports().clear();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("kafka");
            transportConfig.setTopics("test-topic");
            transportConfig.setServers("localhost:9092");
            transportConfig.setConsumerGroup("test-group");
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean(EventSerializerFactory.class, () -> new EventSerializerFactory());
            context.registerBean(KafkaInTransportFactory.class, () -> new KafkaInTransportFactory(context.getBean(EventSerializerFactory.class)));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when
            List<InTransport> transports = context.getBean("dispatcherTransports", List.class);

            // then
            assertThat(transports).hasSize(1);
        }
    }

    @Test
    @DisplayName("Should not create duplicate dispatcher when custom bean exists")
    void shouldNotCreateDuplicateDispatcherWhenCustomBeanExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("customDispatcher", EventDispatcher.class, () -> null);
            context.registerBean("testDispatcherTransportFactory5", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when & then
            assertThat(context.containsBean("eventDispatcher")).isFalse();
        }
    }

    @Test
    @DisplayName("Should not create duplicate dispatcher transports when custom bean exists")
    void shouldNotCreateDuplicateDispatcherTransportsWhenCustomBeanExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("dispatcherTransports", List.class, () -> List.of());
            context.registerBean("testDispatcherTransportFactory6", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when & then
            assertThat(context.containsBean("dispatcherTransports")).isTrue();
            assertThat(context.getBean("dispatcherTransports", List.class)).isEmpty();
        }
    }

    @Test
    @DisplayName("Should start dispatcher on creation")
    void shouldStartDispatcherOnCreation() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(1000);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactory7", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class, () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            // when
            EventDispatcher dispatcher = context.getBean(EventDispatcher.class);

            // then - dispatcher should be started (no exception thrown)
            assertThat(dispatcher).isNotNull();
        }
    }

    @Test
    @DisplayName("DEFECT-7.2: eventDispatcher depends on serializerRegistrationComplete")
    void shouldDependOnSerializerRegistration() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean("dispatcherExecutor", ExecutorService.class,
                    () -> Executors.newFixedThreadPool(1));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            assertThat(((org.springframework.beans.factory.support.AbstractBeanDefinition)
                    context.getBeanDefinition("eventDispatcher")).getDependsOn())
                    .contains("serializerRegistrationComplete");
        }
    }

    @Test
    @DisplayName("REJECT overload policy with a concurrency limit starts the context")
    void shouldStartWithRejectPolicyAndLimit() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getThreadPool().setConcurrencyLimit(4);
            properties.getDispatcher().getThreadPool().setOverloadPolicy("reject");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(1000);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactory8", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class,
                    () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            assertThat(context.getBean(EventDispatcher.class)).isNotNull();
        }
    }

    @Test
    @DisplayName("REJECT overload policy without a concurrency limit fails the context startup")
    void shouldFailStartupWithRejectPolicyAndNoLimit() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getThreadPool().setOverloadPolicy("reject");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(1000);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactory9", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class,
                    () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);

            assertThatThrownBy(context::refresh)
                    .rootCause().isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("REJECT overload policy requires a concurrency limit");
        }
    }

    @Test
    @DisplayName("Should wrap dispatcher with LoggingEventDispatcher when logging is enabled")
    void shouldWrapDispatcherWithLoggingEventDispatcher() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getLogging().setEnabled(true);
            properties.getDispatcher().getLogging().setDefaultLevel("DEBUG");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(1000);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactoryLogging", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class,
                    () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);
            context.refresh();

            assertThat(context.getBean(EventDispatcher.class)).isInstanceOf(LoggingEventDispatcher.class);
        }
    }

    @Test
    @DisplayName("Should fail the context startup when the configured default log level is invalid")
    void shouldFailStartupWithInvalidDefaultLogLevel() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.dispatcher.enabled=true");
            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getLogging().setEnabled(true);
            properties.getDispatcher().getLogging().setDefaultLevel("BANANA");
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(1000);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(DefaultLocalQueueProvider.class, () -> new DefaultLocalQueueProvider(1000));
            context.registerBean("testDispatcherTransportFactoryBadLevel", LocalQueueInTransportFactory.class,
                    () -> new LocalQueueInTransportFactory(context.getBean(DefaultLocalQueueProvider.class)));
            context.registerBean("dispatcherExecutor", ExecutorService.class,
                    () -> Executors.newFixedThreadPool(2));
            context.registerBean("eventHandlerRegistry", EventHandlerRegistry.class,
                    () -> new SpringEventSubscriberRegistry(context));
            context.registerBean("serializerRegistrationComplete", Object.class, Object::new);
            context.register(DispatcherConfiguration.class);

            assertThatThrownBy(context::refresh)
                    .rootCause().isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("BANANA");
        }
    }
}
