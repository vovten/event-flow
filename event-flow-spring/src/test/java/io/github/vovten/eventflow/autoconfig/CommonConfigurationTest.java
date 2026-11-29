package io.github.vovten.eventflow.autoconfig;

import io.github.vovten.eventflow.autoconfig.config.CommonConfiguration;
import io.github.vovten.eventflow.autoconfig.config.SerializerConfiguration;
import io.github.vovten.eventflow.metrics.EventFlowMetrics;
import io.github.vovten.eventflow.metrics.MicrometerEventFlowMetrics;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.util.Map;
import java.util.concurrent.ExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link CommonConfiguration}.
 * @since 1.0.0
 */
class CommonConfigurationTest {

    @Test
    @DisplayName("Should create executor service with custom properties")
    void shouldCreateExecutorServiceWithCustomProperties() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            properties.getDispatcher().getThreadPool().setCoreSize(2);
            properties.getDispatcher().getThreadPool().setMaxSize(8);
            properties.getDispatcher().getThreadPool().setQueueCapacity(50);
            properties.getDispatcher().getThreadPool().setKeepAliveSeconds(30);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            ExecutorService executor = context.getBean("dispatcherExecutor", ExecutorService.class);

            // then
            assertThat(executor).isNotNull();
            assertThat(executor.isShutdown()).isFalse();
        }
    }

    @Test
    @DisplayName("Should create no-op metrics when no MeterRegistry bean exists")
    void shouldCreateNoopMetricsWhenNoRegistryExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            EventFlowMetrics metrics = context.getBean(EventFlowMetrics.class);

            // then
            assertThat(metrics).isSameAs(EventFlowMetrics.NOOP);
        }
    }

    @Test
    @DisplayName("Should create Micrometer metrics when a MeterRegistry bean exists")
    void shouldCreateMicrometerMetricsWhenRegistryExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.registerBean(MeterRegistry.class, () -> meterRegistry);
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            EventFlowMetrics metrics = context.getBean(EventFlowMetrics.class);
            metrics.queueEnqueued(EventFlowMetrics.KIND_BUSINESS, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");

            // then
            assertThat(metrics).isInstanceOf(MicrometerEventFlowMetrics.class);
            assertThat(meterRegistry.get("event-flow.queue.enqueued")
                    .tag("kind", "business")
                    .tag("side", "publisher")
                    .tag("transport", "local-queue")
                    .counter().count()).isEqualTo(1.0);
        }
    }

    @Test
    @DisplayName("Should fail fast when the dispatcher declares no local-queue for a publisher channel")
    void shouldFailFastWhenDispatcherHasNoLocalQueueTransport() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig publisherTransport = new EventFlowProperties.TransportConfig();
            publisherTransport.setName("local-queue");
            publisherTransport.setCapacity(100);
            EventFlowProperties.ChannelConfig channel = new EventFlowProperties.ChannelConfig();
            channel.setName("internal");
            channel.getTransports().add(publisherTransport);
            properties.getPublisher().getChannels().add(channel);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);

            // when & then
            assertThatThrownBy(context::refresh)
                    .isInstanceOf(BeanCreationException.class)
                    .hasMessageContaining("local-queue")
                    .hasMessageContaining("never be consumed");
        }
    }

    @Test
    @DisplayName("Should not fail when publisher and dispatcher local-queue names and capacities match")
    void shouldNotFailWhenConsistent() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig publisherTransport = new EventFlowProperties.TransportConfig();
            publisherTransport.setName("local-queue");
            publisherTransport.setCapacity(100);
            EventFlowProperties.ChannelConfig channel = new EventFlowProperties.ChannelConfig();
            channel.setName("internal");
            channel.getTransports().add(publisherTransport);
            properties.getPublisher().getChannels().add(channel);

            EventFlowProperties.TransportConfig dispatcherTransport = new EventFlowProperties.TransportConfig();
            dispatcherTransport.setName("local-queue");
            dispatcherTransport.setCapacity(100);
            properties.getDispatcher().getTransports().add(dispatcherTransport);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when & then
            assertThat(context.getBean(DefaultLocalQueueProvider.class)).isNotNull();
        }
    }

    @Test
    @DisplayName("Should create queue provider with default capacity")
    void shouldCreateQueueProviderWithDefaultCapacity() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            DefaultLocalQueueProvider queueProvider = context.getBean(DefaultLocalQueueProvider.class);

            // then
            assertThat(queueProvider).isNotNull();
        }
    }

    @Test
    @DisplayName("Should create queue provider with custom capacity from local-queue transport")
    void shouldCreateQueueProviderWithCustomCapacityFromLocalQueueTransport() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(500);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            DefaultLocalQueueProvider queueProvider = context.getBean(DefaultLocalQueueProvider.class);

            // then
            assertThat(queueProvider).isNotNull();
        }
    }

    @Test
    @DisplayName("Should not create executor when event-flow is disabled")
    void shouldNotCreateExecutorWhenEventFlowIsDisabled() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            System.setProperty("event-flow.enabled", "false");
            EventFlowProperties properties = new EventFlowProperties();
            properties.setEnabled(false);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when & then
            assertThat(context.containsBean("dispatcherExecutor")).isFalse();

            System.clearProperty("event-flow.enabled");
        }
    }

    @Test
    @DisplayName("Should not create beans when event-flow is disabled")
    void shouldNotCreateBeansWhenEventFlowIsDisabled() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=false");

            EventFlowProperties properties = new EventFlowProperties();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);
            context.refresh();

            // when & then
            assertThat(context.containsBean("dispatcherExecutor")).isFalse();
            assertThat(context.containsBean("queueProvider")).isFalse();
        }
    }

    @Test
    @DisplayName("Should not create duplicate executor when custom bean exists")
    void shouldNotCreateDuplicateExecutorWhenCustomBeanExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");
            
            EventFlowProperties properties = new EventFlowProperties();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.register(CustomExecutorConfig.class);
            context.refresh();

            // when
            ExecutorService executor = context.getBean("customExecutor", ExecutorService.class);

            // then
            assertThat(executor).isNotNull();
            assertThat(context.containsBean("dispatcherExecutor")).isFalse();
        }
    }

    @Test
    @DisplayName("Should not create duplicate queue provider when custom bean exists")
    void shouldNotCreateDuplicateQueueProviderWhenCustomBeanExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CustomQueueProviderConfig.class);
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            DefaultLocalQueueProvider queueProvider = context.getBean("customQueueProvider", DefaultLocalQueueProvider.class);

            // then
            assertThat(queueProvider).isNotNull();
            assertThat(context.containsBean("queueProvider")).isFalse();
        }
    }

    @Configuration
    static class CustomExecutorConfig {
        @Bean(name = "customExecutor")
        public ExecutorService customExecutor() {
            return java.util.concurrent.Executors.newFixedThreadPool(4);
        }
    }

    @Configuration
    static class CustomQueueProviderConfig {
        @Bean(name = "customQueueProvider")
        @ConditionalOnMissingBean
        public DefaultLocalQueueProvider customQueueProvider() {
            return new DefaultLocalQueueProvider(100);
        }
    }
}
