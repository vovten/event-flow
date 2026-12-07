package io.github.vovten.eventflow.autoconfig;

import io.github.vovten.eventflow.autoconfig.config.CommonConfiguration;
import io.github.vovten.eventflow.autoconfig.config.SerializerConfiguration;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.util.Map;
import java.util.concurrent.ExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link CommonConfiguration}.
 * @since 1.0.0
 */
class CommonConfigurationTest {

    @Test
    @DisplayName("Should create a virtual-thread dispatcher executor")
    void shouldCreateVirtualThreadDispatcherExecutor() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();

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
    @DisplayName("DEF-24: Should reject zero local-queue capacity with a clear message")
    void shouldRejectZeroLocalQueueCapacity() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();
            EventFlowProperties.TransportConfig transportConfig = new EventFlowProperties.TransportConfig();
            transportConfig.setName("local-queue");
            transportConfig.setCapacity(0);
            properties.getDispatcher().getTransports().add(transportConfig);

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class, () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CommonConfiguration.class);

            org.assertj.core.api.Assertions.assertThatThrownBy(context::refresh)
                    .rootCause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("capacity must be >= 1")
                    .hasMessageContaining("0");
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
    @DisplayName("Should not create the default dispatcher executor when a custom bean exists")
    void shouldNotCreateDuplicateExecutorWhenCustomBeanExists() {
        // given
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context, "event-flow.enabled=true");

            EventFlowProperties properties = new EventFlowProperties();

            context.registerBean(EventFlowProperties.class, () -> properties);
            context.registerBean(SerializerConfiguration.class,
                    () -> new SerializerConfiguration(Map.of(), properties));
            context.register(CustomExecutorConfig.class);
            context.register(CommonConfiguration.class);
            context.refresh();

            // when
            ExecutorService executor = context.getBean("dispatcherExecutor", ExecutorService.class);

            // then - the application-provided platform pool wins over the virtual-thread default
            assertThat(executor).isInstanceOf(java.util.concurrent.ThreadPoolExecutor.class);
            executor.shutdownNow();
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
        @Bean(name = "dispatcherExecutor")
        public ExecutorService customExecutor() {
            return new java.util.concurrent.ThreadPoolExecutor(
                    1, 1, 0, java.util.concurrent.TimeUnit.SECONDS,
                    new java.util.concurrent.LinkedBlockingQueue<>());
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
