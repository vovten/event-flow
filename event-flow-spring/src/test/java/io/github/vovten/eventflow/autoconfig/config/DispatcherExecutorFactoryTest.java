package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.EventFlowProperties.ThreadPoolConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("DispatcherExecutorFactory Tests")
class DispatcherExecutorFactoryTest {

    @Test
    @DisplayName("Should create a virtual-thread executor by default")
    void shouldCreateVirtualExecutorByDefault() {
        ThreadPoolConfig config = new ThreadPoolConfig();

        ExecutorService executor = DispatcherExecutorFactory.create(config);
        try {
            assertThat(executor).isNotInstanceOf(ThreadPoolExecutor.class);
        } finally {
            executor.close();
        }
    }

    @Test
    @DisplayName("Should create a bounded platform executor when requested")
    void shouldCreatePlatformExecutor() {
        ThreadPoolConfig config = new ThreadPoolConfig();
        config.setExecutorType("platform");
        config.setCoreSize(2);
        config.setMaxSize(8);
        config.setQueueCapacity(64);
        config.setKeepAliveSeconds(30);

        ExecutorService executor = DispatcherExecutorFactory.create(config);
        try {
            assertThat(executor).isInstanceOf(ThreadPoolExecutor.class);
            ThreadPoolExecutor pool = (ThreadPoolExecutor) executor;
            assertThat(pool.getCorePoolSize()).isEqualTo(2);
            assertThat(pool.getMaximumPoolSize()).isEqualTo(8);
            assertThat(pool.getQueue().remainingCapacity()).isEqualTo(64);
            assertThat(pool.getKeepAliveTime(java.util.concurrent.TimeUnit.SECONDS))
                    .isEqualTo(30);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("Should reject platform-only fields in virtual mode")
    void shouldRejectPlatformFieldsInVirtualMode() {
        ThreadPoolConfig config = new ThreadPoolConfig();
        config.setCoreSize(8);

        assertThatThrownBy(() -> DispatcherExecutorFactory.create(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("executor-type=virtual")
                .hasMessageContaining("core-size");
    }

    @Test
    @DisplayName("Should reject concurrency-limit in platform mode")
    void shouldRejectConcurrencyLimitInPlatformMode() {
        ThreadPoolConfig config = new ThreadPoolConfig();
        config.setExecutorType("platform");
        config.setConcurrencyLimit(10);

        assertThatThrownBy(() -> DispatcherExecutorFactory.create(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("concurrency-limit")
                .hasMessageContaining("platform");
    }

    @Test
    @DisplayName("Should reject max-size smaller than core-size in platform mode")
    void shouldRejectInvalidPlatformSizing() {
        ThreadPoolConfig config = new ThreadPoolConfig();
        config.setExecutorType("platform");
        config.setCoreSize(8);
        config.setMaxSize(4);

        assertThatThrownBy(() -> DispatcherExecutorFactory.create(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("max-size")
                .hasMessageContaining("core-size");
    }

    @Test
    @DisplayName("Should reject an unknown executor type")
    void shouldRejectUnknownExecutorType() {
        ThreadPoolConfig config = new ThreadPoolConfig();
        config.setExecutorType("fixed");

        assertThatThrownBy(() -> DispatcherExecutorFactory.create(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("executor-type='fixed'")
                .hasMessageContaining("virtual, platform");
    }

    @Test
    @DisplayName("Should bind executor-type and platform pool properties")
    void shouldBindExecutorType() {
        Map<String, String> properties = Map.of(
                "event-flow.dispatcher.thread-pool.executor-type", "platform",
                "event-flow.dispatcher.thread-pool.core-size", "3",
                "event-flow.dispatcher.thread-pool.max-size", "9",
                "event-flow.dispatcher.thread-pool.queue-capacity", "27");
        Binder binder = new Binder(new MapConfigurationPropertySource(properties));

        EventFlowProperties bound = binder.bind("event-flow", EventFlowProperties.class).orElseGet(EventFlowProperties::new);
        ThreadPoolConfig config = bound.getDispatcher().getThreadPool();

        assertThat(config.getExecutorType()).isEqualTo("platform");
        assertThat(config.getCoreSize()).isEqualTo(3);
        assertThat(config.getMaxSize()).isEqualTo(9);
        assertThat(config.getQueueCapacity()).isEqualTo(27);
    }
}
