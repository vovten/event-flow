package io.github.vovten.eventflow.autoconfig.config;

import com.zaxxer.hikari.HikariDataSource;
import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.lifecycle.ack.AckHandler;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.repository.jdbc.JdbcLifecycleRepository;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import javax.sql.DataSource;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.context.support.TestPropertySourceUtils.addInlinedPropertiesToEnvironment;

@DisplayName("Ack DB Batching Configuration Tests")
class AckDbBatchingConfigurationTest {

    @Test
    @DisplayName("Should create AckWriteBatcher and wire it into AckHandler for a JDBC repository")
    void shouldCreateBatcherForJdbcRepository() {
        HikariDataSource pool = h2DataSource();
        try (AnnotationConfigApplicationContext ctx = newContext(pool, dbProps(), true)) {
            assertThat(ctx.getBean(LifecycleRepository.class))
                    .isInstanceOf(JdbcLifecycleRepository.class);
            assertThat(ctx.getBean(AckWriteBatcher.class)).isNotNull();

            AckHandler handler = ctx.getBean(AckHandler.class);
            assertThat(handler).isNotNull();
        } finally {
            pool.close();
        }
    }

    @Test
    @DisplayName("Should not create AckWriteBatcher for an in-memory repository")
    void shouldNotCreateBatcherForInMemoryRepository() {
        try (AnnotationConfigApplicationContext ctx = newContext(null, inMemoryProps(), true)) {
            assertThat(ctx.getBeanProvider(AckWriteBatcher.class).getIfAvailable()).isNull();
            assertThat(ctx.getBean(AckHandler.class)).isNotNull();
        }
    }

    @Test
    @DisplayName("Should not create AckWriteBatcher when durable retries are disabled")
    void shouldNotCreateBatcherWithoutRepository() {
        HikariDataSource pool = h2DataSource();
        try (AnnotationConfigApplicationContext ctx = newContext(pool, dbPropsWithoutRetry(), false)) {
            assertThat(ctx.getBeanNamesForType(LifecycleRepository.class)).isEmpty();
            assertThat(ctx.getBeanProvider(AckWriteBatcher.class).getIfAvailable()).isNull();
        } finally {
            pool.close();
        }
    }

    private static AnnotationConfigApplicationContext newContext(DataSource dataSource,
                                                                 EventFlowProperties props,
                                                                 boolean retryEnabled) {
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        addInlinedPropertiesToEnvironment(ctx,
                "event-flow.publisher.lifecycle.enabled=true",
                "event-flow.publisher.lifecycle.retry.delivery.enabled=" + retryEnabled,
                "event-flow.publisher.lifecycle.ack-db-batching.enabled=true");
        if (dataSource != null) {
            ctx.registerBean("dataSource", DataSource.class, () -> dataSource);
        }
        ctx.registerBean("properties", EventFlowProperties.class, () -> props);
        ctx.registerBean("eventPublisher", EventPublisher.class, () -> event ->
                CompletableFuture.completedFuture(SendResults.empty()));
        ctx.register(LifecycleConfiguration.class);
        ctx.refresh();
        return ctx;
    }

    private static EventFlowProperties dbProps() {
        EventFlowProperties props = new EventFlowProperties();
        props.getPublisher().setEnabled(true);
        props.getPublisher().getLifecycle().setEnabled(true);
        props.getPublisher().getLifecycle().setServiceName("test-service");
        props.getPublisher().getLifecycle().getStore().setAutoInitSchema(true);
        props.getPublisher().getLifecycle().getRetry().getDelivery().setEnabled(true);
        props.getPublisher().getLifecycle().getAckDbBatching().setEnabled(true);
        return props;
    }

    private static EventFlowProperties dbPropsWithoutRetry() {
        EventFlowProperties props = dbProps();
        props.getPublisher().getLifecycle().getRetry().getDelivery().setEnabled(false);
        return props;
    }

    private static EventFlowProperties inMemoryProps() {
        EventFlowProperties props = new EventFlowProperties();
        props.getPublisher().setEnabled(true);
        props.getPublisher().getLifecycle().setEnabled(true);
        props.getPublisher().getLifecycle().setServiceName("test-service");
        props.getPublisher().getLifecycle().getStore().setType("in-memory");
        props.getPublisher().getLifecycle().getRetry().getDelivery().setEnabled(true);
        props.getPublisher().getLifecycle().getAckDbBatching().setEnabled(true);
        return props;
    }

    private static HikariDataSource h2DataSource() {
        HikariDataSource pool = new HikariDataSource();
        pool.setJdbcUrl("jdbc:h2:mem:ack-batching-" + UUID.randomUUID());
        pool.setUsername("sa");
        pool.setPassword("");
        pool.setMaximumPoolSize(4);
        return pool;
    }
}
