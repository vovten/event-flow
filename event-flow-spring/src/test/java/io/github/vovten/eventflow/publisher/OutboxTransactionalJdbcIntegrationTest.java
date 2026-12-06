package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.support.AbstractTestEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.db.JdbcEventStore;
import io.github.vovten.eventflow.lifecycle.store.db.SchemaInitializer;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.DatabaseDialect;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.SqlDialect;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Outbox transactional JDBC integration")
class OutboxTransactionalJdbcIntegrationTest {

    private JdbcDataSource dataSource;
    private JdbcEventStore eventStore;
    private TransactionTemplate tx;

    @BeforeEach
    void setUp() {
        dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:outbox-it-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        dataSource.setUser("sa");
        dataSource.setPassword("");
        new SchemaInitializer(dataSource, "event_store", SqlDialect.forDialect(DatabaseDialect.H2), io.github.vovten.eventflow.lifecycle.store.db.UuidType.NATIVE).ensureSchema();

        DataSourceTransactionManager tm = new DataSourceTransactionManager(dataSource);
        tx = new TransactionTemplate(tm);
        eventStore = new JdbcEventStore(new TransactionAwareDataSourceProxy(dataSource), "event_store", io.github.vovten.eventflow.lifecycle.store.db.dialect.DatabaseDialect.H2, false);
    }

    @AfterEach
    void tearDown() {
        // H2 in-memory DB is scoped by URL; no explicit close needed.
    }

    @Test
    @DisplayName("Should persist outbox row in business TX and dispatch only after commit")
    void shouldPersistBeforeCommitAndDispatchAfterCommit() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        EventPublisher publisher = publisher(sendCalled);
        ManagedOutboxEvent event = new ManagedOutboxEvent("commit-case");
        AtomicReference<CompletableFuture<SendResults>> futureRef = new AtomicReference<>();

        tx.executeWithoutResult(status -> {
            futureRef.set(publisher.publish(event));
            assertThat(sendCalled.get()).as("dispatch must not happen before commit").isFalse();
            assertThat(eventStore.findById(event.eventId())).as("row must be visible in TX").isPresent();
            assertThat(eventStore.findById(event.eventId()).orElseThrow().status()).isEqualTo(EventStatus.NEW);
        });

        SendResults results = futureRef.get().join();
        assertThat(results.isAllSuccess()).isTrue();
        assertThat(sendCalled.get()).isTrue();
        assertThat(eventStore.findById(event.eventId())).isPresent();
    }

    @Test
    @DisplayName("Should rollback persisted outbox row when business transaction rolls back")
    void shouldRollbackPersistedRowOnBusinessRollback() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        EventPublisher publisher = publisher(sendCalled);
        ManagedOutboxEvent event = new ManagedOutboxEvent("rollback-case");
        AtomicReference<CompletableFuture<SendResults>> futureRef = new AtomicReference<>();

        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            futureRef.set(publisher.publish(event));
            assertThat(eventStore.findById(event.eventId())).as("row exists before rollback").isPresent();
            throw new RuntimeException("boom");
        })).isInstanceOf(RuntimeException.class).hasMessage("boom");

        assertThat(sendCalled.get()).as("dispatch must not happen on rollback").isFalse();
        assertThat(eventStore.findById(event.eventId())).as("row must be rolled back").isEmpty();
        assertThat(futureRef.get()).isNotNull();
        assertThat(futureRef.get().isCompletedExceptionally()).isTrue();
    }

    private EventPublisher publisher(AtomicBoolean sendCalled) {
        OutTransport transport = new OutTransport() {
            @Override
            public String name() {
                return "test-transport";
            }

            @Override
            public CompletableFuture<SendResult> send(Event event) {
                sendCalled.set(true);
                return CompletableFuture.completedFuture(SendResult.success("test-destination"));
            }
        };
        EventChannel channel = new InternalEventChannel(transport);
        // Build real Spring publisher: transactional + lifecycle (outbox enabled by default).
        return SpringEventPublisherBuilder.create(channel)
                .transactional()
                .lifecycleAware(eventStore)
                .service("test-service")
                .build();
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    private static final class ManagedOutboxEvent extends AbstractTestEvent {
        private final String data;

        private ManagedOutboxEvent(String data) {
            super();
            this.data = data;
        }

        @Override
        public Class<? extends Event> type() {
            return ManagedOutboxEvent.class;
        }

        public String getData() {
            return data;
        }
    }
}
