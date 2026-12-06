package io.github.vovten.eventflow.lifecycle.retry.repository.jdbc;

import io.github.vovten.eventflow.lifecycle.ack.AcceptedWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckDbBatchingOptions;
import io.github.vovten.eventflow.lifecycle.ack.AckWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.ack.HandledWrite;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryKey;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.retry.store.jdbc.JdbcEventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.lifecycle.store.db.JdbcEventStore;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.H2Dialect;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.MySqlDialect;
import io.github.vovten.eventflow.retry.RetryKind;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

@DisplayName("JdbcLifecycleRepository Ack Batch Tests")
class JdbcLifecycleRepositoryAckBatchTest {

    private static final String SERVICE = "test-service";

    private DataSource dataSource;
    private JdbcEventStore eventStore;
    private JdbcEventRetryStore retryStore;
    private JdbcLifecycleRepository repository;

    @BeforeEach
    void setUp() {
        dataSource = createH2DataSource("jdbc:h2:mem:ack-batch-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        eventStore = new JdbcEventStore(dataSource);
        retryStore = new JdbcEventRetryStore(dataSource);
        repository = new JdbcLifecycleRepository(dataSource, eventStore, retryStore);
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Connection conn = dataSource.getConnection();
                Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
        }
    }

    @Test
    @DisplayName("Should move handled events to HANDLED and delete both retry rows")
    void shouldApplyHandledBatch() {
        UUID first = saveEvent(EventStatus.PUBLISHED);
        UUID second = saveEvent(EventStatus.ACCEPTED);
        schedule(first, RetryKind.DELIVERY);
        schedule(first, RetryKind.PROCESSING);
        schedule(second, RetryKind.PROCESSING);

        int applied = repository.applyAckBatch(List.of(handled(first), handled(second)));

        assertThat(applied).isEqualTo(2);
        assertThat(status(first)).isEqualTo(EventStatus.HANDLED);
        assertThat(status(second)).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(first, RetryKind.DELIVERY)).isEmpty();
        assertThat(retryStore.find(first, RetryKind.PROCESSING)).isEmpty();
        assertThat(retryStore.find(second, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should not clear a retry row when the transition is rejected")
    void shouldNotClearRetryWhenTransitionRejected() {
        UUID eventId = saveEvent(EventStatus.DEAD);
        schedule(eventId, RetryKind.PROCESSING);

        int applied = repository.applyAckBatch(List.of(handled(eventId)));

        assertThat(applied).isZero();
        assertThat(status(eventId)).isEqualTo(EventStatus.DEAD);
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isPresent();
    }

    @Test
    @DisplayName("Should roll back a failed batch and reapply the writes per item")
    void shouldRollBackFailedBatchAndFallBackPerItem() throws SQLException {
        UUID eventId = saveEvent(EventStatus.PUBLISHED);
        schedule(eventId, RetryKind.DELIVERY);
        schedule(eventId, RetryKind.PROCESSING);

        JdbcEventStore spiedStore = spy(eventStore);
        doAnswer(invocation -> {
            invocation.callRealMethod();
            throw new SQLException("simulated batch failure");
        }).when(spiedStore).transitionStatusBatch(any(), anyList());
        JdbcLifecycleRepository failingRepository =
                new JdbcLifecycleRepository(dataSource, spiedStore, retryStore);
        AckWriteBatcher batcher = new AckWriteBatcher(failingRepository,
                new AckDbBatchingOptions(1, Duration.ofMillis(1), 10, 1));

        batcher.submit(handled(eventId));
        batcher.close();

        assertThat(batcher.fallbackItems()).isEqualTo(1);
        assertThat(status(eventId)).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should move accepted events to ACCEPTED, clear delivery and seed the watchdog")
    void shouldApplyAcceptedBatchAndSeedWatchdog() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY);
        Instant deadline = Instant.now().plusSeconds(600);

        int applied = repository.applyAckBatch(List.of(accepted(eventId, deadline)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(eventId)).isEqualTo(EventStatus.ACCEPTED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
        RetryTask watchdog = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(watchdog.reason()).isEqualTo(RetryReason.PROCESSING_TIMEOUT);
    }

    @Test
    @DisplayName("Should converge accepted-then-handled to HANDLED with no retry rows")
    void shouldConvergeAcceptedAndHandledToHandled() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY);

        List<AckWrite> batch = List.of(
                accepted(eventId, Instant.now().plusSeconds(600)),
                handled(eventId));

        int applied = repository.applyAckBatch(batch);

        assertThat(applied).isEqualTo(2);
        assertThat(status(eventId)).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should clear a watchdog row when handled arrives after acceptance")
    void shouldClearWatchdogWhenHandledAfterAccepted() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY);

        repository.applyAckBatch(List.of(accepted(eventId, Instant.now().plusSeconds(600))));
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isPresent();

        repository.applyAckBatch(List.of(handled(eventId)));

        assertThat(status(eventId)).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should clear the delivery row for a terminal event without changing the status")
    void shouldClearDeliveryForTerminalEvent() {
        UUID eventId = saveEvent(EventStatus.HANDLED);
        schedule(eventId, RetryKind.DELIVERY);

        int applied = repository.applyAckBatch(List.of(accepted(eventId, null)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(eventId)).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
    }

    @Test
    @DisplayName("Should ignore an accepted write for an unknown event")
    void shouldIgnoreUnknownAcceptedWrite() {
        int applied = repository.applyAckBatch(List.of(accepted(UUID.randomUUID(), null)));

        assertThat(applied).isZero();
    }

    @Test
    @DisplayName("Should report reliable batch update counts for H2 and not for MySQL")
    void shouldReportBatchUpdateCountCapability() {
        assertThat(eventStore.supportsBatchUpdateCounts()).isTrue();
        assertThat(H2Dialect.INSTANCE.batchUpdateCountsReliable()).isTrue();
        assertThat(MySqlDialect.INSTANCE.batchUpdateCountsReliable()).isFalse();
    }

    @Test
    @DisplayName("Should complete retry rows in a JDBC batch")
    void shouldCompleteRetriesInBatch() throws SQLException {
        UUID first = saveEvent(EventStatus.NEW);
        UUID second = saveEvent(EventStatus.NEW);
        schedule(first, RetryKind.DELIVERY);
        schedule(second, RetryKind.PROCESSING);

        try (Connection conn = dataSource.getConnection()) {
            int[] counts = retryStore.completeBatch(conn,
                    List.of(new RetryKey(first, RetryKind.DELIVERY),
                            new RetryKey(second, RetryKind.PROCESSING)));
            assertThat(counts).containsExactly(1, 1);
        }

        assertThat(retryStore.find(first, RetryKind.DELIVERY)).isEmpty();
        assertThat(retryStore.find(second, RetryKind.PROCESSING)).isEmpty();
    }

    private UUID saveEvent(EventStatus status) {
        UUID eventId = UUID.randomUUID();
        eventStore.save(StoredEvent.newEvent(
                eventId, "test.TestEvent", SERVICE, "{}", null, status));
        return eventId;
    }

    private void schedule(UUID eventId, RetryKind kind) {
        retryStore.schedule(RetryTask.pending(
                eventId, SERVICE, kind, 1, RetryReason.PUBLISH_FAILED,
                Instant.now().plusSeconds(60), null));
    }

    private EventStatus status(UUID eventId) {
        return eventStore.findById(eventId).orElseThrow().status();
    }

    private static HandledWrite handled(UUID eventId) {
        return new HandledWrite(eventId, "test.TestEvent", 1, RetryKind.PROCESSING);
    }

    private static AcceptedWrite accepted(UUID eventId, Instant deadline) {
        return new AcceptedWrite(eventId, "test.TestEvent", 1, SERVICE, deadline);
    }

    private static DataSource createH2DataSource(String url) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(url);
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }
}
