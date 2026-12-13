package io.github.vovten.eventflow.lifecycle.retry.repository.jdbc;

import io.github.vovten.eventflow.lifecycle.ack.AcceptedWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckDbBatchingOptions;
import io.github.vovten.eventflow.lifecycle.ack.AckWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.ack.HandledWrite;
import io.github.vovten.eventflow.lifecycle.ack.CompletedWrite;
import io.github.vovten.eventflow.lifecycle.ack.PublishedWrite;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryKey;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.retry.store.jdbc.JdbcEventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.lifecycle.store.db.JdbcEventStore;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.DatabaseDialect;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.SqlDialect;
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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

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
        AtomicBoolean firstBatch = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (firstBatch.compareAndSet(true, false)) {
                invocation.callRealMethod();
                throw new SQLException("simulated batch failure");
            }
            return invocation.callRealMethod();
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
    @DisplayName("Should filter a stale accepted write")
    void shouldFilterStaleAcceptedWrite() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY, 5);
        Instant deadline = Instant.now().plusSeconds(600);

        int applied = repository.applyAckBatch(List.of(accepted(eventId, deadline, 1)));

        assertThat(applied).isZero();
        assertThat(status(eventId)).isEqualTo(EventStatus.NEW);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isPresent();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should filter a stale handled write for its retry kind")
    void shouldFilterStaleHandledWrite() {
        UUID processingEvent = saveEvent(EventStatus.PUBLISHED);
        UUID deliveryEvent = saveEvent(EventStatus.PUBLISHED);
        schedule(processingEvent, RetryKind.PROCESSING, 5);
        schedule(deliveryEvent, RetryKind.DELIVERY, 5);

        int applied = repository.applyAckBatch(List.of(
                handled(processingEvent, RetryKind.PROCESSING, 1),
                handled(deliveryEvent, RetryKind.DELIVERY, 1)));

        assertThat(applied).isZero();
        assertThat(status(processingEvent)).isEqualTo(EventStatus.PUBLISHED);
        assertThat(status(deliveryEvent)).isEqualTo(EventStatus.PUBLISHED);
        assertThat(retryStore.find(processingEvent, RetryKind.PROCESSING)).isPresent();
        assertThat(retryStore.find(deliveryEvent, RetryKind.DELIVERY)).isPresent();
    }

    @Test
    @DisplayName("Should apply a write whose attempt matches the retry row")
    void shouldApplyWriteWhenAttemptMatchesRetryRow() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY, 2);

        int applied = repository.applyAckBatch(List.of(accepted(eventId, null, 2)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(eventId)).isEqualTo(EventStatus.ACCEPTED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
    }

    @Test
    @DisplayName("Should apply only fresh writes from a mixed batch")
    void shouldApplyOnlyFreshWritesFromMixedBatch() {
        UUID stale = saveEvent(EventStatus.NEW);
        UUID fresh = saveEvent(EventStatus.NEW);
        schedule(stale, RetryKind.DELIVERY, 5);

        int applied = repository.applyAckBatch(List.of(
                accepted(stale, Instant.now().plusSeconds(600), 1),
                accepted(fresh, null, 1)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(stale)).isEqualTo(EventStatus.NEW);
        assertThat(retryStore.find(stale, RetryKind.DELIVERY)).isPresent();
        assertThat(retryStore.find(stale, RetryKind.PROCESSING)).isEmpty();
        assertThat(status(fresh)).isEqualTo(EventStatus.ACCEPTED);
    }

    @Test
    @DisplayName("Should apply a publish-result write")
    void shouldApplyPublishedWrite() {
        UUID eventId = saveEvent(EventStatus.NEW);

        int applied = repository.applyAckBatch(List.of(published(eventId)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(eventId)).isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("Should not overwrite a newer status with a publish-result write")
    void shouldNotOverwriteNewerStatusWithPublishedWrite() {
        UUID eventId = saveEvent(EventStatus.ACCEPTED);

        int applied = repository.applyAckBatch(List.of(published(eventId)));

        assertThat(applied).isZero();
        assertThat(status(eventId)).isEqualTo(EventStatus.ACCEPTED);
    }

    @Test
    @DisplayName("Should converge published-then-accepted to ACCEPTED")
    void shouldConvergePublishedThenAcceptedToAccepted() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY);

        int applied = repository.applyAckBatch(List.of(
                published(eventId),
                accepted(eventId, null)));

        assertThat(applied).isEqualTo(2);
        assertThat(status(eventId)).isEqualTo(EventStatus.ACCEPTED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
    }

    @Test
    @DisplayName("Should filter a stale ack but still apply a publish-result write")
    void shouldFilterStaleAckButApplyPublishedWrite() {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY, 5);

        int applied = repository.applyAckBatch(List.of(
                accepted(eventId, null, 1),
                published(eventId)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(eventId)).isEqualTo(EventStatus.PUBLISHED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isPresent();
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
    @DisplayName("Should not seed a watchdog when handled is in the same batch")
    void shouldNotSeedWatchdogWhenHandledInSameBatch() throws SQLException {
        UUID eventId = saveEvent(EventStatus.NEW);
        schedule(eventId, RetryKind.DELIVERY);
        JdbcEventRetryStore spiedRetryStore = spy(retryStore);
        JdbcLifecycleRepository batchRepository =
                new JdbcLifecycleRepository(dataSource, eventStore, spiedRetryStore);

        int applied = batchRepository.applyAckBatch(List.of(
                accepted(eventId, Instant.now().plusSeconds(600)),
                handled(eventId)));

        assertThat(applied).isEqualTo(2);
        assertThat(status(eventId)).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
        verify(spiedRetryStore, never()).schedule(any(Connection.class), any(RetryTask.class));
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
        assertThat(SqlDialect.forDialect(DatabaseDialect.H2).batchUpdateCountsReliable()).isTrue();
        assertThat(SqlDialect.forDialect(DatabaseDialect.MYSQL).batchUpdateCountsReliable()).isFalse();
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
        schedule(eventId, kind, 1);
    }

    private void schedule(UUID eventId, RetryKind kind, int attempt) {
        retryStore.schedule(RetryTask.pending(
                eventId, SERVICE, kind, attempt, RetryReason.PUBLISH_FAILED,
                Instant.now().plusSeconds(60), null));
    }

    private EventStatus status(UUID eventId) {
        return eventStore.findById(eventId).orElseThrow().status();
    }

    private static HandledWrite handled(UUID eventId) {
        return handled(eventId, RetryKind.PROCESSING, 1);
    }

    private static HandledWrite handled(UUID eventId, RetryKind kind, int attempt) {
        return new HandledWrite(eventId, "test.TestEvent", attempt, kind);
    }

    private static AcceptedWrite accepted(UUID eventId, Instant deadline) {
        return accepted(eventId, deadline, 1);
    }

    private static AcceptedWrite accepted(UUID eventId, Instant deadline, int attempt) {
        return new AcceptedWrite(eventId, "test.TestEvent", attempt, SERVICE, deadline);
    }

    private static PublishedWrite published(UUID eventId) {
        return new PublishedWrite(eventId, "test.TestEvent", 1);
    }

    @Test
    @DisplayName("Should keep persisted completions UNDEFINED and clear the retry flag")
    void shouldApplyPersistedCompletions() {
        UUID first = saveEvent(EventStatus.UNDEFINED);
        UUID second = saveEvent(EventStatus.UNDEFINED);

        int applied = repository.applyAckBatch(List.of(
                completed(first), completed(second)));

        assertThat(applied).isEqualTo(2);
        assertThat(status(first)).isEqualTo(EventStatus.UNDEFINED);
        assertThat(status(second)).isEqualTo(EventStatus.UNDEFINED);
        assertThat(eventStore.findById(first).orElseThrow().retry()).isFalse();
        assertThat(eventStore.findById(second).orElseThrow().retry()).isFalse();
    }

    @Test
    @DisplayName("Should count only existing rows when persisted completions miss an event")
    void shouldSkipMissingPersistedCompletions() {
        UUID known = saveEvent(EventStatus.UNDEFINED);
        UUID missing = UUID.randomUUID();

        int applied = repository.applyAckBatch(List.of(
                completed(known), completed(missing)));

        assertThat(applied).isEqualTo(1);
        assertThat(status(known)).isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("Should refresh persisted completions through the per-item fallback")
    void shouldApplySinglePersistedCompletion() {
        UUID eventId = saveEvent(EventStatus.UNDEFINED);

        assertThat(repository.tryOnPersistedCompleted(eventId)).isTrue();
        assertThat(status(eventId)).isEqualTo(EventStatus.UNDEFINED);
    }

    private static CompletedWrite completed(UUID eventId) {
        return new CompletedWrite(eventId, "test.TestEvent");
    }

    private static DataSource createH2DataSource(String url) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(url);
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }
}
