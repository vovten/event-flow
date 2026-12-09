package io.github.vovten.eventflow.lifecycle.store.db;

import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@DisplayName("JdbcEventStore Tests")
class JdbcEventStoreTest {

    private DataSource dataSource;

    @BeforeEach
    void setUp() {
        dataSource = createH2DataSource("jdbc:h2:mem:eventflow-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Connection conn = dataSource.getConnection();
                Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
        }
    }

    private static DataSource createH2DataSource(String url) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(url);
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }

    @Test
    @DisplayName("DEFECT-2.6: Should fail fast when the dialect cannot be detected")
    void shouldFailFastWhenDialectCannotBeDetected() throws SQLException {
        DataSource failing = mock(DataSource.class);
        when(failing.getConnection()).thenThrow(new SQLException("no connection"));

        assertThatThrownBy(() -> new JdbcEventStore(failing, "event_store", false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to detect database dialect");
    }

    @Test
    @DisplayName("DEFECT-2.6: Should fail fast for an unsupported database instead of assuming PostgreSQL")
    void shouldFailFastForUnsupportedDatabase() throws SQLException {
        DataSource unsupported = mock(DataSource.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(unsupported.getConnection()).thenReturn(connection);
        when(connection.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseProductName()).thenReturn("SQLite");

        assertThatThrownBy(() -> new JdbcEventStore(unsupported, "event_store", false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Unsupported database")
                .hasMessageContaining("SQLite");
    }

    @Test
    @DisplayName("Should create table with default name")
    void shouldCreateTableWithDefaultName() throws SQLException {
        new JdbcEventStore(dataSource);
        assertThat(tableExists("EVENT_STORE")).isTrue();
    }

    @Test
    @DisplayName("Should create table with custom name")
    void shouldCreateTableWithCustomName() throws SQLException {
        new JdbcEventStore(dataSource, "my_events");
        assertThat(tableExists("my_events")).isTrue();
        assertThat(tableExists("EVENT_STORE")).isFalse();
    }

    @Test
    @DisplayName("Should fail at construction when autoInitSchema is false and table does not exist")
    void shouldFailWhenTableDoesNotExistOnConstruction() {
        assertThatThrownBy(() -> new JdbcEventStore(dataSource, "event_store", false))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not exist");
    }

    @Test
    @DisplayName("Should succeed when autoInitSchema is false and table already exists")
    void shouldSucceedWhenTableExistsAutoInitFalse() throws SQLException {
        new JdbcEventStore(dataSource, "event_store", true);
        assertThat(tableExists("EVENT_STORE")).isTrue();

        // Now create a second store with autoInitSchema=false — should not throw
        new JdbcEventStore(dataSource, "event_store", false);
    }

    @Test
    @DisplayName("Should save and find event by ID")
    void shouldSaveAndFindById() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        StoredEvent event = StoredEvent.newEvent(eventId, "test.TestEvent", null, "{\"data\":\"test\"}", null);

        store.save(event);

        Optional<StoredEvent> found = store.findById(eventId);
        assertThat(found).isPresent();
        assertThat(found.get().eventId()).isEqualTo(eventId);
        assertThat(found.get().eventType()).isEqualTo("test.TestEvent");
        assertThat(found.get().payload()).isEqualTo("{\"data\":\"test\"}");
        assertThat(found.get().status()).isEqualTo(EventStatus.NEW);
        assertThat(found.get().retryCount()).isZero();
        assertThat(found.get().createdAt()).isNotNull();
        assertThat(found.get().updatedAt()).isNotNull();
    }

    @Test
    @DisplayName("Should return empty when event not found")
    void shouldReturnEmptyWhenNotFound() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        assertThat(store.findById(UUID.randomUUID())).isEmpty();
    }

    @Test
    @DisplayName("Should report insert-or-ignore unsupported on plain H2")
    void shouldReportInsertOrIgnoreUnsupportedOnPlainH2() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        assertThat(store.supportsInsertOrIgnore()).isFalse();
    }

    @Test
    @DisplayName("Should insert-or-ignore on H2 in PostgreSQL compatibility mode")
    void shouldInsertOrIgnoreOnH2PostgresMode() throws SQLException {
        DataSource postgresMode = createH2DataSource(
                "jdbc:h2:mem:eventflow-upsert-" + UUID.randomUUID()
                        + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1");
        try {
            JdbcEventStore store = new JdbcEventStore(postgresMode);
            assertThat(store.supportsInsertOrIgnore()).isTrue();
            UUID eventId = UUID.randomUUID();
            StoredEvent event = StoredEvent.newEvent(eventId, "test.T", null, "{}", null);

            assertThat(store.saveOrIgnore(event)).isTrue();
            assertThat(store.saveOrIgnore(event)).isFalse();

            StoredEvent stored = store.findById(eventId).orElseThrow();
            assertThat(stored.eventId()).isEqualTo(eventId);
            assertThat(stored.status()).isEqualTo(EventStatus.NEW);
        } finally {
            dropAllObjects(postgresMode);
        }
    }

    private static void dropAllObjects(DataSource source) throws SQLException {
        try (Connection conn = source.getConnection();
                Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
        }
    }

    @Test
    @DisplayName("Should throw on duplicate event ID")
    void shouldThrowOnDuplicate() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        StoredEvent event = StoredEvent.newEvent(eventId, "test.T", null, "{}", null);

        store.save(event);
        assertThatThrownBy(() -> store.save(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(eventId.toString());
    }

    @Test
    @DisplayName("Should update status to PUBLISHED")
    void shouldUpdateStatus() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        store.updateStatus(eventId, EventStatus.PUBLISHED, null);

        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.PUBLISHED);
        assertThat(updated.errorDetails()).isNull();
        assertThat(updated.updatedAt()).isAfter(updated.createdAt());
    }

    @Test
    @DisplayName("Should update status with error details")
    void shouldUpdateStatusWithError() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        store.updateStatus(eventId, EventStatus.FAILED, "timeout");

        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.FAILED);
        assertThat(updated.errorDetails()).isEqualTo("timeout");
    }

    @Test
    @DisplayName("Should increment retry count on NEW status update")
    void shouldIncrementRetryOnNewStatus() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        store.updateStatus(eventId, EventStatus.FAILED, "err");
        store.updateStatus(eventId, EventStatus.NEW, null);

        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retryCount()).isEqualTo(1);
        assertThat(updated.errorDetails()).isNull();
    }

    @Test
    @DisplayName("Should not increment retry count on NEW status update for manual retry")
    void shouldNotIncrementRetryOnManualRetry() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        store.updateStatus(eventId, EventStatus.FAILED, "err");
        store.markForRetry(eventId);
        store.updateStatus(eventId, EventStatus.NEW, null);

        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retry()).isTrue();
        assertThat(updated.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should throw when updating non-existent event")
    void shouldThrowWhenUpdatingNonExistent() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        assertThatThrownBy(() ->
                store.updateStatus(UUID.randomUUID(), EventStatus.PUBLISHED, null)
        ).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    @DisplayName("Should limit results in findByStatuses with limit parameter")
    void shouldLimitFindByStatuses() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID[] ids = new UUID[5];
        for (int i = 0; i < 5; i++) {
            ids[i] = UUID.randomUUID();
            store.save(StoredEvent.newEvent(ids[i], "test.T", null, "{}", null));
            store.updateStatus(ids[i], EventStatus.FAILED, "err");
        }

        Instant deadline = Instant.now().plusSeconds(1);
        List<StoredEvent> limited = store.findByStatuses(
                List.of(EventStatus.FAILED), deadline, 2);

        assertThat(limited).hasSize(2);
    }

    @Test
    @DisplayName("Should paginate findByStatusesAfterCursor strictly past the keyset cursor")
    void shouldPaginateFindByStatusesAfterCursor() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        Instant base = Instant.now().minusSeconds(600);
        UUID[] ids = new UUID[5];
        for (int i = 0; i < 5; i++) {
            ids[i] = UUID.randomUUID();
            store.save(new StoredEvent(ids[i], "test.T", null, "{}", null, null,
                    EventStatus.HANDLED, 0, false, base.plusSeconds(i), base.plusSeconds(i), null));
        }
        Instant deadline = Instant.now();

        List<StoredEvent> firstPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, null, null, 2);
        assertThat(firstPage).hasSize(2);
        assertThat(firstPage.get(0).eventId()).isEqualTo(ids[0]);
        assertThat(firstPage.get(1).eventId()).isEqualTo(ids[1]);

        StoredEvent last = firstPage.get(1);
        List<StoredEvent> secondPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, last.updatedAt(), last.eventId(), 2);
        assertThat(secondPage).hasSize(2);
        assertThat(secondPage.get(0).eventId()).isEqualTo(ids[2]);

        StoredEvent last2 = secondPage.get(1);
        List<StoredEvent> thirdPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, last2.updatedAt(), last2.eventId(), 2);
        assertThat(thirdPage).hasSize(1);
        assertThat(thirdPage.get(0).eventId()).isEqualTo(ids[4]);

        StoredEvent last3 = thirdPage.get(0);
        List<StoredEvent> emptyPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, last3.updatedAt(), last3.eventId(), 2);
        assertThat(emptyPage).isEmpty();
    }

    @Test
    @DisplayName("Should break updated_at ties by event_id in database byte order across pages")
    void shouldBreakTiedTimestampsByEventIdByteOrder() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        Instant ts = Instant.now().minusSeconds(60);
        UUID[] tied = {
                new UUID(1L, 1L),
                new UUID(1L, 2L),
                new UUID(-1L, 1L),
                new UUID(-1L, 2L),
        };
        for (UUID id : tied) {
            store.save(new StoredEvent(id, "test.T", null, "{}", null, null,
                    EventStatus.HANDLED, 0, false, ts, ts, null));
        }

        List<UUID> scanned = new ArrayList<>();
        Instant cursorUpdated = null;
        UUID cursorEventId = null;
        for (int page = 0; page < 2; page++) {
            List<StoredEvent> batch = store.findByStatusesAfterCursor(
                    List.of(EventStatus.HANDLED), Instant.now(), cursorUpdated, cursorEventId, 2);
            assertThat(batch).hasSize(2);
            batch.forEach(event -> scanned.add(event.eventId()));
            cursorUpdated = batch.getLast().updatedAt();
            cursorEventId = batch.getLast().eventId();
        }

        // unsigned byte order: UUIDs with mostSigBits 1 sort before UUIDs with
        // the high bit set (0xFFFF_FFFF_FFFF_FFFF), within each group by
        // leastSigBits ascending — the same order InMemoryEventStore uses
        assertThat(scanned).containsExactly(tied[0], tied[1], tied[2], tied[3]);
    }

    @Test
    @DisplayName("Should filter by service before applying the limit in findByStatusesAndService")
    void shouldFilterFindByStatusesAndService() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        Instant old = Instant.now().minusSeconds(60);
        Instant recent = Instant.now().minusSeconds(10);
        for (int i = 0; i < 2; i++) {
            store.save(new StoredEvent(UUID.randomUUID(), "test.T", "other-service", "{}",
                    null, null, EventStatus.FAILED, 0, false, old, old, "err"));
        }
        UUID ownId = UUID.randomUUID();
        store.save(new StoredEvent(ownId, "test.T", "own-service", "{}",
                null, null, EventStatus.FAILED, 0, false, recent, recent, "err"));

        List<StoredEvent> results = store.findByStatusesAndService(
                List.of(EventStatus.FAILED), Instant.now().plusSeconds(1), 1, "own-service");

        assertThat(results).hasSize(1);
        assertThat(results.get(0).eventId()).isEqualTo(ownId);
    }

    @Test
    @DisplayName("Should require a service in findByStatusesAndService")
    void shouldRejectNullServiceInFindByStatusesAndService() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        assertThatThrownBy(() -> store.findByStatusesAndService(
                List.of(EventStatus.FAILED), Instant.now(), 10, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service must not be null");
    }

    @Test
    @DisplayName("Should filter retryable events by service when service is provided")
    void shouldFilterRetryableEventsByService() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID ownId = UUID.randomUUID();
        UUID foreignId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(ownId, "test.A", "svc-a", "{}", null));
        store.save(StoredEvent.newEvent(foreignId, "test.B", "svc-b", "{}", null));
        store.updateStatus(ownId, EventStatus.FAILED, "err");
        store.updateStatus(foreignId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plus(1, ChronoUnit.DAYS);
        List<StoredEvent> results = store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, "svc-a");

        assertThat(results).hasSize(1);
        assertThat(results.getFirst().eventId()).isEqualTo(ownId);
    }

    @Test
    @DisplayName("Should return retry-flagged event even when its updatedAt is after the deadline")
    void shouldFindRetryFlaggedEventAfterDeadline() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID markedId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(markedId, "test.A", "svc-a", "{}", null));
        store.markForRetry(markedId);

        UUID failedId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(failedId, "test.B", "svc-a", "{}", null));
        store.updateStatus(failedId, EventStatus.FAILED, "err");

        // Both events were touched "now", which is NOT before this past deadline
        Instant deadline = Instant.now().minus(1, ChronoUnit.SECONDS);
        List<StoredEvent> results = store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, "svc-a");

        // Manual retry bypasses the backoff cutoff, the ordinary FAILED event does not
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().eventId()).isEqualTo(markedId);
        assertThat(results.getFirst().retry()).isTrue();
    }

    @Test
    @DisplayName("Should find manually flagged events of a service with a limit")
    void shouldFindManualRetryFlagged() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID ownId = UUID.randomUUID();
        UUID foreignId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(ownId, "test.A", "svc-a", "{}", null));
        store.save(StoredEvent.newEvent(foreignId, "test.B", "svc-b", "{}", null));
        store.markForRetry(ownId);
        store.markForRetry(foreignId);

        List<StoredEvent> results = store.findManualRetryFlagged("svc-a", 10);

        assertThat(results).extracting(StoredEvent::eventId).containsExactly(ownId);
        assertThat(store.findManualRetryFlagged("svc-a", 0)).isEmpty();
    }

    @Test
    @DisplayName("Should throw NullPointerException when service is null")
    void shouldRejectNullService() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", "svc-a", "{}", null));
        store.updateStatus(eventId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plus(1, ChronoUnit.DAYS);
        assertThatThrownBy(() -> store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service must not be null");
    }

    @Test
    @DisplayName("Should return no events when service does not match")
    void shouldReturnEmptyWhenServiceDoesNotMatch() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", "svc-a", "{}", null));
        store.updateStatus(eventId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plus(1, ChronoUnit.DAYS);
        assertThat(store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, "other-service")).isEmpty();
    }

    @Test
    @DisplayName("Should find events by status and age")
    void shouldFindByStatusAndAge() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.FAILED, "err");

        StoredEvent stored = store.findById(eventId).orElseThrow();
        Instant updatedAt = stored.updatedAt();

        // Should not find events newer than a deadline before the update
        Instant justBeforeUpdate = updatedAt.minusSeconds(1);
        assertThat(store.findByStatus(EventStatus.FAILED, justBeforeUpdate)).isEmpty();

        // Should find events older than 'before' when queried with a future deadline
        Instant farFuture = updatedAt.plusSeconds(1);
        List<StoredEvent> results = store.findByStatus(EventStatus.FAILED, farFuture);
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().eventId()).isEqualTo(eventId);
    }

    @Test
    @DisplayName("Should return empty when no events match status")
    void shouldReturnEmptyWhenNoMatch() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        store.save(StoredEvent.newEvent(UUID.randomUUID(), "test.T", null, "{}", null));

        List<StoredEvent> results = store.findByStatus(EventStatus.HANDLED, Instant.now().plus(1, ChronoUnit.DAYS));
        assertThat(results).isEmpty();
    }

    @Test
    @DisplayName("Should work with custom table name")
    void shouldWorkWithCustomTableName() {
        JdbcEventStore store = new JdbcEventStore(dataSource, "my_events");
        UUID eventId = UUID.randomUUID();
        StoredEvent event = StoredEvent.newEvent(eventId, "test.T", null, "{}", null);

        store.save(event);
        assertThat(store.findById(eventId)).isPresent();

        store.updateStatus(eventId, EventStatus.HANDLED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should handle full event lifecycle")
    void shouldHandleFullLifecycle() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();

        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);

        store.updateStatus(eventId, EventStatus.FAILED, "err");
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);

        store.updateStatus(eventId, EventStatus.NEW, null);
        assertThat(store.findById(eventId).orElseThrow().retryCount()).isEqualTo(1);

        store.updateStatus(eventId, EventStatus.PUBLISHED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.PUBLISHED);

        store.updateStatus(eventId, EventStatus.HANDLED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should store and retrieve process ID")
    void shouldStoreProcessId() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        UUID processId = UUID.randomUUID();
        StoredEvent event = StoredEvent.newEvent(eventId, "test.T", null, "{}", processId);

        store.save(event);
        StoredEvent found = store.findById(eventId).orElseThrow();
        assertThat(found.processId()).isEqualTo(processId);
    }

    @Test
    @DisplayName("Should store and retrieve channels")
    void shouldStoreChannels() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        String channels = "io.github.vovten.eventflow.channel.ExternalEventChannel";
        StoredEvent event = new StoredEvent(eventId, "test.T", "svc-a", "{}",
                channels, null, EventStatus.NEW, 0, false,
                Instant.now(), Instant.now(), null);

        store.save(event);

        StoredEvent found = store.findById(eventId).orElseThrow();
        assertThat(found.channels()).isEqualTo(channels);
    }

    @Test
    @DisplayName("Should store event with null channels")
    void shouldStoreNullChannels() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        StoredEvent event = new StoredEvent(eventId, "test.T", "svc-a", "{}",
                null, null, EventStatus.NEW, 0, false,
                Instant.now(), Instant.now(), null);

        store.save(event);

        StoredEvent found = store.findById(eventId).orElseThrow();
        assertThat(found.channels()).isNull();
    }

    @Test
    @DisplayName("Should work with BINARY(16) UUID strategy")
    void shouldWorkWithBinaryUuidStrategy() {
        JdbcEventStore store = new JdbcEventStore(dataSource, "event_store", UuidType.BINARY);
        UUID eventId = UUID.randomUUID();
        UUID processId = UUID.randomUUID();
        StoredEvent event = StoredEvent.newEvent(eventId, "test.BinaryEvent", null,
                "{\"data\":\"binary-test\"}", processId);

        store.save(event);

        StoredEvent found = store.findById(eventId).orElseThrow();
        assertThat(found.eventId()).isEqualTo(eventId);
        assertThat(found.eventType()).isEqualTo("test.BinaryEvent");
        assertThat(found.payload()).isEqualTo("{\"data\":\"binary-test\"}");
        assertThat(found.processId()).isEqualTo(processId);
        assertThat(found.status()).isEqualTo(EventStatus.NEW);
        assertThat(found.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should handle full lifecycle with BINARY(16) UUID strategy")
    void shouldHandleFullLifecycleWithBinaryUuid() {
        JdbcEventStore store = new JdbcEventStore(dataSource, "event_store_bin", UuidType.BINARY);
        UUID eventId = UUID.randomUUID();

        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);

        store.updateStatus(eventId, EventStatus.FAILED, "err");
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);

        store.updateStatus(eventId, EventStatus.NEW, null);
        assertThat(store.findById(eventId).orElseThrow().retryCount()).isEqualTo(1);

        store.updateStatus(eventId, EventStatus.PUBLISHED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.PUBLISHED);

        store.updateStatus(eventId, EventStatus.HANDLED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should work with schema-qualified table name and create column comments")
    void shouldWorkWithSchemaQualifiedTableName() throws SQLException {
        // Create the schema before store initialization
        try (Connection conn = dataSource.getConnection();
                Statement st = conn.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS myschema");
        }

        String qualifiedName = "myschema.event_store";
        JdbcEventStore store = new JdbcEventStore(dataSource, qualifiedName);

        // Basic CRUD should work
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        assertThat(store.findById(eventId)).isPresent();

        store.updateStatus(eventId, EventStatus.PUBLISHED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.PUBLISHED);

        // Verify column comments were created
        try (Connection conn = dataSource.getConnection();
                Statement st = conn.createStatement()) {
            ResultSet rs = st.executeQuery(
                    "SELECT REMARKS FROM INFORMATION_SCHEMA.TABLES " +
                    "WHERE TABLE_SCHEMA = 'MYSCHEMA' AND TABLE_NAME = 'EVENT_STORE'");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("REMARKS"))
                    .isEqualTo("Event store for persistent event lifecycle tracking");

            rs = st.executeQuery(
                    "SELECT COLUMN_NAME, REMARKS FROM INFORMATION_SCHEMA.COLUMNS " +
                    "WHERE TABLE_SCHEMA = 'MYSCHEMA' AND TABLE_NAME = 'EVENT_STORE' " +
                    "AND REMARKS IS NOT NULL");
            // Should have at least 10 column comments
            int commentCount = 0;
            while (rs.next()) {
                commentCount++;
                assertThat(rs.getString("REMARKS")).isNotBlank();
            }
            assertThat(commentCount).isGreaterThanOrEqualTo(10);
        }
    }

    @Test
    @DisplayName("Should delete events by statuses before deadline")
    void shouldDeleteByStatuses() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        UUID eventId2 = UUID.randomUUID();
        StoredEvent event2 = StoredEvent.newEvent(eventId2, "test.T", null, "{}", null);
        store.save(event2);
        store.updateStatus(eventId2, EventStatus.UNDEFINED, null);

        UUID eventId3 = UUID.randomUUID();
        StoredEvent event3 = StoredEvent.newEvent(eventId3, "test.T", null, "{}", null);
        store.save(event3);
        store.updateStatus(eventId3, EventStatus.FAILED, "error");

        Instant deadline = Instant.now().plusSeconds(1);
        int deleted = store.deleteByStatuses(
                List.of(EventStatus.HANDLED, EventStatus.UNDEFINED), deadline, 100);

        assertThat(deleted).isEqualTo(2);
        assertThat(store.findById(eventId)).isEmpty();
        assertThat(store.findById(eventId2)).isEmpty();
        assertThat(store.findById(eventId3)).isPresent();
        assertThat(store.findById(eventId3).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
    }

    @Test
    @DisplayName("Should delete nothing when no events match statuses")
    void shouldDeleteNothingWhenNoMatch() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.PUBLISHED, null);

        Instant deadline = Instant.now().plusSeconds(1);
        int deleted = store.deleteByStatuses(
                List.of(EventStatus.HANDLED, EventStatus.UNDEFINED), deadline, 100);

        assertThat(deleted).isZero();
        assertThat(store.findById(eventId)).isPresent();
    }

    @Test
    @DisplayName("Should delete nothing when deadline is in the past")
    void shouldDeleteNothingWhenDeadlineInPast() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        Instant deadline = Instant.now().minusSeconds(1);
        int deleted = store.deleteByStatuses(
                List.of(EventStatus.HANDLED), deadline, 100);

        assertThat(deleted).isZero();
        assertThat(store.findById(eventId)).isPresent();
    }

    @Test
    @DisplayName("Should delete no more than batch size in a single call")
    void shouldDeleteAtMostBatchSize() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID[] ids = new UUID[5];
        for (int i = 0; i < 5; i++) {
            ids[i] = UUID.randomUUID();
            store.save(StoredEvent.newEvent(ids[i], "test.T", null, "{}", null));
            store.updateStatus(ids[i], EventStatus.HANDLED, null);
        }

        Instant deadline = Instant.now().plusSeconds(1);
        // batchSize = 2 — deletes at most 2 events in one call
        int deleted = store.deleteByStatuses(List.of(EventStatus.HANDLED), deadline, 2);

        assertThat(deleted).isEqualTo(2);
        // Remaining 3 events should still be in the store
        int remaining = 0;
        for (UUID id : ids) {
            if (store.findById(id).isPresent()) {
                remaining++;
            }
        }
        assertThat(remaining).isEqualTo(3);
    }

    @Test
    @DisplayName("Should create table with default name and verify column comments")
    void shouldCreateTableWithDefaultNameAndComments() throws SQLException {
        new JdbcEventStore(dataSource);
        assertThat(tableExists("EVENT_STORE")).isTrue();

        try (Connection conn = dataSource.getConnection();
                Statement st = conn.createStatement()) {
            ResultSet rs = st.executeQuery(
                    "SELECT REMARKS FROM INFORMATION_SCHEMA.TABLES " +
                    "WHERE TABLE_SCHEMA = 'PUBLIC' AND TABLE_NAME = 'EVENT_STORE'");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString("REMARKS"))
                    .isEqualTo("Event store for persistent event lifecycle tracking");
        }
    }

    @Test
    @DisplayName("Should apply a transition from an allowed source status")
    void shouldApplyAllowedTransition() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);

        assertThat(applied).isTrue();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("Should reject a transition from a non-allowed source status")
    void shouldRejectTransitionFromNonAllowedStatus() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);

        assertThat(applied).isFalse();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should reject a transition when the event is missing")
    void shouldRejectTransitionWhenEventMissing() {
        JdbcEventStore store = new JdbcEventStore(dataSource);

        boolean applied = store.transitionStatus(
                UUID.randomUUID(), Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);

        assertThat(applied).isFalse();
    }

    @Test
    @DisplayName("Should reject a transition when allowed sources are empty")
    void shouldRejectTransitionWithEmptyAllowedSources() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        boolean applied = store.transitionStatus(
                eventId, Set.of(), EventStatus.PUBLISHED, null);

        assertThat(applied).isFalse();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("Should increment retry count when transitioning to NEW")
    void shouldIncrementRetryCountWhenTransitioningToNew() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.FAILED, "error");

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.FAILED), EventStatus.NEW, null);

        assertThat(applied).isTrue();
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retryCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should not increment retry count for a manual retry transition to NEW")
    void shouldNotIncrementRetryCountForManualRetry() {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));
        store.updateStatus(eventId, EventStatus.FAILED, "error");
        store.markForRetry(eventId);

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.FAILED), EventStatus.NEW, null);

        assertThat(applied).isTrue();
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should apply exactly one of two concurrent transitions")
    void shouldApplyExactlyOneConcurrentTransition() throws Exception {
        JdbcEventStore store = new JdbcEventStore(dataSource);
        UUID eventId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(eventId, "test.T", null, "{}", null));

        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<Boolean> first = executor.submit(() -> {
                ready.countDown();
                start.await();
                return store.transitionStatus(
                        eventId, Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);
            });
            Future<Boolean> second = executor.submit(() -> {
                ready.countDown();
                start.await();
                return store.transitionStatus(
                        eventId, Set.of(EventStatus.NEW), EventStatus.FAILED, "concurrent");
            });

            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            long applied = (first.get(5, TimeUnit.SECONDS) ? 1 : 0)
                    + (second.get(5, TimeUnit.SECONDS) ? 1 : 0);
            assertThat(applied).isEqualTo(1);
            assertThat(store.findById(eventId).orElseThrow().status())
                    .isIn(EventStatus.PUBLISHED, EventStatus.FAILED);
        } finally {
            executor.shutdownNow();
        }
    }

    private boolean tableExists(String tableName) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            try (ResultSet rs = meta.getTables(null, null, tableName, null)) {
                if (rs.next()) return true;
            }
            try (ResultSet rs = meta.getTables(null, null, tableName.toUpperCase(), null)) {
                if (rs.next()) return true;
            }
            try (ResultSet rs = meta.getTables(null, null, tableName.toLowerCase(), null)) {
                return rs.next();
            }
        }
    }
}
