package io.github.vovten.eventflow.lifecycle.retry.store.jdbc;

import io.github.vovten.eventflow.lifecycle.store.db.UuidType;
import io.github.vovten.eventflow.lifecycle.store.db.StoredEventMapper;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryKey;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.DatabaseDialect;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.SqlDialect;
import io.github.vovten.eventflow.retry.RetryKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JDBC implementation of {@link EventRetryStore}.
 * <p>
 * The table name defaults to {@value #DEFAULT_TABLE_NAME}. Schema initialization
 * follows the same conventions as {@link JdbcEventStore}.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class JdbcEventRetryStore implements EventRetryStore {

    private static final Logger log = LoggerFactory.getLogger(JdbcEventRetryStore.class);

    /**
     * Default retry table name.
     */
    public static final String DEFAULT_TABLE_NAME = "event_retry";

    private final DataSource dataSource;
    private final String tableName;
    private final RetryTaskMapper mapper;
    private final String insertSql;
    private final String updateSql;
    private final String reviveManualRetrySql;
    private final String selectDueSql;
    private final String claimSql;
    private final String claimNextAttemptSql;
    private final String renewClaimSql;
    private final String rescheduleSql;
    private final String tryRescheduleSql;
    private final String completeSql;
    private final String deadSql;
    private final String selectByIdSql;
    private final SqlDialect sqlDialect;
    private final Map<Integer, String> deleteByEventIdsCache = new ConcurrentHashMap<>();
    private final Map<Integer, String> selectRetryAttemptsCache = new ConcurrentHashMap<>();

    /**
     * Creates a store with the default table name and automatic schema initialization.
     *
     * @param dataSource the JDBC DataSource
     */
    public JdbcEventRetryStore(DataSource dataSource) {
        this(dataSource, DEFAULT_TABLE_NAME, true);
    }

    /**
     * Creates a store with a custom table name and automatic schema initialization.
     *
     * @param dataSource the JDBC DataSource
     * @param tableName  the retry table name
     */
    public JdbcEventRetryStore(DataSource dataSource, String tableName) {
        this(dataSource, tableName, true);
    }

    /**
     * Creates a store with full control over table name and schema initialization.
     *
     * @param dataSource     the JDBC DataSource
     * @param tableName      the retry table name
     * @param autoInitSchema whether to create the schema automatically
     */
    public JdbcEventRetryStore(DataSource dataSource, String tableName, boolean autoInitSchema) {
        this(dataSource, tableName, detectDialect(dataSource), autoInitSchema);
    }

    /**
     * Creates a store with explicit dialect and schema initialization.
     *
     * @param dataSource     the JDBC DataSource
     * @param tableName      the retry table name
     * @param dialect        the database dialect
     * @param autoInitSchema whether to create the schema automatically
     */
    public JdbcEventRetryStore(DataSource dataSource, String tableName,
                               DatabaseDialect dialect, boolean autoInitSchema) {
        this(dataSource, tableName, SqlDialect.forDialect(dialect),
                SqlDialect.forDialect(dialect).uuidType(), autoInitSchema);
    }

    /**
     * Creates a store with explicit SQL dialect and UUID type.
     *
     * @param dataSource     the JDBC DataSource
     * @param tableName      the retry table name
     * @param sqlDialect     the SQL dialect
     * @param uuidType       the UUID storage strategy
     * @param autoInitSchema whether to create the schema automatically
     */
    public JdbcEventRetryStore(DataSource dataSource, String tableName,
                               SqlDialect sqlDialect, UuidType uuidType, boolean autoInitSchema) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.tableName = Objects.requireNonNull(tableName, "tableName must not be null");
        this.sqlDialect = Objects.requireNonNull(sqlDialect, "sqlDialect must not be null");
        this.mapper = new RetryTaskMapper(Objects.requireNonNull(uuidType, "uuidType must not be null"));
        this.insertSql = sqlDialect.insertRetryStatement().formatted(tableName);
        this.updateSql = sqlDialect.updateRetryStatement().formatted(tableName);
        this.reviveManualRetrySql = sqlDialect.reviveManualRetryStatement().formatted(tableName);
        this.selectDueSql = sqlDialect.selectDueRetriesStatement().formatted(tableName);
        this.claimSql = sqlDialect.claimRetryStatement().formatted(tableName);
        this.claimNextAttemptSql = sqlDialect.claimNextAttemptRetryStatement().formatted(tableName);
        this.renewClaimSql = "UPDATE " + tableName
                + " SET claimed_by = ?, claimed_until = ?, updated_at = ?"
                + " WHERE event_id = ? AND retry_kind = ? AND state = ?"
                + " AND attempt = ? AND claimed_by = ?";
        this.rescheduleSql = sqlDialect.rescheduleRetryStatement().formatted(tableName);
        this.tryRescheduleSql = sqlDialect.tryRescheduleRetryStatement().formatted(tableName);
        this.completeSql = sqlDialect.completeRetryStatement().formatted(tableName);
        this.deadSql = sqlDialect.deadRetryStatement().formatted(tableName);
        this.selectByIdSql = sqlDialect.selectRetryByIdStatement().formatted(tableName);
        RetrySchemaInitializer initializer =
                new RetrySchemaInitializer(dataSource, tableName, sqlDialect, uuidType);
        if (autoInitSchema) {
            initializer.ensureSchema();
        } else {
            initializer.verifyTableExists();
        }
    }

    private static DatabaseDialect detectDialect(DataSource dataSource) {
        try (Connection conn = dataSource.getConnection()) {
            return DatabaseDialect.detect(conn);
        } catch (SQLException e) {
            throw new IllegalStateException(
                    "Failed to detect database dialect from the DataSource", e);
        }
    }

    @Override
    public void schedule(RetryTask task) {
        Objects.requireNonNull(task, "task must not be null");
        try (Connection conn = dataSource.getConnection()) {
            schedule(conn, task);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to schedule retry for event: " + task.eventId(), e);
        }
    }

    /**
     * Inserts or replaces a retry row using an existing connection.
     *
     * @param conn existing connection
     * @param task retry task
     * @throws SQLException on JDBC error
     */
    public void schedule(Connection conn, RetryTask task) throws SQLException {
        int updated;
        try (PreparedStatement ps = conn.prepareStatement(updateSql)) {
            mapper.setUpdateParameters(ps, task);
            updated = ps.executeUpdate();
        }
        if (updated == 0) {
            try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
                mapper.setInsertParameters(ps, task);
                ps.executeUpdate();
            }
        }
    }

    @Override
    public boolean ensureManualRetry(UUID eventId, String service, RetryKind retryKind,
                                     Instant nextAttemptAt) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(service, "service must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null");
        try (Connection conn = dataSource.getConnection()) {
            return ensureManualRetry(conn, eventId, service, retryKind, nextAttemptAt);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to ensure manual retry for event: " + eventId, e);
        }
    }

    /**
     * Creates or revives a manual retry row using an existing transaction connection.
     * <p>
     * The conditional update never touches an {@code IN_PROGRESS} row. When the
     * row already exists, no insert is attempted: on PostgreSQL a duplicate-key
     * error would abort the whole transaction and roll back the event transition.
     * When the row is absent, the insert races safely with a concurrent insert:
     * a duplicate-key failure means the other instance already created it.
     *
     * @param conn          existing connection
     * @param eventId       event identifier
     * @param service       owning service
     * @param retryKind     delivery or processing
     * @param nextAttemptAt earliest eligible time
     * @return {@code true} if a row was created or revived
     * @throws SQLException on JDBC error
     */
    public boolean ensureManualRetry(Connection conn, UUID eventId, String service, RetryKind retryKind,
                              Instant nextAttemptAt) throws SQLException {
        if (find(conn, eventId, retryKind).isPresent()) {
            return revive(conn, eventId, service, retryKind, nextAttemptAt);
        }
        RetryTask task = RetryTask.pending(eventId, service, retryKind, 1,
                RetryReason.HANDLER_FAILED, nextAttemptAt, null);
        try (PreparedStatement ps = conn.prepareStatement(insertSql)) {
            mapper.setInsertParameters(ps, task);
            ps.executeUpdate();
            return true;
        } catch (SQLException e) {
            if (StoredEventMapper.isDuplicateKey(e)) {
                return false;
            }
            throw e;
        }
    }

    private boolean revive(Connection conn, UUID eventId, String service, RetryKind retryKind,
                           Instant nextAttemptAt) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(reviveManualRetrySql)) {
            ps.setString(1, service);
            ps.setString(2, RetryReason.HANDLER_FAILED.name());
            mapper.setTimestamp(ps, 3, nextAttemptAt);
            mapper.setTimestamp(ps, 4, Instant.now());
            mapper.setUuid(ps, 5, eventId);
            ps.setString(6, retryKind.name());
            return ps.executeUpdate() > 0;
        }
    }

    @Override
    public List<RetryTask> findDue(RetryKind retryKind, String service, Instant now, int batchSize) {
        if (batchSize <= 0) {
            return List.of();
        }
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(selectDueSql)) {
            ps.setString(1, retryKind.name());
            ps.setString(2, service);
            mapper.setTimestamp(ps, 3, now);
            mapper.setTimestamp(ps, 4, now);
            ps.setInt(5, batchSize);
            return mapList(ps);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to find due retries for service: " + service, e);
        }
    }

    @Override
    public boolean claim(UUID eventId, RetryKind retryKind, String owner, Instant claimedUntil) {
        Instant now = Instant.now();
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(claimSql)) {
            ps.setString(1, owner);
            mapper.setTimestamp(ps, 2, claimedUntil);
            mapper.setTimestamp(ps, 3, now);
            mapper.setUuid(ps, 4, eventId);
            ps.setString(5, retryKind.name());
            mapper.setTimestamp(ps, 6, now);
            mapper.setTimestamp(ps, 7, now);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to claim retry for event: " + eventId, e);
        }
    }

    @Override
    public boolean claimNextAttempt(UUID eventId, RetryKind retryKind, int expectedAttempt,
                                    int nextAttempt, String owner, Instant now,
                                    Instant claimedUntil) {
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(claimNextAttemptSql)) {
            ps.setInt(1, nextAttempt);
            ps.setString(2, owner);
            mapper.setTimestamp(ps, 3, claimedUntil);
            mapper.setTimestamp(ps, 4, now);
            mapper.setUuid(ps, 5, eventId);
            ps.setString(6, retryKind.name());
            ps.setInt(7, expectedAttempt);
            mapper.setTimestamp(ps, 8, now);
            mapper.setTimestamp(ps, 9, now);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to claim next retry attempt for event: " + eventId, e);
        }
    }

    @Override
    public boolean renewClaim(UUID eventId, RetryKind retryKind, String owner, int attempt,
                              Instant claimedUntil) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(owner, "owner must not be null");
        Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(renewClaimSql)) {
            ps.setString(1, owner);
            mapper.setTimestamp(ps, 2, claimedUntil);
            mapper.setTimestamp(ps, 3, Instant.now());
            mapper.setUuid(ps, 4, eventId);
            ps.setString(5, retryKind.name());
            ps.setString(6, RetryState.IN_PROGRESS.name());
            ps.setInt(7, attempt);
            ps.setString(8, owner);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to renew retry claim for event: " + eventId, e);
        }
    }

    @Override
    public void reschedule(UUID eventId, RetryKind retryKind, int attempt, Instant nextAttemptAt,
                           String errorType, String error) {
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(rescheduleSql)) {
            ps.setInt(1, attempt);
            mapper.setTimestamp(ps, 2, nextAttemptAt);
            mapper.setOptionalString(ps, 3, errorType);
            mapper.setOptionalString(ps, 4, error);
            mapper.setTimestamp(ps, 5, Instant.now());
            mapper.setUuid(ps, 6, eventId);
            ps.setString(7, retryKind.name());
            if (ps.executeUpdate() == 0) {
                throw new NoSuchElementException("Retry task not found: " + eventId + "/" + retryKind);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to reschedule retry for event: " + eventId, e);
        }
    }

    @Override
    public boolean tryReschedule(RetryTask task) {
        Objects.requireNonNull(task, "task must not be null");
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(tryRescheduleSql)) {
            ps.setString(1, task.service());
            ps.setInt(2, task.attempt());
            ps.setString(3, task.reason().name());
            mapper.setTimestamp(ps, 4, task.nextAttemptAt());
            mapper.setOptionalString(ps, 5, task.lastErrorType());
            mapper.setOptionalString(ps, 6, task.lastError());
            mapper.setOptionalString(ps, 7, task.policyName());
            mapper.setTimestamp(ps, 8, task.updatedAt());
            mapper.setUuid(ps, 9, task.eventId());
            ps.setString(10, task.retryKind().name());
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            throw new RuntimeException("Failed to reschedule retry for event: " + task.eventId(), e);
        }
    }

    @Override
    public void complete(UUID eventId, RetryKind retryKind) {
        try (Connection conn = dataSource.getConnection()) {
            complete(conn, eventId, retryKind);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to complete retry for event: " + eventId, e);
        }
    }

    /**
     * Deletes a retry row using an existing connection.
     *
     * @param conn      existing connection
     * @param eventId   event identifier
     * @param retryKind retry domain
     * @throws SQLException on JDBC error
     */
    public void complete(Connection conn, UUID eventId, RetryKind retryKind) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(completeSql)) {
            mapper.setUuid(ps, 1, eventId);
            ps.setString(2, retryKind.name());
            ps.executeUpdate();
        }
    }

    /**
     * Deletes multiple retry rows in one JDBC batch using an existing
     * transaction connection.
     * <p>
     * Used by the ack write batcher. The returned array preserves the input
     * order; a value of {@code 0} means the row did not exist.
     *
     * @param conn existing transaction connection
     * @param keys retry rows to delete
     * @return per-key update counts in input order
     * @throws SQLException on JDBC error
     * @since 2.0.0
     */
    public int[] completeBatch(Connection conn, List<RetryKey> keys) throws SQLException {
        int[] counts = new int[keys.size()];
        if (keys.isEmpty()) {
            return counts;
        }
        try (PreparedStatement ps = conn.prepareStatement(completeSql)) {
            for (RetryKey key : keys) {
                mapper.setUuid(ps, 1, key.eventId());
                ps.setString(2, key.retryKind().name());
                ps.addBatch();
            }
            int[] batchCounts = ps.executeBatch();
            for (int i = 0; i < batchCounts.length && i < counts.length; i++) {
                counts[i] = batchCounts[i];
            }
        }
        return counts;
    }

    /**
     * Returns the current attempt of retry rows for the given event ids and kind.
     * <p>
     * Used by the ack write batcher to filter stale acknowledgments before a
     * batched transition, and to detect an existing processing watchdog row.
     *
     * @param conn      existing transaction connection
     * @param eventIds  candidate event identifiers
     * @param retryKind retry domain
     * @return event ids mapped to their current attempt; missing rows are absent
     * @throws SQLException on JDBC error
     * @since 2.0.0
     */
    public Map<UUID, Integer> findAttempts(Connection conn, Collection<UUID> eventIds,
                                           RetryKind retryKind) throws SQLException {
        if (eventIds == null || eventIds.isEmpty()) {
            return Map.of();
        }
        List<UUID> ids = List.copyOf(eventIds);
        String sql = selectRetryAttemptsCache.computeIfAbsent(ids.size(),
                count -> sqlDialect.selectRetryAttemptsStatement(count).formatted(tableName));
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, retryKind.name());
            int index = 2;
            for (UUID eventId : ids) {
                mapper.setUuid(ps, index++, eventId);
            }
            Map<UUID, Integer> attempts = new HashMap<>();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    attempts.put(mapper.getUuid(rs, "event_id"), rs.getInt("attempt"));
                }
            }
            return attempts;
        }
    }

    @Override
    public void dead(UUID eventId, RetryKind retryKind, RetryReason reason, String errorType, String error) {
        try (Connection conn = dataSource.getConnection()) {
            dead(conn, eventId, retryKind, reason, errorType, error);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to dead-letter retry for event: " + eventId, e);
        }
    }

    /**
     * Marks a retry row as dead using an existing connection.
     *
     * @param conn      existing connection
     * @param eventId   event identifier
     * @param retryKind retry domain
     * @param reason    terminal reason
     * @param errorType error class name, may be null
     * @param error     error message, may be null
     * @throws SQLException          on JDBC error
     * @throws NoSuchElementException if the retry row does not exist
     */
    public void dead(Connection conn, UUID eventId, RetryKind retryKind, RetryReason reason,
              String errorType, String error) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(deadSql)) {
            ps.setString(1, reason.name());
            mapper.setOptionalString(ps, 2, errorType);
            mapper.setOptionalString(ps, 3, error);
            mapper.setTimestamp(ps, 4, Instant.now());
            mapper.setUuid(ps, 5, eventId);
            ps.setString(6, retryKind.name());
            if (ps.executeUpdate() == 0) {
                throw new NoSuchElementException("Retry task not found: " + eventId + "/" + retryKind);
            }
        }
    }

    @Override
    public Optional<RetryTask> find(UUID eventId, RetryKind retryKind) {
        try (Connection conn = dataSource.getConnection()) {
            return find(conn, eventId, retryKind);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to find retry for event: " + eventId, e);
        }
    }

    /**
     * Finds a retry row using an existing connection.
     *
     * @param conn      existing connection
     * @param eventId   event identifier
     * @param retryKind retry domain
     * @return the row, or empty when absent
     * @throws SQLException on JDBC error
     */
    public Optional<RetryTask> find(Connection conn, UUID eventId, RetryKind retryKind) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(selectByIdSql)) {
            mapper.setUuid(ps, 1, eventId);
            ps.setString(2, retryKind.name());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapper.mapRow(rs)) : Optional.empty();
            }
        }
    }

    @Override
    public int deleteByEventIds(Collection<UUID> eventIds) {
        if (eventIds == null || eventIds.isEmpty()) {
            return 0;
        }
        List<UUID> ids = List.copyOf(eventIds);
        String sql = deleteByEventIdsCache.computeIfAbsent(
                ids.size(), count -> sqlDialect.deleteRetriesByEventIdsStatement(count).formatted(tableName));
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            int index = 1;
            for (UUID eventId : ids) {
                mapper.setUuid(ps, index++, eventId);
            }
            return ps.executeUpdate();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to delete retries by event ids", e);
        }
    }

    private List<RetryTask> mapList(PreparedStatement ps) throws SQLException {
        List<RetryTask> result = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                result.add(mapper.mapRow(rs));
            }
        }
        return result;
    }
}
