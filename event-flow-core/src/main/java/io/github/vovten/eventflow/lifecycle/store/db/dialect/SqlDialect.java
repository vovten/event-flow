package io.github.vovten.eventflow.lifecycle.store.db.dialect;

import io.github.vovten.eventflow.lifecycle.store.db.UuidType;

/**
 * SQL dialect for database-specific SQL syntax and type mappings.
 * <p>
 * Each implementation encapsulates the SQL fragments and type names
 * for a specific database family. Used by {@code JdbcEventStore}
 * and {@code SchemaInitializer} to generate dialect-appropriate SQL.
 * </p>
 * <p>
 * To add support for a new database, implement this interface and
 * add the mapping to {@link #forDialect(DatabaseDialect)}.
 * </p>
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public interface SqlDialect {

    /**
     * SQL clause for limiting the number of rows returned.
     * Appended after ORDER BY, includes the parameter placeholder {@code ?}.
     *
     * @return e.g. {@code "LIMIT ?"} or {@code "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY"}
     */
    String limitClause();

    /**
     * SQL data type for large text columns ({@code payload}, {@code error_details}).
     *
     * @return e.g. {@code "TEXT"}, {@code "CLOB"}, or {@code "NVARCHAR(MAX)"}
     */
    String textType();

    /**
     * SQL data type for timestamp columns ({@code created_at}, {@code updated_at}).
     *
     * @return e.g. {@code "TIMESTAMP"} or {@code "DATETIME2"}
     */
    String timestampType();

    /**
     * UUID column storage strategy for this database.
     * <p>
     * Override in dialect implementations that support native UUID columns.
     *
     * @return {@link UuidType#BINARY} by default
     */
    default UuidType uuidType() {
        return UuidType.BINARY;
    }

    /**
     * SQL column type used to store a UUID, derived from the storage strategy.
     * <p>
     * The default maps {@link UuidType#NATIVE} to {@code UUID} and
     * {@link UuidType#BINARY} to {@code BINARY(16)}. Dialects whose binary UUID
     * type differs (for example Oracle's {@code RAW(16)}) override this method
     * instead of relying on the default.
     *
     * @param uuidType the UUID storage strategy
     * @return the dialect-specific column type
     */
    default String uuidDdlType(UuidType uuidType) {
        return uuidType == UuidType.NATIVE ? "UUID" : "BINARY(16)";
    }

    /**
     * SQL type for short text columns such as {@code event_type} or {@code service}.
     * <p>
     * Defaults to {@code VARCHAR(n)}. SQL Server overrides it with
     * {@code NVARCHAR(n)} so non-ASCII values are stored correctly regardless of
     * the database default collation.
     *
     * @param length maximum length of the column
     * @return the dialect-specific column type
     */
    default String shortTextType(int length) {
        return "VARCHAR(" + length + ")";
    }

    /**
     * Whether the database supports {@code COMMENT ON TABLE/COLUMN} statements.
     * <p>
     * MySQL embeds comments in the DDL instead, so the auto-initializers skip
     * the standalone comment statements for it to avoid warning noise on startup.
     *
     * @return true when {@code COMMENT ON} is supported
     */
    default boolean supportsCommentOn() {
        return true;
    }

    /**
     * Whether the database treats a schema name as a catalog name.
     * <p>
     * In MySQL a database is exposed as a catalog, so a qualified table name
     * must be looked up through the catalog argument of
     * {@link java.sql.DatabaseMetaData#getTables(String, String, String, String[])}
     * instead of the schema-pattern argument. Other supported databases expose
     * the schema as a schema pattern.
     *
     * @return true when a schema name must be passed as a catalog
     * @since 1.4.0
     */
    default boolean supportsSchemaAsCatalog() {
        return false;
    }

    /**
     * Whether {@link java.sql.Statement#executeBatch()} returns reliable
     * per-statement update counts for this database.
     * <p>
     * PostgreSQL, H2 and SQL Server return the affected row count for every
     * statement. MySQL Connector/J with {@code rewriteBatchedStatements=true}
     * rewrites the batch into a single multi-row statement and reports an
     * aggregate result mapped to {@code 0} or {@link java.sql.Statement#SUCCESS_NO_INFO}
     * ({@code -2}); a positive per-item count can therefore not be trusted.
     * Lifecycle ack batching relies on {@code count > 0} meaning "applied", so
     * it must be disabled for such dialects.
     *
     * @return {@code true} when per-statement update counts are reliable
     * @since 2.0.0
     */
    default boolean batchUpdateCountsReliable() {
        return true;
    }

    /**
     * Whether the database supports {@code CREATE TABLE IF NOT EXISTS}.
     * <p>
     * Used by the auto-DDL initializers to make table creation idempotent and
     * safe under concurrent application startup.
     *
     * @return true when the syntax is supported
     */
    default boolean supportsIfNotExistsForTable() {
        return false;
    }

    /**
     * Whether the database supports {@code CREATE INDEX IF NOT EXISTS}.
     * <p>
     * Used by the auto-DDL initializers to make index creation idempotent and
     * safe under concurrent application startup.
     *
     * @return true when the syntax is supported
     */
    default boolean supportsIfNotExistsForIndex() {
        return false;
    }

    /**
     * Whether the database supports partial indexes
     * ({@code CREATE INDEX ... WHERE predicate}).
     * <p>
     * Partial indexes keep only the rows matching the predicate, which makes
     * them cheap to maintain and ideal for rare-flag lookups such as the
     * manual retry flag scan. Databases without partial indexes (H2, MySQL,
     * SQL Server, Oracle) fall back to a composite index on the same columns.
     * <p>
     * SQL Server filtered indexes are intentionally not used here: a filtered
     * index is not reliably selected for parameterized predicates, while the
     * bridge query binds {@code service} as a parameter.
     *
     * @return true when partial index DDL is supported
     */
    default boolean supportsPartialIndex() {
        return false;
    }

    /**
     * SQL literal for the given boolean value.
     * <p>
     * Databases without a native boolean type (Oracle before 23c, SQL Server)
     * use numeric literals {@code 1}/{@code 0} instead.
     *
     * @param value the boolean value
     * @return the dialect-specific literal, e.g. {@code "TRUE"} or {@code "1"}
     */
    default String booleanLiteral(boolean value) {
        return value ? "TRUE" : "FALSE";
    }

    /**
     * SQL predicate asserting that the given boolean column is true.
     * <p>
     * Databases without a native boolean type cannot use a bare column in a
     * condition (e.g. {@code CASE WHEN retry}); they compare it against a literal.
     *
     * @param column the boolean column name
     * @return the predicate, e.g. {@code "retry"} or {@code "retry = 1"}
     */
    default String booleanPredicate(String column) {
        return column;
    }

    /**
     * SQL data type for boolean columns (e.g. {@code retry}).
     *
     * @return e.g. {@code "BOOLEAN"}, {@code "BIT"}, or {@code "NUMBER(1)"}
     */
    default String booleanType() {
        return "BOOLEAN";
    }

    /**
     * INSERT statement template. The placeholder {@code %s} in table names
     * is already resolved by the caller.
     *
     * @return INSERT SQL with {@code ?} placeholders for all columns
     */
    String insertStatement();

    /**
     * INSERT statement template that ignores a conflicting primary key instead
     * of failing, or {@code null} when the dialect does not support it.
     * <p>
     * The statement must accept the same parameters as {@link #insertStatement()}
     * and return {@code 0} affected rows when a row with the same {@code event_id}
     * already exists, without aborting the surrounding transaction.
     * <p>
     * Only dialects with verified semantics override this method; callers must
     * treat {@code null} as "not supported" and fall back to a select-first insert.
     *
     * @return insert-or-ignore SQL with {@code ?} placeholders, or {@code null}
     * @since 2.0.0
     */
    default String insertOrIgnoreStatement() {
        return null;
    }

    /**
     * Whether {@link #insertOrIgnoreStatement()} is guaranteed to be accepted by
     * every deployment of this dialect, not only under a specific compatibility
     * mode.
     * <p>
     * The store verifies the statement against the real database and falls back
     * to select-first when it is rejected. This flag only selects the log level:
     * a rejection for a guaranteed dialect is an unexpected degradation and is
     * logged at {@code WARN}, while a mode-dependent dialect (for example H2,
     * which accepts {@code ON CONFLICT} only in PostgreSQL mode) falls back
     * quietly at {@code DEBUG}.
     *
     * @return {@code true} when the statement is expected to work everywhere
     * @since 2.0.0
     */
    default boolean insertOrIgnoreGuaranteed() {
        return false;
    }

    /**
     * SELECT by single status with updated_at cutoff.
     *
     * @return SELECT SQL with placeholders for status and cutoff timestamp
     */
    String selectByStatusStatement();

    /**
     * SELECT by ID.
     *
     * @return SELECT SQL with placeholder for event_id
     */
    String selectByIdStatement();

    /**
     * SELECT of event ids and their owning service for a set of ids.
     * <p>
     * Used by the ack write batcher to prefetch event existence and ownership
     * before a batched transition without loading the event payload.
     *
     * @param eventCount number of event ids in the IN clause
     * @return SELECT SQL with {@code eventCount} placeholders and one {@code %s}
     *         table placeholder
     * @since 2.0.0
     */
    default String selectServicesByIdsStatement(int eventCount) {
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < eventCount; i++) {
            if (i > 0) {
                placeholders.append(", ");
            }
            placeholders.append("?");
        }
        return "SELECT event_id, service FROM %s WHERE event_id IN (" + placeholders + ")";
    }

    /**
     * UPDATE status only (without retry increment).
     *
     * @return UPDATE SQL with placeholders for status, error_details, updated_at, event_id
     */
    default String updateStatusOnlyStatement() {
        return """
                UPDATE %s
                SET status = ?, error_details = ?, updated_at = ?, retry = %s
                WHERE event_id = ?
                """.formatted("%s", booleanLiteral(false));
    }

    /**
     * UPDATE status with retry count increment.
     *
     * @return UPDATE SQL with placeholders for status, error_details, updated_at, event_id
     */
    default String updateStatusWithRetryStatement() {
        return """
                UPDATE %s
                SET status = ?, error_details = ?, updated_at = ?,
                    retry_count = CASE WHEN %s THEN retry_count ELSE retry_count + 1 END
                WHERE event_id = ?
                """.formatted("%s", booleanPredicate("retry"));
    }

    /**
     * SELECT by multiple statuses with cutoff and limit.
     * The caller fills status placeholders before the cutoff and limit.
     * <p>
     * Results are ordered by {@code (updated_at, event_id)} ascending: the
     * {@code event_id} tie-break makes the order deterministic when timestamps
     * are equal and keeps the first page consistent with
     * {@link #selectByStatusesAfterCursorStatement(int)}, so keyset pagination
     * never skips or repeats events at page boundaries.
     *
     * @param statusCount number of status values for the IN clause
     * @return SELECT SQL with {@code ?} placeholders for statuses, cutoff, and limit
     */
    String selectByStatusesStatement(int statusCount);

    /**
     * SELECT by multiple statuses with cutoff, keyset cursor and limit.
     * The caller fills status placeholders, the cutoff, the cursor
     * ({@code updated_at}, then {@code event_id}) and the limit.
     * <p>
     * The result is ordered by {@code (updated_at, event_id)} ascending so a
     * caller can page strictly past {@code (afterUpdated, afterEventId)}. The
     * cursor comparison uses the database-native ordering of {@code event_id}
     * (native UUID, {@code BINARY(16)} or {@code RAW(16)} depending on the
     * dialect), which is consistent with the {@code ORDER BY} of the same
     * statement.
     *
     * @param statusCount number of status values for the IN clause
     * @return SELECT SQL with {@code ?} placeholders for statuses, cutoff,
     *         cursor and limit
     * @since 2.0.0
     */
    default String selectByStatusesAfterCursorStatement(int statusCount) {
        String placeholders = statusCount <= 0 ? "" : "?" + ", ?".repeat(statusCount - 1);
        return "SELECT event_id, event_type, service, payload, channels, process_id,"
                + " status, retry_count, retry, created_at, updated_at, error_details"
                + " FROM %s"
                + " WHERE status IN (" + placeholders + ") AND updated_at < ?"
                + " AND (updated_at > ? OR (updated_at = ? AND event_id > ?))"
                + " ORDER BY updated_at ASC, event_id ASC"
                + " " + limitClause();
    }

    /**
     * SELECT by multiple statuses with a mandatory service filter, cutoff, and
     * limit. The service filter is applied before the limit so events from
     * other services cannot consume the batch.
     * <p>
     * The caller fills status placeholders, then cutoff, service, and limit.
     *
     * @param statusCount number of status values for the IN clause
     * @return SELECT SQL with placeholders for statuses, cutoff, service, and limit
     * @since 1.4.0
     */
    default String selectByStatusesAndServiceStatement(int statusCount) {
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < statusCount; i++) {
            if (i > 0) {
                placeholders.append(", ");
            }
            placeholders.append("?");
        }
        String template = """
                SELECT event_id, event_type, service, payload, channels, process_id,
                       status, retry_count, retry, created_at, updated_at, error_details
                FROM %%s
                WHERE status IN (%s) AND updated_at < ?
                  AND service = ?
                ORDER BY updated_at ASC
                %s
                """;
        return String.format(template, placeholders, limitClause());
    }

    /**
     * SELECT for events eligible for retry belonging to a specific service:
     * matching any of the given statuses with an updated-at cutoff, <b>or</b>
     * having the manual retry flag set ({@code retry = TRUE}) regardless of age,
     * with a service filter and a limit.
     * <p>
     * Manually flagged events bypass the updated-at cutoff so that a manual
     * retry takes effect on the next scheduler cycle instead of waiting for
     * the backoff interval.
     * <p>
     * The service filter is mandatory: when the event store is shared between
     * multiple services, each scheduler must only re-publish events it
     * originally published itself. Retrying events from all services is not
     * supported.
     * <p>
     * The caller can distinguish retry-flagged events by checking
     * {@code retry} — those bypass maxRetries/backoff checks.
     *
     * @param statusCount number of status values for the IN clause
     * @return SELECT SQL with placeholders for statuses, cutoff, service, and limit
     */
    default String selectRetryableEventsStatement(int statusCount) {
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < statusCount; i++) {
            if (i > 0) placeholders.append(", ");
            placeholders.append("?");
        }
        String template = """
                SELECT event_id, event_type, service, payload, channels, process_id,
                       status, retry_count, retry, created_at, updated_at, error_details
                FROM %%s
                WHERE ((status IN (%s) AND updated_at < ?) OR retry = %s)
                  AND service = ?
                ORDER BY updated_at ASC
                %s
                """;
        return String.format(template, placeholders, booleanLiteral(true), limitClause());
    }

    /**
     * SELECT for events whose legacy manual retry flag is set, filtered by
     * service and limited to a batch.
     * <p>
     * The flag bypasses the updated-at cutoff so a manual retry takes effect
     * on the next bridge cycle. The service filter is mandatory.
     *
     * @return SELECT SQL with placeholders for service and limit
     * @since 1.4.0
     */
    default String selectManualRetryFlaggedStatement() {
        String template = """
                SELECT event_id, event_type, service, payload, channels, process_id,
                       status, retry_count, retry, created_at, updated_at, error_details
                FROM %%s
                WHERE retry = %s AND service = ?
                ORDER BY updated_at ASC
                %s
                """;
        return String.format(template, booleanLiteral(true), limitClause());
    }

    /**
     * UPDATE that creates or revives a durable retry row for a manual retry.
     * <p>
     * The row is reset to {@code PENDING} with {@code attempt = 1} and a fresh
     * {@code next_attempt_at}. An {@code IN_PROGRESS} row is never touched: the
     * guard avoids a double processing with a scheduler that already claimed it.
     * A missing row is inserted by the caller.
     *
     * @return UPDATE SQL with placeholders for service, reason, next attempt,
     *         now, event id, and kind
     * @since 1.4.0
     */
    default String reviveManualRetryStatement() {
        return """
                UPDATE %s
                SET service = ?, state = 'PENDING', attempt = 1, reason = ?, next_attempt_at = ?,
                    last_error_type = NULL, last_error = NULL,
                    claimed_by = NULL, claimed_until = NULL, updated_at = ?
                WHERE event_id = ? AND retry_kind = ? AND state <> 'IN_PROGRESS'
                """;
    }

    /**
     * UPDATE to mark an event for manual retry.
     * <p>
     * Sets {@code retry = TRUE}, clears error details, and updates the timestamp.
     * Does NOT change the event status or retry count — the existing status
     * is preserved. The retry scheduler picks up the event by the {@code retry}
     * flag regardless of its current status.
     *
     * @return UPDATE SQL with placeholders for updated_at and event_id
     */
    default String markForRetryStatement() {
        return """
                UPDATE %s
                SET retry = %s, error_details = NULL, updated_at = ?
                WHERE event_id = ?
                """.formatted("%s", booleanLiteral(true));
    }

    /**
     * DELETE by multiple statuses with cutoff and limit.
     * Uses subquery to select rows before deleting.
     *
     * @param statusCount number of status values for the IN clause
     * @return DELETE SQL with {@code ?} placeholders for statuses, cutoff, and limit
     */
    String deleteByStatusesStatement(int statusCount);

    /**
     * INSERT statement for a durable retry row.
     *
     * @return INSERT SQL with {@code ?} placeholders and one {@code %s} table placeholder
     */
    default String insertRetryStatement() {
        return """
                INSERT INTO %s (
                    event_id, service, retry_kind, attempt, state, reason, next_attempt_at,
                    last_error_type, last_error, policy_name, claimed_by, claimed_until,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
    }

    /**
     * UPDATE statement for an existing durable retry row.
     *
     * @return UPDATE SQL with {@code ?} placeholders and one {@code %s} table placeholder
     */
    default String updateRetryStatement() {
        return """
                UPDATE %s
                SET service = ?, attempt = ?, state = ?, reason = ?, next_attempt_at = ?,
                    last_error_type = ?, last_error = ?, policy_name = ?,
                    claimed_by = ?, claimed_until = ?, updated_at = ?
                WHERE event_id = ? AND retry_kind = ?
                """;
    }

    /**
     * SELECT statement for due retry rows.
     *
     * @return SELECT SQL with placeholders for kind, service, now, now, and limit
     */
    default String selectDueRetriesStatement() {
        String template = """
                SELECT event_id, service, retry_kind, attempt, state, reason, next_attempt_at,
                       last_error_type, last_error, policy_name, claimed_by, claimed_until,
                       created_at, updated_at
                FROM %%s
                WHERE retry_kind = ? AND service = ?
                  AND ((state = 'PENDING' AND next_attempt_at <= ?)
                       OR (state = 'IN_PROGRESS' AND claimed_until <= ?))
                ORDER BY next_attempt_at ASC
                %s
                """;
        return String.format(template, limitClause());
    }

    /**
     * Optimistic claim statement for a due retry row.
     *
     * @return UPDATE SQL with placeholders for owner, lease, now, event id, kind, now, now
     */
    default String claimRetryStatement() {
        return """
                UPDATE %s
                SET state = 'IN_PROGRESS', claimed_by = ?, claimed_until = ?, updated_at = ?
                WHERE event_id = ? AND retry_kind = ?
                  AND ((state = 'PENDING' AND next_attempt_at <= ?)
                       OR (state = 'IN_PROGRESS' AND claimed_until <= ?))
                """;
    }

    /**
     * Optimistic claim statement that advances a due retry row to the next attempt.
     * <p>
     * The {@code attempt = ?} guard makes the claim a compare-and-set: a row
     * completed by a concurrent ack or already advanced by another instance is
     * not claimed and is never re-inserted.
     *
     * @return UPDATE SQL with placeholders for next attempt, owner, lease, now,
     *         event id, kind, expected attempt, now, and now
     */
    default String claimNextAttemptRetryStatement() {
        return """
                UPDATE %s
                SET state = 'IN_PROGRESS', attempt = ?, claimed_by = ?, claimed_until = ?,
                    updated_at = ?
                WHERE event_id = ? AND retry_kind = ?
                  AND attempt = ?
                  AND ((state = 'PENDING' AND next_attempt_at <= ?)
                       OR (state = 'IN_PROGRESS' AND claimed_until <= ?))
                """;
    }

    /**
     * UPDATE statement rescheduling a retry row.
     *
     * @return UPDATE SQL with placeholders for attempt, next attempt, errors, now, event id, kind
     */
    default String rescheduleRetryStatement() {
        return """
                UPDATE %s
                SET state = 'PENDING', attempt = ?, next_attempt_at = ?,
                    last_error_type = ?, last_error = ?,
                    claimed_by = NULL, claimed_until = NULL, updated_at = ?
                WHERE event_id = ? AND retry_kind = ?
                """;
    }

    /**
     * UPDATE-only reschedule statement that never inserts a missing row.
     * <p>
     * Terminal {@code DEAD} rows are left untouched, so a late scheduler cycle
     * cannot revive a completed retry.
     *
     * @return UPDATE SQL with placeholders for service, attempt, reason,
     *         next attempt, errors, policy name, now, event id, and kind
     */
    default String tryRescheduleRetryStatement() {
        return """
                UPDATE %s
                SET service = ?, state = 'PENDING', attempt = ?, reason = ?, next_attempt_at = ?,
                    last_error_type = ?, last_error = ?, policy_name = ?,
                    claimed_by = NULL, claimed_until = NULL, updated_at = ?
                WHERE event_id = ? AND retry_kind = ?
                  AND state IN ('PENDING', 'IN_PROGRESS')
                """;
    }

    /**
     * DELETE statement completing a retry row.
     *
     * @return DELETE SQL with placeholders for event id and kind
     */
    default String completeRetryStatement() {
        return "DELETE FROM %s WHERE event_id = ? AND retry_kind = ?";
    }

    /**
     * UPDATE statement marking a retry row as dead.
     *
     * @return UPDATE SQL with placeholders for reason, errors, now, event id, kind
     */
    default String deadRetryStatement() {
        return """
                UPDATE %s
                SET state = 'DEAD', reason = ?, last_error_type = ?, last_error = ?,
                    claimed_by = NULL, claimed_until = NULL, updated_at = ?
                WHERE event_id = ? AND retry_kind = ?
                """;
    }

    /**
     * SELECT statement for a retry row by event id and kind.
     *
     * @return SELECT SQL with placeholders for event id and kind
     */
    default String selectRetryByIdStatement() {
        return """
                SELECT event_id, service, retry_kind, attempt, state, reason, next_attempt_at,
                       last_error_type, last_error, policy_name, claimed_by, claimed_until,
                       created_at, updated_at
                FROM %s
                WHERE event_id = ? AND retry_kind = ?
                """;
    }

    /**
     * SELECT of retry row attempts for a set of event ids and one retry kind.
     * <p>
     * Used by the ack write batcher to filter stale acknowledgments before a
     * batched transition, and to detect an existing processing watchdog row.
     *
     * @param eventCount number of event ids in the IN clause
     * @return SELECT SQL with placeholders for kind and {@code eventCount} event ids
     * @since 2.0.0
     */
    default String selectRetryAttemptsStatement(int eventCount) {
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < eventCount; i++) {
            if (i > 0) {
                placeholders.append(", ");
            }
            placeholders.append("?");
        }
        return "SELECT event_id, attempt FROM %s WHERE retry_kind = ? AND event_id IN ("
                + placeholders + ")";
    }

    /**
     * DELETE statement for retry rows by event ids.
     *
     * @param eventCount number of event ids in the IN clause
     * @return DELETE SQL with {@code eventCount} placeholders and one {@code %s} table placeholder
     */
    default String deleteRetriesByEventIdsStatement(int eventCount) {
        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < eventCount; i++) {
            if (i > 0) {
                placeholders.append(", ");
            }
            placeholders.append("?");
        }
        return "DELETE FROM %s WHERE event_id IN (" + placeholders + ")";
    }

    /**
     * Returns the {@link SqlDialect} implementation for the given {@link DatabaseDialect}.
     *
     * @param dialect the database dialect enum value
     * @return the corresponding SqlDialect implementation
     */
    static SqlDialect forDialect(DatabaseDialect dialect) {
        return switch (dialect) {
            case POSTGRESQL -> PostgresqlDialect.INSTANCE;
            case H2 -> H2Dialect.INSTANCE;
            case MYSQL -> MySqlDialect.INSTANCE;
            case ORACLE -> OracleDialect.INSTANCE;
            case SQLSERVER -> SqlServerDialect.INSTANCE;
        };
    }
}
