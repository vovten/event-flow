package io.github.vovten.eventflow.lifecycle.store.db.dialect;

import io.github.vovten.eventflow.lifecycle.store.db.UuidType;

/**
 * {@link SqlDialect} for PostgreSQL (and compatible databases such as CockroachDB, YugabyteDB).
 * <p>
 * Uses {@code LIMIT ?} for row limiting, standard {@code TEXT} and {@code TIMESTAMP} types,
 * and single-level subquery for DELETE.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
final class PostgresqlDialect implements SqlDialect {

    static final SqlDialect INSTANCE = new PostgresqlDialect();

    protected PostgresqlDialect() {
    }

    @Override
    public String limitClause() {
        return "LIMIT ?";
    }

    @Override
    public String textType() {
        return "TEXT";
    }

    @Override
    public String timestampType() {
        return "TIMESTAMP";
    }

    @Override
    public UuidType uuidType() {
        return UuidType.NATIVE;
    }

    @Override
    public boolean supportsIfNotExistsForTable() {
        return true;
    }

    @Override
    public boolean supportsIfNotExistsForIndex() {
        return true;
    }

    @Override
    public boolean supportsPartialIndex() {
        return true;
    }

    @Override
    public String insertStatement() {
        return """
                INSERT INTO %s (event_id, event_type, service, payload, channels, process_id,
                                status, retry_count, retry, created_at, updated_at, error_details)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
    }

    /**
     * Uses an explicit conflict target so a conflict on any future unique index
     * other than the {@code event_id} primary key is not silently swallowed as a
     * duplicate event.
     */
    @Override
    public String insertOrIgnoreStatement() {
        return """
                INSERT INTO %s (event_id, event_type, service, payload, channels, process_id,
                                status, retry_count, retry, created_at, updated_at, error_details)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """;
    }

    @Override
    public boolean insertOrIgnoreGuaranteed() {
        return true;
    }

    @Override
    public String selectByStatusStatement() {
        return """
                SELECT event_id, event_type, service, payload, channels, process_id,
                       status, retry_count, retry, created_at, updated_at, error_details
                FROM %s
                WHERE status = ? AND updated_at < ?
                ORDER BY updated_at ASC
                """;
    }

    @Override
    public String selectByIdStatement() {
        return """
                SELECT event_id, event_type, service, payload, channels, process_id,
                       status, retry_count, retry, created_at, updated_at, error_details
                FROM %s
                WHERE event_id = ?
                """;
    }

    @Override
    public String selectByStatusesStatement(int statusCount) {
        String placeholders = placeholders(statusCount);
        return "SELECT event_id, event_type, service, payload, channels, process_id,"
                + " status, retry_count, retry, created_at, updated_at, error_details"
                + " FROM %s"
                + " WHERE status IN (" + placeholders + ") AND updated_at < ?"
                + " ORDER BY updated_at ASC, event_id ASC"
                + " " + limitClause();
    }

    @Override
    public String deleteByStatusesStatement(int statusCount) {
        String placeholders = placeholders(statusCount);
        return "DELETE FROM %s"
                + " WHERE event_id IN ("
                + " SELECT event_id FROM %s"
                + " WHERE status IN (" + placeholders + ") AND updated_at < ?"
                + " ORDER BY updated_at ASC"
                + " " + limitClause()
                + ")";
    }

    private String placeholders(int count) {
        if (count <= 0) {
            return "";
        }
        return "?" + ", ?".repeat(count - 1);
    }
}
