package io.github.vovten.eventflow.lifecycle.store.db.dialect;

import io.github.vovten.eventflow.lifecycle.store.db.UuidType;

/**
 * {@link SqlDialect} for H2 in-memory database (used for testing).
 * <p>
 * SQL syntax is identical to {@link PostgresqlDialect}:
 * uses {@code LIMIT ?}, standard {@code TEXT} and {@code TIMESTAMP} types,
 * and single-level subquery for DELETE.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
final class H2Dialect implements SqlDialect {

    static final SqlDialect INSTANCE = new H2Dialect();

    protected H2Dialect() {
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
    public String insertStatement() {
        return """
                INSERT INTO %s (event_id, event_type, service, payload, channels, process_id,
                                status, retry_count, retry, created_at, updated_at, error_details)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
    }

    /**
     * H2 accepts {@code ON CONFLICT} only in PostgreSQL compatibility mode
     * ({@code MODE=PostgreSQL}); the statement is verified at store construction
     * so the default mode falls back to select-first safely.
     * <p>
     * Unlike PostgreSQL, H2 rejects an explicit conflict target
     * ({@code ON CONFLICT (event_id)}), so the un-targeted form is used here.
     * The event store schema has only the {@code event_id} primary key, which
     * makes the two forms equivalent.
     */
    @Override
    public String insertOrIgnoreStatement() {
        return """
                INSERT INTO %s (event_id, event_type, service, payload, channels, process_id,
                                status, retry_count, retry, created_at, updated_at, error_details)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT DO NOTHING
                """;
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
