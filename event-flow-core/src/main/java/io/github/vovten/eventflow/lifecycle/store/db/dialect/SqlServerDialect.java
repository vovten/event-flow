package io.github.vovten.eventflow.lifecycle.store.db.dialect;

/**
 * {@link SqlDialect} for Microsoft SQL Server 2012+.
 * <p>
 * Uses {@code OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY} for row limiting,
 * {@code NVARCHAR} for text columns, and {@code DATETIME2} for timestamps
 * (because SQL Server's native {@code TIMESTAMP} type is a binary row version,
 * not a date/time type).
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
final class SqlServerDialect implements SqlDialect {

    static final SqlDialect INSTANCE = new SqlServerDialect();

    protected SqlServerDialect() {
    }

    @Override
    public boolean supportsCommentOn() {
        // SQL Server has no COMMENT ON DDL; comments require extended properties.
        return false;
    }

    @Override
    public String limitClause() {
        return "OFFSET 0 ROWS FETCH NEXT ? ROWS ONLY";
    }

    @Override
    public String textType() {
        return "NVARCHAR(MAX)";
    }

    @Override
    public String shortTextType(int length) {
        return "NVARCHAR(" + length + ")";
    }

    /**
     * {@inheritDoc}
     * <p>
     * {@code DATETIME2} carries no time zone. The JDBC driver converts
     * {@link java.time.Instant} values with the JVM default zone, so a
     * JVM/database session zone mismatch shifts the stored timestamps silently.
     * Keep both zones identical (UTC is recommended).
     */
    @Override
    public String timestampType() {
        return "DATETIME2";
    }

    @Override
    public String insertStatement() {
        return """
                INSERT INTO %s (event_id, event_type, service, payload, channels, process_id,
                                status, retry_count, retry, created_at, updated_at, error_details)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
    public String booleanLiteral(boolean value) {
        return value ? "1" : "0";
    }

    @Override
    public String booleanPredicate(String column) {
        return column + " = 1";
    }

    @Override
    public String booleanType() {
        return "BIT";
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
