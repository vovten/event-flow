package io.github.vovten.eventflow.lifecycle.store.db;

import org.slf4j.Logger;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Savepoint;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;

/**
 * Shared JDBC helpers for the event store and retry schema initializers.
 * <p>
 * Keeps the table-existence lookup and the concurrent DDL execution in one place
 * so both schemas behave identically when several application instances start
 * against the same database.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class SchemaSupport {

    private SchemaSupport() {
        // Utility class
    }

    /**
     * Checks whether a table exists.
     * <p>
     * A schema-qualified name ({@code schema.table}) is looked up only in that
     * schema, so a table with the same base name in another schema is ignored.
     * When {@code schemaAsCatalog} is true, the schema part is passed to the
     * metadata lookup as a catalog instead (the MySQL convention). An
     * unqualified name is constrained to the connection's current schema; only
     * when the driver cannot report a schema does the lookup fall back to the
     * driver-wide scan. Identifier case variants are tried to accommodate
     * databases that normalize identifiers.
     *
     * @param conn             the connection
     * @param tableName        the table name (may be schema-qualified)
     * @param schemaAsCatalog  whether the schema is exposed as a catalog
     * @return true when the table exists
     * @throws SQLException if metadata cannot be read
     */
    public static boolean tableExists(Connection conn, String tableName, boolean schemaAsCatalog)
            throws SQLException {
        String schema = schemaPart(tableName);
        if (schema == null) {
            schema = currentSchema(conn);
        }
        if (schema == null) {
            // Last resort for drivers that cannot report the current schema:
            // keep the historical driver-wide lookup.
            return tableExistsInScope(conn.getMetaData(), conn.getCatalog(), null,
                    tableBase(tableName), false);
        }
        return tableExistsInScope(conn.getMetaData(), conn.getCatalog(), schema,
                tableBase(tableName), schemaAsCatalog);
    }

    /**
     * Returns the schema part of a possibly schema-qualified table name.
     *
     * @param fullName the table name
     * @return the schema, or null when the name is unqualified
     */
    static String schemaPart(String fullName) {
        int dot = fullName.indexOf('.');
        return dot > 0 ? fullName.substring(0, dot) : null;
    }

    /**
     * Returns the unqualified part of a possibly schema-qualified table name.
     *
     * @param fullName the table name
     * @return the base name
     */
    public static String tableBase(String fullName) {
        int dot = fullName.indexOf('.');
        return dot > 0 ? fullName.substring(dot + 1) : fullName;
    }

    private static boolean tableExistsInScope(DatabaseMetaData meta, String catalog, String schema,
                                              String tableName, boolean schemaAsCatalog)
            throws SQLException {
        if (schema == null) {
            for (String name : identifierVariants(tableName)) {
                if (hasTable(meta, catalog, null, name)) {
                    return true;
                }
            }
            return false;
        }
        for (String schemaCandidate : identifierVariants(schema)) {
            for (String nameCandidate : identifierVariants(tableName)) {
                String lookupCatalog = schemaAsCatalog ? schemaCandidate : catalog;
                String schemaPattern = schemaAsCatalog ? null : schemaCandidate;
                if (hasTable(meta, lookupCatalog, schemaPattern, nameCandidate)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean hasTable(DatabaseMetaData meta, String catalog, String schemaPattern,
                                    String tableName) throws SQLException {
        try (ResultSet rs = meta.getTables(catalog, schemaPattern, tableName, null)) {
            return rs.next();
        }
    }

    private static String currentSchema(Connection conn) {
        try {
            return conn.getSchema();
        } catch (SQLException e) {
            return null;
        }
    }

    private static List<String> identifierVariants(String identifier) {
        LinkedHashSet<String> variants = new LinkedHashSet<>();
        variants.add(identifier);
        variants.add(identifier.toUpperCase(Locale.ROOT));
        variants.add(identifier.toLowerCase(Locale.ROOT));
        return List.copyOf(variants);
    }

    /**
     * Executes the table and index DDL, tolerating the check-then-create race
     * between concurrently starting instances.
     * <p>
     * If the table creation fails because another instance created the table in
     * the meantime, the table is re-checked and the failure is treated as a
     * successful concurrent initialization. Indexes are ensured in both the
     * normal and the recovery path, so a table created by an older version
     * without indexes (or by a losing rival) still gets them. Index failures
     * caused by an already-existing object are ignored; all other failures are
     * propagated.
     * <p>
     * Every DDL statement runs against its own savepoint. On PostgreSQL any
     * statement error aborts the current transaction, and every following
     * command — including the recovery re-check and the remaining index
     * statements — would fail with "current transaction is aborted" unless the
     * failed statement is first isolated by rolling back to a savepoint.
     *
     * @param conn            the connection (auto-commit disabled by the caller)
     * @param tableName       the table name
     * @param createTableSql  the CREATE TABLE statement
     * @param indexStatements the CREATE INDEX statements with their names
     * @param schemaAsCatalog whether the schema is exposed as a catalog
     * @param log             the caller's logger
     * @throws SQLException if the DDL fails for a reason other than a concurrent
     *                      initialization
     */
    public static void executeDdl(Connection conn, String tableName, String createTableSql,
                           List<IndexStatement> indexStatements, boolean schemaAsCatalog,
                           Logger log) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            Savepoint tableSavepoint = conn.setSavepoint();
            try {
                stmt.execute(createTableSql);
            } catch (SQLException e) {
                rollbackTo(conn, tableSavepoint, log);
                if (!tableExists(conn, tableName, schemaAsCatalog)) {
                    throw e;
                }
                log.info("Concurrent schema initialization detected for table '{}': the table "
                        + "was already created, ensuring indexes", tableName);
            }
            createIndexes(conn, stmt, tableName, indexStatements, schemaAsCatalog, log);
        }
    }

    /**
     * Ensures the given indexes exist, creating only the missing ones.
     * <p>
     * Used when the table already exists: an older version, a partially applied
     * DDL or a failed rival initialization may have left the table without its
     * indexes. Missing indexes are created in their own savepoints so a
     * duplicate-object error is tolerated on databases with transactional DDL.
     *
     * @param conn            the connection
     * @param tableName       the table name
     * @param indexStatements the index DDL statements with their names
     * @param schemaAsCatalog whether the schema is exposed as a catalog
     * @param log             the caller's logger
     * @throws SQLException if an index cannot be created for a reason other than
     *                      an already-existing object
     */
    public static void ensureIndexes(Connection conn, String tableName, List<IndexStatement> indexStatements,
                              boolean schemaAsCatalog, Logger log) throws SQLException {
        List<IndexStatement> missing = new ArrayList<>();
        for (IndexStatement index : indexStatements) {
            if (!indexExists(conn, tableName, index.name(), schemaAsCatalog)) {
                missing.add(index);
            }
        }
        if (missing.isEmpty()) {
            return;
        }
        boolean autoCommit = conn.getAutoCommit();
        if (autoCommit) {
            conn.setAutoCommit(false);
        }
        try {
            try (Statement stmt = conn.createStatement()) {
                createIndexes(conn, stmt, tableName, missing, schemaAsCatalog, log);
            }
            if (autoCommit) {
                conn.commit();
            }
        } catch (SQLException e) {
            if (autoCommit) {
                conn.rollback();
            }
            throw e;
        } finally {
            if (autoCommit) {
                conn.setAutoCommit(true);
            }
        }
    }

    private static void createIndexes(Connection conn, Statement stmt, String tableName,
                                      List<IndexStatement> indexStatements, boolean schemaAsCatalog,
                                      Logger log) throws SQLException {
        for (IndexStatement index : indexStatements) {
            Savepoint indexSavepoint = conn.setSavepoint();
            try {
                stmt.execute(index.sql());
            } catch (SQLException e) {
                // Isolate the failed statement before deciding its fate; on
                // PostgreSQL the aborted transaction would otherwise poison
                // the index-existence re-check below.
                rollbackTo(conn, indexSavepoint, log);
                // Some databases (for example H2) may still report a
                // duplicate object for CREATE INDEX IF NOT EXISTS during a
                // concurrent start, so confirm the index existence instead
                // of relying on the error code alone. The confirmation
                // itself can fail while rival instances churn the schema
                // (H2 reports an internal ConcurrentModificationException):
                // indexes are performance-only, so an unverifiable failure
                // is treated as a duplicate instead of failing the startup.
                if (!isDuplicateObject(e)
                        && !indexExistsTolerant(conn, tableName, index.name(), schemaAsCatalog, log)) {
                    throw e;
                }
                log.debug("Ignoring already-existing index for table '{}': {}",
                        tableName, e.getMessage());
            }
        }
    }

    /**
     * Rolls the transaction back to the given savepoint so the transaction stays
     * usable after a failed statement. The savepoint may be gone already (some
     * databases implicitly commit on DDL, for example MySQL); the failure is
     * logged and the caller continues with its recovery decision.
     *
     * @param conn      the connection whose transaction is rolled back
     * @param savepoint the savepoint to return to
     * @param log       the caller's logger
     */
    private static void rollbackTo(Connection conn, Savepoint savepoint, Logger log) {
        try {
            conn.rollback(savepoint);
        } catch (SQLException e) {
            log.warn("Failed to roll back to a savepoint during DDL recovery", e);
        }
    }

    /**
     * Checks whether an index exists in the table's own schema.
     * <p>
     * The schema is resolved the same way as {@link #tableExists}: an explicit
     * {@code schema.table} qualifier wins, otherwise the connection's current
     * schema is used. A driver that cannot report the current schema falls back
     * to the historical driver-wide lookup. Constraining the lookup prevents an
     * index with the same name in another schema from being mistaken for the
     * target one.
     *
     * @param conn            the connection
     * @param tableName       the table name (may be schema-qualified)
     * @param indexName       the index name
     * @param schemaAsCatalog whether the schema is exposed as a catalog
     * @return true when the index exists in the table's schema
     * @throws SQLException if metadata cannot be read
     */
    public static boolean indexExists(Connection conn, String tableName, String indexName,
                               boolean schemaAsCatalog) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        String schema = schemaPart(tableName);
        if (schema == null) {
            schema = currentSchema(conn);
        }
        String baseName = tableBase(tableName);
        if (schema == null) {
            // Last resort for drivers that cannot report the current schema:
            // keep the historical driver-wide lookup.
            return indexExistsInScope(meta, conn.getCatalog(), null, baseName, indexName);
        }
        for (String schemaCandidate : identifierVariants(schema)) {
            for (String nameCandidate : identifierVariants(baseName)) {
                String lookupCatalog = schemaAsCatalog ? schemaCandidate : conn.getCatalog();
                String schemaPattern = schemaAsCatalog ? null : schemaCandidate;
                if (indexExistsInScope(meta, lookupCatalog, schemaPattern, nameCandidate, indexName)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean indexExistsInScope(DatabaseMetaData meta, String catalog, String schemaPattern,
                                              String tableName, String indexName) throws SQLException {
        try (ResultSet rs = meta.getIndexInfo(catalog, schemaPattern, tableName, false, false)) {
            while (rs.next()) {
                String found = rs.getString("INDEX_NAME");
                if (found != null && found.equalsIgnoreCase(indexName)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Checks whether an index exists, tolerating a failing metadata lookup.
     * <p>
     * Concurrent schema initialization makes the metadata unstable on some
     * databases (H2 throws an internal {@code ConcurrentModificationException}
     * from {@code getIndexInfo} while rival sessions run DDL). Because indexes
     * are performance-only and the CREATE INDEX failed in exactly such a churn
     * window, an unverifiable existence is reported as "exists" with a warning.
     *
     * @param conn            the connection
     * @param tableName       the table name
     * @param indexName       the index name
     * @param schemaAsCatalog whether the schema is exposed as a catalog
     * @param log             the caller's logger
     * @return true when the index exists or its existence cannot be verified
     * @throws SQLException never: lookup failures are downgraded to a warning
     */
    private static boolean indexExistsTolerant(Connection conn, String tableName,
                                               String indexName, boolean schemaAsCatalog, Logger log) {
        try {
            return indexExists(conn, tableName, indexName, schemaAsCatalog);
        } catch (SQLException e) {
            log.warn("Cannot verify index '{}' existence for table '{}' ({}); "
                            + "treating the failed CREATE INDEX as a duplicate object",
                    indexName, tableName, e.getMessage());
            return true;
        }
    }

    /**
     * Checks whether an SQL failure means that the object already exists.
     *
     * @param e the SQL exception
     * @return true for duplicate-object errors of the supported databases
     */
    public static boolean isDuplicateObject(SQLException e) {
        String state = e.getSQLState();
        int code = e.getErrorCode();
        return "42P07".equals(state)      // PostgreSQL: relation already exists
                || "42710".equals(state)  // PostgreSQL: duplicate object
                || "42S01".equals(state)  // MySQL / SQL Server: table already exists
                || "42101".equals(state)  // H2: table already exists
                || code == 1050           // MySQL: table already exists
                || code == 1061           // MySQL: duplicate key name
                || code == 2714           // SQL Server: object already exists
                || code == 1913           // SQL Server: duplicate index
                || code == 955;           // Oracle: ORA-00955 name already used
    }

    /**
     * An index DDL statement together with its index name.
     *
     * @param sql  the CREATE INDEX statement
     * @param name the index name used for the existence check
     */
    public record IndexStatement(String sql, String name) {
    }
}
