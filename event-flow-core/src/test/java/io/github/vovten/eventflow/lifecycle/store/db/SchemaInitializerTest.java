package io.github.vovten.eventflow.lifecycle.store.db;

import io.github.vovten.eventflow.lifecycle.store.db.dialect.DatabaseDialect;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.SqlDialect;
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
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Real-database (H2) tests for the event store schema initialization: the
 * table and all indexes, including the manual-retry bridge index.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("SchemaInitializer Tests")
class SchemaInitializerTest {

    private DataSource dataSource;

    @BeforeEach
    void setUp() {
        dataSource = createH2DataSource("jdbc:h2:mem:schema-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
    }

    @AfterEach
    void tearDown() throws SQLException {
        try (Connection conn = dataSource.getConnection();
                Statement stmt = conn.createStatement()) {
            stmt.execute("DROP ALL OBJECTS");
        }
    }

    @Test
    @DisplayName("Should create the event store table and indexes")
    void shouldCreateTableAndIndexes() throws SQLException {
        initializer("event_store").ensureSchema();

        assertThat(tableExists("EVENT_STORE")).isTrue();
        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_STATUS")).isTrue();
        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_SERVICE")).isTrue();
        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_SERVICE_RETRY")).isTrue();
    }

    @Test
    @DisplayName("Should create a schema with a custom table name")
    void shouldCreateCustomTable() throws SQLException {
        initializer("my_store").ensureSchema();

        assertThat(tableExists("MY_STORE")).isTrue();
        assertThat(indexExists("MY_STORE", "IDX_MY_STORE_SERVICE_RETRY")).isTrue();
    }

    @Test
    @DisplayName("Should recreate a missing index when the table already exists")
    void shouldRecreateMissingIndexWhenTableExists() throws SQLException {
        SchemaInitializer initializer = initializer("event_store");
        initializer.ensureSchema();
        try (Connection conn = dataSource.getConnection();
                Statement stmt = conn.createStatement()) {
            stmt.execute("DROP INDEX IDX_EVENT_STORE_SERVICE_RETRY");
        }
        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_SERVICE_RETRY")).isFalse();

        initializer.ensureSchema();

        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_SERVICE_RETRY")).isTrue();

        // A subsequent start with the indexes already present stays idempotent.
        initializer.ensureSchema();
        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_SERVICE_RETRY")).isTrue();
    }

    @Test
    @DisplayName("H2 without partial index support creates a composite retry index")
    void shouldCreateCompositeRetryIndexWhenPartialIsUnsupported() throws SQLException {
        // H2Dialect does not support partial indexes: the DDL must not contain
        // a WHERE clause, and the composite index must still be created.
        assertThat(SqlDialect.forDialect(DatabaseDialect.H2).supportsPartialIndex()).isFalse();

        initializer("event_store").ensureSchema();

        assertThat(indexExists("EVENT_STORE", "IDX_EVENT_STORE_SERVICE_RETRY")).isTrue();
    }

    private SchemaInitializer initializer(String tableName) {
        return new SchemaInitializer(dataSource, tableName,
                SqlDialect.forDialect(DatabaseDialect.H2), UuidType.NATIVE);
    }

    private boolean tableExists(String tableName) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            try (ResultSet rs = meta.getTables(null, null, tableName, null)) {
                return rs.next();
            }
        }
    }

    private boolean indexExists(String tableName, String indexName) throws SQLException {
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            try (ResultSet rs = meta.getIndexInfo(null, null, tableName, false, false)) {
                while (rs.next()) {
                    String found = rs.getString("INDEX_NAME");
                    if (found != null && found.equalsIgnoreCase(indexName)) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static DataSource createH2DataSource(String url) {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL(url);
        ds.setUser("sa");
        ds.setPassword("");
        return ds;
    }
}
