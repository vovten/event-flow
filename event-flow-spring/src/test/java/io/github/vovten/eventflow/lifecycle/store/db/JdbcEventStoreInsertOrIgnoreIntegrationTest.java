package io.github.vovten.eventflow.lifecycle.store.db;

import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.DatabaseDialect;
import io.github.vovten.eventflow.lifecycle.store.db.dialect.SqlDialect;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that the JDBC insert-or-ignore path keeps the surrounding Spring
 * transaction usable on a duplicate key (the insert is ignored, not aborted).
 * <p>
 * H2 accepts {@code ON CONFLICT} only in PostgreSQL compatibility mode, so the
 * test datasource enables it explicitly.
 */
@DisplayName("JdbcEventStore insert-or-ignore integration")
class JdbcEventStoreInsertOrIgnoreIntegrationTest {

    private JdbcEventStore eventStore;
    private TransactionTemplate transaction;

    @BeforeEach
    void setUp() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:store-upsert-" + UUID.randomUUID()
                + ";MODE=PostgreSQL;DB_CLOSE_DELAY=-1");
        dataSource.setUser("sa");
        dataSource.setPassword("");
        TransactionAwareDataSourceProxy proxy = new TransactionAwareDataSourceProxy(dataSource);
        eventStore = new JdbcEventStore(proxy, "event_store", SqlDialect.forDialect(DatabaseDialect.H2), UuidType.NATIVE);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @Test
    @DisplayName("A duplicate key does not abort the surrounding transaction")
    void conflictDoesNotAbortTransaction() {
        assertThat(eventStore.supportsInsertOrIgnore()).isTrue();
        StoredEvent event = StoredEvent.newEvent(
                UUID.randomUUID(), "test.TestEvent", null, "{}", null);

        transaction.executeWithoutResult(status -> {
            assertThat(eventStore.saveOrIgnore(event)).isTrue();
            assertThat(eventStore.saveOrIgnore(event)).isFalse();

            // The transaction is still usable: the ignored conflict did not abort it.
            assertThat(eventStore.findById(event.eventId())).isPresent();
            eventStore.updateStatus(event.eventId(), EventStatus.PUBLISHED, null);
        });

        assertThat(eventStore.findById(event.eventId()).orElseThrow().status())
                .isEqualTo(EventStatus.PUBLISHED);
    }
}
