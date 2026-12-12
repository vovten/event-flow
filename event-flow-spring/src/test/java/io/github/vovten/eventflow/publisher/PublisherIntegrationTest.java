package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.TestEvent;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for EventPublisher with all decorators.
 * @since 1.1.0
 */
@DisplayName("EventPublisher Integration Tests")
class PublisherIntegrationTest {

    @BeforeEach
    void setUp() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.initSynchronization();
        }
    }

    @AfterEach
    void tearDown() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clear();
        }
    }

    @Test
    @DisplayName("Should publish successfully with all decorators and active transaction")
    void shouldPublishSuccessfullyWithAllDecoratorsAndActiveTransaction() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .retryable(3, Duration.ofMillis(100), 2.0)
                .transactional()
                .build();

        TestEvent event = TestEvent.create("Integration test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);

        try {
            CompletableFuture<SendResults> future = publisher.publish(event);

            assertThat(sendCalled.get()).isFalse();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
            }

            SendResults results = future.join();

            assertThat(sendCalled.get()).isTrue();
            assertThat(results.isAllSuccess()).isTrue();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should not publish event and complete exceptionally when transaction is rolled back")
    void shouldNotPublishEventWhenTransactionRolledBack() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .retryable(3, Duration.ofMillis(100), 2.0)
                .transactional()
                .build();

        TestEvent event = TestEvent.create("Rollback test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);

        try {
            AtomicReference<CompletableFuture<SendResults>> capturedFuture = new AtomicReference<>();
            capturedFuture.set(publisher.publish(event));

            assertThat(sendCalled.get()).isFalse();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
            }

            assertThat(sendCalled.get()).isFalse();
            // The caller must never block on a future that can never complete
            assertThat(capturedFuture.get().isDone()).isTrue();
            assertThat(capturedFuture.get().isCompletedExceptionally()).isTrue();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should persist in transaction and defer delivery until after commit (outbox mode)")
    void shouldPersistBeforeCommitAndDeliverOnlyAfterCommit() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);
        InMemoryEventStore store = new InMemoryEventStore();

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .transactional()
                .lifecycleAware(store)
                .service("test-service")
                .build();

        TestEvent event = TestEvent.create("Lifecycle transaction test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            CompletableFuture<SendResults> future = publisher.publish(event);

            // Outbox: durable intent is persisted in the business transaction; dispatch is deferred.
            assertThat(sendCalled.get()).isFalse();
            assertThat(store.findById(event.eventId())).isPresent();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
            }
            // Deferred publication runs outside the transaction thread
            future.join();

            assertThat(sendCalled.get()).isTrue();
            assertThat(store.findById(event.eventId())).isPresent();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should keep legacy behavior when outbox is disabled (persist+deliver deferred until after commit)")
    void shouldUseLegacyBehaviorWhenOutboxDisabled() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);
        InMemoryEventStore store = new InMemoryEventStore();

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .transactional()
                .outboxEnabled(false)
                .lifecycleAware(store)
                .service("test-service")
                .build();

        TestEvent event = TestEvent.create("Legacy lifecycle transaction test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            CompletableFuture<SendResults> future = publisher.publish(event);

            assertThat(sendCalled.get()).isFalse();
            assertThat(store.findById(event.eventId())).isEmpty();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
            }
            future.join();

            assertThat(sendCalled.get()).isTrue();
            assertThat(store.findById(event.eventId())).isPresent();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should not dispatch and should fail future when outbox publish rolls back before commit")
    void shouldNotDispatchWhenOutboxTransactionRolledBack() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);
        InMemoryEventStore store = new InMemoryEventStore();

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .transactional()
                .lifecycleAware(store)
                .service("test-service")
                .build();

        TestEvent event = TestEvent.create("Lifecycle rollback test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            AtomicReference<CompletableFuture<SendResults>> capturedFuture = new AtomicReference<>();
            capturedFuture.set(publisher.publish(event));

            // Outbox Phase A persists intent before commit (DB rollback atomicity is verified in JDBC TX tests).
            assertThat(sendCalled.get()).isFalse();
            assertThat(store.findById(event.eventId())).isPresent();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
            }

            assertThat(sendCalled.get()).isFalse();
            assertThat(capturedFuture.get().isDone()).isTrue();
            assertThat(capturedFuture.get().isCompletedExceptionally()).isTrue();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should keep legacy rollback behavior when outbox is disabled (no persist, no dispatch)")
    void shouldNotPersistOrDispatchWhenLegacyTransactionalRolledBack() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);
        InMemoryEventStore store = new InMemoryEventStore();

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .transactional()
                .outboxEnabled(false)
                .lifecycleAware(store)
                .service("test-service")
                .build();

        TestEvent event = TestEvent.create("Legacy lifecycle rollback test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            AtomicReference<CompletableFuture<SendResults>> capturedFuture = new AtomicReference<>();
            capturedFuture.set(publisher.publish(event));

            assertThat(sendCalled.get()).isFalse();
            assertThat(store.findById(event.eventId())).isEmpty();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
            }

            assertThat(sendCalled.get()).isFalse();
            assertThat(store.findById(event.eventId())).isEmpty();
            assertThat(capturedFuture.get().isDone()).isTrue();
            assertThat(capturedFuture.get().isCompletedExceptionally()).isTrue();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should handle deadlock when join is called inside active transaction")
    void shouldHandleDeadlockWhenJoinInsideTransaction() throws InterruptedException {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        OutTransport transport = createMockTransport(sendCalled);
        InternalEventChannel channel = new InternalEventChannel(transport);

        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .transactional()
                .build();

        TestEvent event = TestEvent.create("Deadlock test event");

        TransactionSynchronizationManager.setActualTransactionActive(true);

        Thread testThread = new Thread(() -> {
            try {
                publisher.publish(event).get(2, TimeUnit.SECONDS);
            } catch (InterruptedException | ExecutionException | TimeoutException e) {
                // Expected - get times out because of deadlock
            }
        });

        testThread.start();
        testThread.join(3000);

        assertThat(testThread.isAlive()).isFalse();
    }

    private OutTransport createMockTransport(AtomicBoolean sendCalled) {
        return new OutTransport() {
            @Override
            public String name() {
                return "test-transport";
            }

            @Override
            public CompletableFuture<SendResult> send(Event event) {
                sendCalled.set(true);
                return CompletableFuture.completedFuture(SendResult.success("test-destination"));
            }
        };
    }
}