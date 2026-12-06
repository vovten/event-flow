package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.TestEvent;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.util.DbExecutors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("OutboxTransactionalEventPublisher Tests")
class OutboxTransactionalEventPublisherTest {

    @BeforeEach
    void setUp() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.initSynchronization();
        }
    }

    @AfterEach
    void tearDown() {
        TransactionSynchronizationManager.setActualTransactionActive(false);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    @DisplayName("Should publish immediately when no transaction is active")
    void shouldPublishImmediatelyWithoutTransaction() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);

        TestEvent event = TestEvent.create("no-tx");
        SendResults results = publisher.publish(event).join();

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(sendCalled.get()).isTrue();
        assertThat(store.findById(event.eventId())).isPresent();
    }

    @Test
    @DisplayName("Should fail fast when transaction is active but synchronization is not available")
    void shouldFailWhenSynchronizationInactive() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);

        TransactionSynchronizationManager.clearSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            AtomicReference<CompletableFuture<SendResults>> captured = new AtomicReference<>();
            assertThatCode(() -> captured.set(publisher.publish(TestEvent.create("no-sync"))))
                    .doesNotThrowAnyException();

            assertThat(captured.get()).isNotNull();
            assertThat(captured.get().isCompletedExceptionally()).isTrue();
            assertThatThrownBy(captured.get()::join).hasCauseInstanceOf(EventPublisherException.class);
            assertThat(sendCalled.get()).isFalse();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should persist in active transaction and dispatch only after commit")
    void shouldPersistBeforeCommitAndDispatchAfterCommit() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);
        TestEvent event = TestEvent.create("tx");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            CompletableFuture<SendResults> future = publisher.publish(event);

            // Outbox phase A persists durable intent in TX (status depends on lifecycle policy; TestEvent is PERSISTED by default).
            assertThat(sendCalled.get()).isFalse();
            assertThat(store.findById(event.eventId())).isPresent();

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
            }
            future.join();

            assertThat(sendCalled.get()).isTrue();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should not dispatch and fail future on rollback")
    void shouldNotDispatchOnRollback() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);
        TestEvent event = TestEvent.create("rollback");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            CompletableFuture<SendResults> future = publisher.publish(event);

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK);
            }

            assertThat(sendCalled.get()).isFalse();
            assertThat(future.isCompletedExceptionally()).isTrue();
            assertThatThrownBy(future::join).hasCauseInstanceOf(EventPublisherException.class);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    @DisplayName("Should dispatch after commit on the configured deferred executor")
    void shouldDispatchOnConfiguredExecutor() {
        AtomicBoolean executorUsed = new AtomicBoolean(false);
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled, task -> {
            executorUsed.set(true);
            task.run();
        });
        TestEvent event = TestEvent.create("custom-executor");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            CompletableFuture<SendResults> future = publisher.publish(event);

            for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
                sync.afterCommit();
            }
            future.join();

            assertThat(executorUsed)
                    .as("After-commit dispatch must use the caller-supplied executor")
                    .isTrue();
            assertThat(sendCalled).isTrue();
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    private static OutboxTransactionalEventPublisher publisher(InMemoryEventStore store, AtomicBoolean sendCalled) {
        return publisher(store, sendCalled, DbExecutors.executor("test-outbox-publisher"));
    }

    private static OutboxTransactionalEventPublisher publisher(InMemoryEventStore store, AtomicBoolean sendCalled,
                                                               Executor deferredExecutor) {
        OutTransport transport = new OutTransport() {
            @Override
            public String name() {
                return "test-transport";
            }

            @Override
            public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                sendCalled.set(true);
                return CompletableFuture.completedFuture(SendResult.success("test-destination"));
            }
        };
        EventChannel channel = new InternalEventChannel(transport);
        ChannelEventPublisher channelPublisher = new ChannelEventPublisher(List.of(channel));
        EventLifecyclePublisher lifecyclePublisher = new EventLifecyclePublisher(channelPublisher, store, "test-service");
        // Real wiring passes lifecyclePublisher as origin (dispatch chain already includes lifecycle).
        return new OutboxTransactionalEventPublisher(lifecyclePublisher, lifecyclePublisher, deferredExecutor);
    }
}
