package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import io.github.vovten.eventflow.test.TestEvent;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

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

    private static final Executor DIRECT_EXECUTOR = Runnable::run;

    private FakeTransactionSupport transactionSupport;

    @BeforeEach
    void setUp() {
        transactionSupport = new FakeTransactionSupport();
    }

    @AfterEach
    void tearDown() {
        transactionSupport.reset();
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

        transactionSupport.beginTransaction();
        transactionSupport.withoutSynchronization();
        AtomicReference<CompletableFuture<SendResults>> captured = new AtomicReference<>();
        assertThatCode(() -> captured.set(publisher.publish(TestEvent.create("no-sync"))))
                .doesNotThrowAnyException();

        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().isCompletedExceptionally()).isTrue();
        assertThatThrownBy(captured.get()::join).hasCauseInstanceOf(EventPublisherException.class);
        assertThat(sendCalled.get()).isFalse();
    }

    @Test
    @DisplayName("Should throw synchronously when callback registration fails, after Phase A persisted")
    void shouldThrowSynchronouslyWhenRegistrationFails() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);
        TestEvent event = TestEvent.create("register-failure");

        transactionSupport.beginTransaction();
        transactionSupport.failRegistration();

        // The outbox contract fails fast so the business transaction can roll
        // back the intent row Phase A already persisted.
        assertThatThrownBy(() -> publisher.publish(event))
                .isInstanceOf(EventPublisherException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);

        assertThat(sendCalled.get()).isFalse();
        assertThat(store.findById(event.eventId()))
                .as("Phase A persisted the intent before registration failed")
                .isPresent();
    }

    @Test
    @DisplayName("Should persist in active transaction and dispatch only after commit")
    void shouldPersistBeforeCommitAndDispatchAfterCommit() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);
        TestEvent event = TestEvent.create("tx");

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(event);

        // Outbox phase A persists durable intent in TX (status depends on lifecycle policy; TestEvent is PERSISTED by default).
        assertThat(sendCalled.get()).isFalse();
        assertThat(store.findById(event.eventId())).isPresent();

        transactionSupport.fireAfterCommit();
        future.join();

        assertThat(sendCalled.get()).isTrue();
    }

    @Test
    @DisplayName("Should not dispatch and fail future on rollback")
    void shouldNotDispatchOnRollback() {
        AtomicBoolean sendCalled = new AtomicBoolean(false);
        InMemoryEventStore store = new InMemoryEventStore();
        OutboxTransactionalEventPublisher publisher = publisher(store, sendCalled);
        TestEvent event = TestEvent.create("rollback");

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(event);

        transactionSupport.fireAfterCompletion(TransactionSupport.CompletionStatus.ROLLED_BACK);

        assertThat(sendCalled.get()).isFalse();
        assertThat(future.isCompletedExceptionally()).isTrue();
        assertThatThrownBy(future::join).hasCauseInstanceOf(EventPublisherException.class);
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

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(event);

        transactionSupport.fireAfterCommit();
        future.join();

        assertThat(executorUsed)
                .as("After-commit dispatch must use the caller-supplied executor")
                .isTrue();
        assertThat(sendCalled).isTrue();
    }

    private OutboxTransactionalEventPublisher publisher(InMemoryEventStore store, AtomicBoolean sendCalled) {
        return publisher(store, sendCalled, DIRECT_EXECUTOR);
    }

    private OutboxTransactionalEventPublisher publisher(InMemoryEventStore store, AtomicBoolean sendCalled,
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
        return new OutboxTransactionalEventPublisher(lifecyclePublisher, lifecyclePublisher,
                deferredExecutor, transactionSupport);
    }
}