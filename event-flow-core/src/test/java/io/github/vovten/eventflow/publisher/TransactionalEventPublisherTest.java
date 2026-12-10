package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import io.github.vovten.eventflow.test.TestEvent;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the transactional publisher failure handling, driven by
 * a framework-neutral {@link TransactionSupport} fake.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
@DisplayName("TransactionalEventPublisher Failure Tests")
class TransactionalEventPublisherTest {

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
    @DisplayName("DEFECT-1.1: Should complete the deferred future exceptionally when afterCommit throws synchronously")
    void shouldCompleteFutureExceptionallyWhenDeferredPublicationThrowsSynchronously() {
        // origin.publish() throws before it can return a future: the deferred
        // thenAccept/exceptionally chain never runs.
        EventPublisher origin = event -> {
            throw new IllegalStateException("synchronous publication failure");
        };
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, DIRECT_EXECUTOR, transactionSupport);
        TestEvent event = TestEvent.create("deferred sync failure");

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(event);
        assertThat(future.isDone()).isFalse();

        // Transaction frameworks swallow exceptions from afterCommit (they only log
        // them), so firing the callback must not leak the failure to the caller.
        assertThatCode(transactionSupport::fireAfterCommit).doesNotThrowAnyException();

        // Deferred publication runs on the deferred executor.
        future.exceptionally(error -> null).join();

        assertThat(future.isDone())
                .as("The future must not hang when the deferred publication throws synchronously")
                .isTrue();
        assertThat(future.isCompletedExceptionally()).isTrue();
    }

    @Test
    @DisplayName("P0-6: Should return a failed future when the active transaction has no synchronization")
    void shouldReturnFailedFutureWhenSynchronizationIsNotActive() {
        AtomicBoolean originCalled = new AtomicBoolean(false);
        EventPublisher origin = event -> {
            originCalled.set(true);
            return CompletableFuture.completedFuture(SendResults.empty());
        };
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, DIRECT_EXECUTOR, transactionSupport);

        transactionSupport.beginTransaction();
        transactionSupport.withoutSynchronization();

        AtomicReference<CompletableFuture<SendResults>> captured = new AtomicReference<>();
        assertThatCode(() -> captured.set(publisher.publish(TestEvent.create("no synchronization"))))
                .as("publish() must not throw synchronously when synchronization is missing")
                .doesNotThrowAnyException();

        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().isCompletedExceptionally()).isTrue();
        assertThatThrownBy(captured.get()::join)
                .hasCauseInstanceOf(EventPublisherException.class);
        assertThat(originCalled).as("The event must not be published before an unobservable commit")
                .isFalse();
    }

    @Test
    @DisplayName("Should return a failed future when callback registration fails")
    void shouldReturnFailedFutureWhenRegistrationFails() {
        AtomicBoolean originCalled = new AtomicBoolean(false);
        EventPublisher origin = event -> {
            originCalled.set(true);
            return CompletableFuture.completedFuture(SendResults.empty());
        };
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, DIRECT_EXECUTOR, transactionSupport);

        transactionSupport.beginTransaction();
        transactionSupport.failRegistration();

        AtomicReference<CompletableFuture<SendResults>> captured = new AtomicReference<>();
        assertThatCode(() -> captured.set(publisher.publish(TestEvent.create("register-failure"))))
                .as("A registration failure must be delivered through the future, not thrown")
                .doesNotThrowAnyException();

        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().isCompletedExceptionally()).isTrue();
        assertThatThrownBy(captured.get()::join)
                .hasCauseInstanceOf(EventPublisherException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(originCalled).as("The event must not be published when registration fails").isFalse();
    }

    @Test
    @DisplayName("P0-6: Should wrap a transaction rollback in EventPublisherException")
    void shouldWrapRollbackInEventPublisherException() {
        EventPublisher origin = event -> CompletableFuture.completedFuture(SendResults.empty());
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, DIRECT_EXECUTOR, transactionSupport);

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(TestEvent.create("rollback"));
        transactionSupport.fireAfterCompletion(TransactionSupport.CompletionStatus.ROLLED_BACK);

        assertThatThrownBy(future::join)
                .hasCauseInstanceOf(EventPublisherException.class);
    }

    @Test
    @DisplayName("P0-6: Should wrap an asynchronous deferred failure in EventPublisherException")
    void shouldWrapAsyncFailureInEventPublisherException() {
        EventPublisher origin = event -> CompletableFuture.failedFuture(new IllegalStateException("boom"));
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, DIRECT_EXECUTOR, transactionSupport);

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(TestEvent.create("async failure"));
        transactionSupport.fireAfterCommit();

        future.exceptionally(error -> null).join();

        assertThat(future.isCompletedExceptionally()).isTrue();
        assertThatThrownBy(future::join)
                .hasCauseInstanceOf(EventPublisherException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    @DisplayName("Should run after-commit publication on the configured deferred executor")
    void shouldRunDeferredPublicationOnConfiguredExecutor() {
        AtomicBoolean executorUsed = new AtomicBoolean(false);
        Executor deferredExecutor = task -> {
            executorUsed.set(true);
            task.run();
        };
        EventPublisher origin = event -> CompletableFuture.completedFuture(SendResults.empty());
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, deferredExecutor, transactionSupport);

        transactionSupport.beginTransaction();
        CompletableFuture<SendResults> future = publisher.publish(TestEvent.create("custom executor"));
        transactionSupport.fireAfterCommit();

        future.join();

        assertThat(executorUsed)
                .as("After-commit publication must use the caller-supplied executor")
                .isTrue();
    }

    @Test
    @DisplayName("DEFECT-1.2: Should return a failed future when immediate publication throws synchronously")
    void shouldReturnFailedFutureWhenImmediatePublicationThrowsSynchronously() {
        EventPublisher origin = event -> {
            throw new IllegalStateException("synchronous publication failure");
        };
        TransactionalEventPublisher publisher =
                new TransactionalEventPublisher(origin, DIRECT_EXECUTOR, transactionSupport);
        TestEvent event = TestEvent.create("immediate sync failure");

        assertThat(transactionSupport.isTransactionActive()).isFalse();

        AtomicReference<CompletableFuture<SendResults>> captured = new AtomicReference<>();
        assertThatCode(() -> captured.set(publisher.publish(event)))
                .as("A synchronous origin failure must be delivered through the future, not thrown")
                .doesNotThrowAnyException();

        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().isCompletedExceptionally()).isTrue();
    }
}