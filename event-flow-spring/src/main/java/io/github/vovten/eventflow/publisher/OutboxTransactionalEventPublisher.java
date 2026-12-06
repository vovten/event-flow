package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.util.DbExecutors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

/**
 * Transactional outbox publisher for lifecycle-aware publishing.
 * <p>
 * When a Spring transaction is active, this decorator performs a two-phase publish:
 * <ol>
 *   <li><b>Phase A (before commit, caller thread):</b> persists lifecycle intent via
 *       {@link EventLifecyclePublisher#persistPhase(Event)} so the event row participates in
 *       the business transaction.</li>
 *   <li><b>Phase B (after commit, deferred executor):</b> dispatches the event via
 *       {@link EventLifecyclePublisher#dispatchPhase(EventLifecyclePublisher.PersistDecision)}
 *       without repeating store persistence.</li>
 * </ol>
 * This provides atomic durable intent (event row committed/rolled back with business data)
 * and immediate after-commit dispatch without polling on the happy path.
 * <p>
 * When no transaction is active, publishing is delegated to the wrapped publisher as-is.
 * <p>
 * <b>Important: do not block on the returned future inside the transaction.</b>
 * The future completes only after the transaction commits and the deferred
 * dispatch runs. Calling {@link java.util.concurrent.CompletableFuture#join()}
 * or {@code get()} inside the transaction deadlocks, because the transaction
 * cannot commit until the method returns. Use {@code whenComplete}/
 * {@code thenAccept} callbacks, or await the result outside the transaction.
 */
public class OutboxTransactionalEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxTransactionalEventPublisher.class);

    private final Executor deferredExecutor;
    private final EventPublisher origin;
    private final EventLifecyclePublisher lifecyclePublisher;

    /**
     * Creates an outbox publisher with the default deferred executor.
     *
     * @param origin            the delegate publisher that performs after-commit dispatch
     * @param lifecyclePublisher lifecycle publisher used for the persist and dispatch phases
     */
    public OutboxTransactionalEventPublisher(EventPublisher origin, EventLifecyclePublisher lifecyclePublisher) {
        this(origin, lifecyclePublisher, DbExecutors.executor("event-flow-outbox-publisher"));
    }

    /**
     * Creates an outbox publisher with a caller-supplied deferred executor.
     * <p>
     * The executor runs the after-commit dispatch. Spring wiring passes the
     * shared publisher database executor so the limit is configured by
     * {@code event-flow.publisher.db-executor.parallelism}.
     *
     * @param origin            the delegate publisher that performs after-commit dispatch
     * @param lifecyclePublisher lifecycle publisher used for the persist and dispatch phases
     * @param deferredExecutor  executor for after-commit dispatch (must not be null)
     * @since 2.0.0
     */
    public OutboxTransactionalEventPublisher(EventPublisher origin, EventLifecyclePublisher lifecyclePublisher,
                                             Executor deferredExecutor) {
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
        this.lifecyclePublisher = Objects.requireNonNull(lifecyclePublisher, "lifecyclePublisher must not be null");
        this.deferredExecutor = Objects.requireNonNull(deferredExecutor, "deferredExecutor must not be null");
    }

    @Override
    public CompletableFuture<SendResults> publish(Event event) {
        Objects.requireNonNull(event, "event must not be null");
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            return publishImmediately(event);
        }
        return publishAfterCommit(event);
    }

    private CompletableFuture<SendResults> publishAfterCommit(Event event) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            String message = "Transaction is active but synchronization is not available; "
                    + "cannot defer event publication until commit";
            log.error("{} for event {}", message, event.type().getSimpleName());
            return CompletableFuture.failedFuture(new EventPublisherException(message));
        }

        // Phase A: persist durable intent inside the active business transaction.
        // Let persistence exceptions propagate so the business transaction rolls back atomically.
        final EventLifecyclePublisher.PersistDecision decision = lifecyclePublisher.persistPhase(event);

        if (decision.kind() == EventLifecyclePublisher.DispatchKind.NO_DISPATCH) {
            return CompletableFuture.completedFuture(SendResults.empty());
        }

        CompletableFuture<SendResults> resultFuture = new CompletableFuture<>();
        try {
            TransactionSynchronizationManager.registerSynchronization(
                    new DeferredOutboxSynchronization(resultFuture,
                            () -> dispatchDeferred(resultFuture, decision), deferredExecutor));
        } catch (RuntimeException e) {
            // Persist already happened in the current TX; fail fast to roll back business TX.
            throw new EventPublisherException(
                    "Failed to register transaction synchronization for outbox publication", e);
        }
        log.debug("Transaction active, deferred outbox dispatch for event {}", event.type().getSimpleName());
        return resultFuture;
    }

    private CompletableFuture<SendResults> publishImmediately(Event event) {
        try {
            return origin.publish(event);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(
                    new EventPublisherException("Event publication failed synchronously", e));
        }
    }

    private void dispatchDeferred(CompletableFuture<SendResults> resultFuture,
                                  EventLifecyclePublisher.PersistDecision decision) {
        lifecyclePublisher.dispatchPhase(decision).whenComplete((results, error) -> {
            if (error != null) {
                resultFuture.completeExceptionally(asPublisherException("Deferred outbox dispatch failed", error));
                return;
            }
            resultFuture.complete(results);
        });
    }

    private static EventPublisherException asPublisherException(String message, Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null
                ? error.getCause()
                : error;
        return cause instanceof EventPublisherException publisherException
                ? publisherException
                : new EventPublisherException(message, cause);
    }

    private static final class DeferredOutboxSynchronization implements TransactionSynchronization {

        private final CompletableFuture<SendResults> resultFuture;
        private final Runnable dispatchAction;
        private final Executor deferredExecutor;

        private DeferredOutboxSynchronization(CompletableFuture<SendResults> resultFuture,
                                              Runnable dispatchAction,
                                              Executor deferredExecutor) {
            this.resultFuture = resultFuture;
            this.dispatchAction = dispatchAction;
            this.deferredExecutor = deferredExecutor;
        }

        @Override
        public void afterCommit() {
            deferredExecutor.execute(() -> {
                try {
                    dispatchAction.run();
                } catch (Exception e) {
                    log.error("Deferred outbox dispatch failed after transaction commit", e);
                    resultFuture.completeExceptionally(
                            new EventPublisherException("Deferred outbox dispatch failed", e));
                }
            });
        }

        @Override
        public void afterCompletion(int status) {
            if (status != TransactionSynchronization.STATUS_COMMITTED) {
                resultFuture.completeExceptionally(new EventPublisherException(
                        "Transaction was not committed (status: " + status + "), event publication aborted"));
            }
        }
    }
}
