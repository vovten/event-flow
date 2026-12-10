package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import io.github.vovten.eventflow.transport.SendResults;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * Decorator for {@link EventPublisher} that adds transactional event publishing support.
 * <p>
 * When a transaction is active, event publishing is deferred until after the transaction commits.
 * This provides <b>after-commit visibility</b> (handlers/consumers do not observe events before commit).
 * It is <b>not</b> an outbox durability guarantee by itself: when the wrapped chain performs persistence
 * after commit, a crash between commit and deferred execution can still lose the event.
 * <p>
 * For lifecycle-aware publishing with durable intent in the business transaction and after-commit dispatch,
 * use {@link OutboxTransactionalEventPublisher}.
 * <p>
 * Transaction observation is delegated to the {@link TransactionSupport} SPI: Spring wiring passes
 * {@code SpringTransactionSupport}; other stacks provide an adapter for their transaction model, or
 * {@link TransactionSupport#none()} to publish immediately without transaction awareness.
 * <p>
 * <b>How it works:</b>
 * <ol>
 *   <li>Checks if a transaction is active via {@link TransactionSupport#isTransactionActive()}</li>
 *   <li>If active and synchronization is available, registers a
 *       {@link TransactionSupport.TransactionCallback} to publish after commit; if the
 *       transaction cannot be observed (no synchronization), returns a failed
 *       future instead of publishing too early</li>
 *   <li>After commit, the publication runs on a separate thread so that a JDBC
 *       event-store write does not reuse the completed transaction's bound connection;
 *       the saved row becomes visible before the event is delivered</li>
 *   <li>If not active, publishes immediately</li>
 * </ol>
 * <p>
 * Publication failures — synchronous, asynchronous and transaction rollback —
 * are reported as {@link EventPublisherException} through the returned future.
 * <p>
 * <b>Important: Thread safety and transaction boundaries</b>
 * <p>
 * When using inside a {@code @Transactional} method, DO NOT call blocking operations like
 * {@code .join()} or {@code .get()} on the returned Future. This will cause a deadlock because:
 * <ul>
 *   <li>The transaction cannot commit until the method completes</li>
 *   <li>The future cannot complete until after the transaction commits (via afterCommit)</li>
 * </ul>
 * <p>
 * <b>Incorrect usage (causes deadlock):</b>
 * <pre>{@code
 * @Transactional
 * public void processOrder(Order order) {
 *     orderRepository.save(order);
 *     if (publisher.publish(new OrderCreatedEvent(order)).join().isAllSuccess()) {
 *         outboxService.delete(order.getId());
 *     }
 * }
 * }</pre>
 * <p>
 * <b>Correct usage:</b>
 * <pre>{@code
 * // CORRECT - non-blocking, callback runs AFTER transaction commits
 * publisher.publish(event).thenAccept(results -> {
 *     // This callback executes in a separate thread AFTER transaction commits
 *     if (results.isAllSuccess()) {
 *         outboxService.delete(entity.getId());
 *     }
 * });
 * }</pre>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 * @see ChannelEventPublisher
 * @see TransactionSupport
 */
public class TransactionalEventPublisher implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(TransactionalEventPublisher.class);

    /**
     * Executor for work that must run outside the committing thread.
     * <p>
     * The transaction framework keeps transaction resources bound to the committing
     * thread until {@code afterCompletion}. Publishing on that thread would make a
     * JDBC event-store write reuse the already-completed transaction connection,
     * so the saved row would not be visible to a consumer that acknowledges the
     * event immediately. A separate thread has no transaction context and
     * therefore uses an independent, auto-committed connection.
     */
    private final Executor deferredExecutor;

    private final EventPublisher origin;

    private final TransactionSupport transactionSupport;

    /**
     * Creates the transactional decorator.
     * <p>
     * Since 2.0.0 a {@link TransactionSupport} is required: the publisher no longer
     * talks to a concrete transaction framework. There is deliberately no overload
     * defaulting to {@link TransactionSupport#none()} — it would silently turn the
     * decorator into a pass-through publisher that never defers.
     *
     * @param origin             the delegate publisher to wrap
     * @param deferredExecutor   executor for after-commit publication (must not be null)
     * @param transactionSupport transaction observer and callback registrar (must not be null)
     * @since 2.0.0
     */
    public TransactionalEventPublisher(EventPublisher origin,
                                       Executor deferredExecutor,
                                       TransactionSupport transactionSupport) {
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
        this.deferredExecutor = Objects.requireNonNull(deferredExecutor, "deferredExecutor must not be null");
        this.transactionSupport = Objects.requireNonNull(transactionSupport, "transactionSupport must not be null");
    }

    @Override
    public CompletableFuture<SendResults> publish(Event event) {
        if (transactionSupport.isTransactionActive()) {
            return publishAfterCommit(event);
        }
        return publishImmediately(event);
    }

    /**
     * Defers the event until the active transaction commits.
     * <p>
     * An active transaction does not always provide synchronization: a
     * transaction managed outside a {@code PlatformTransactionManager} (for
     * example, a manually begun JDBC transaction) has no commit callback to
     * publish from. Publishing immediately could announce changes that never
     * commit, so the "always a future" contract is kept by returning a failed
     * future instead of throwing synchronously or publishing too early.
     *
     * @param event the event to publish
     * @return a future completed after commit, or failed when the transaction
     *         cannot be observed
     */
    private CompletableFuture<SendResults> publishAfterCommit(Event event) {
        if (!transactionSupport.isSynchronizationAvailable()) {
            String message = "Transaction is active but synchronization is not available; "
                    + "cannot defer event publication until commit";
            log.error("{} for event {}", message, event.type().getSimpleName());
            return CompletableFuture.failedFuture(new EventPublisherException(message));
        }
        CompletableFuture<SendResults> resultFuture = new CompletableFuture<>();
        try {
            transactionSupport.register(
                    new DeferredPublicationCallback(resultFuture,
                            () -> publishDeferred(resultFuture, event), deferredExecutor));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(new EventPublisherException(
                    "Failed to register transaction synchronization for event publication", e));
        }
        log.debug("Transaction active, deferred publishing for event {}", event.type().getSimpleName());
        return resultFuture;
    }

    /**
     * Publishes without a transaction, keeping the "always a future" contract.
     *
     * @param event the event to publish
     * @return the origin future, or a failed future when the origin throws
     */
    private CompletableFuture<SendResults> publishImmediately(Event event) {
        try {
            return origin.publish(event);
        } catch (RuntimeException e) {
            // Keep the "always a CompletableFuture" contract even when the
            // delegate throws before it can return a future.
            return CompletableFuture.failedFuture(
                    new EventPublisherException("Event publication failed synchronously", e));
        }
    }

    private void publishDeferred(CompletableFuture<SendResults> resultFuture, Event event) {
        origin.publish(event).whenComplete((results, error) -> {
            if (error != null) {
                resultFuture.completeExceptionally(
                        PublisherExceptions.asPublisherException("Deferred event publication failed", error));
                return;
            }
            resultFuture.complete(results);
        });
    }

    /**
     * Completes the deferred publication future on transaction commit/rollback.
     * <p>
     * Transaction frameworks may swallow exceptions thrown from {@code afterCommit}
     * (they only log them), so any synchronous publication failure must be
     * translated into an exceptional completion; otherwise the caller would
     * block forever.
     */
    private static final class DeferredPublicationCallback implements TransactionSupport.TransactionCallback {

        private final CompletableFuture<SendResults> resultFuture;
        private final Runnable publishAction;
        private final Executor deferredExecutor;

        private DeferredPublicationCallback(CompletableFuture<SendResults> resultFuture,
                                            Runnable publishAction,
                                            Executor deferredExecutor) {
            this.resultFuture = resultFuture;
            this.publishAction = publishAction;
            this.deferredExecutor = deferredExecutor;
        }

        @Override
        public void afterCommit() {
            deferredExecutor.execute(() -> {
                try {
                    publishAction.run();
                } catch (Exception e) {
                    log.error("Deferred event publication failed after transaction commit", e);
                    resultFuture.completeExceptionally(
                            new EventPublisherException("Deferred event publication failed", e));
                }
            });
        }

        @Override
        public void afterCompletion(TransactionSupport.CompletionStatus status) {
            if (status != TransactionSupport.CompletionStatus.COMMITTED) {
                resultFuture.completeExceptionally(new EventPublisherException(
                        "Transaction was not committed (status: " + status + "), event publication aborted"));
            }
        }
    }
}