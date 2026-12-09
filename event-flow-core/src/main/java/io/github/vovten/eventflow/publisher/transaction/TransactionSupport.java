package io.github.vovten.eventflow.publisher.transaction;

/**
 * Framework-neutral SPI for observing the current transaction and registering
 * after-commit callbacks.
 * <p>
 * Transactional decorators ({@code TransactionalEventPublisher},
 * {@code OutboxTransactionalEventPublisher}) live in core and must not depend on
 * a concrete transaction framework: Spring wiring passes
 * {@code SpringTransactionSupport}, other stacks (Micronaut, Quarkus, plain JDBC,
 * JTA) provide their own adapter.
 * <p>
 * The support is a <b>latency accelerator, not a correctness guarantee</b>: durable
 * outbox correctness comes from persisting intent inside the business transaction
 * plus the relay/watchdog. A stack without observable transactions can use
 * {@link TransactionSupport#none()} and rely on polling.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public interface TransactionSupport {

    /**
     * Tells whether a transaction is currently active on the calling thread.
     *
     * @return {@code true} when a transaction is active
     */
    boolean isTransactionActive();

    /**
     * Tells whether the framework can register completion callbacks for the
     * active transaction. A transaction may be active without synchronization
     * (for example, a manually begun JDBC transaction): callbacks cannot fire,
     * so deferring publication would lose the event.
     *
     * @return {@code true} when callbacks can be registered
     */
    boolean isSynchronizationAvailable();

    /**
     * Registers a callback invoked when the active transaction completes.
     *
     * @param callback the callback to register (must not be null)
     * @throws IllegalStateException when no transaction support is configured
     */
    void register(TransactionCallback callback);

    /**
     * Returns support for stacks without an observable transaction model: no
     * transaction is ever reported as active, so decorated publishers simply
     * publish immediately.
     *
     * @return the shared no-op instance
     * @since 2.0.0
     */
    static TransactionSupport none() {
        return NoTransactionSupport.INSTANCE;
    }

    /**
     * Callback invoked by the transaction framework when a transaction completes.
     *
     * @author Vladimir Aleshkov
     * @since 2.0.0
     */
    interface TransactionCallback {

        /**
         * Invoked after a successful commit.
         */
        default void afterCommit() {
        }

        /**
         * Invoked after the transaction completes with the given status, including
         * commits (so implementations can cross-check the outcome).
         *
         * @param status the commit outcome
         */
        default void afterCompletion(CompletionStatus status) {
        }
    }

    /**
     * Transaction commit outcome, independent of any framework's status codes.
     *
     * @author Vladimir Aleshkov
     * @since 2.0.0
     */
    enum CompletionStatus {
        /**
         * The transaction committed.
         */
        COMMITTED,
        /**
         * The transaction rolled back.
         */
        ROLLED_BACK,
        /**
         * The commit outcome is unknown or violated the contract.
         */
        UNKNOWN
    }
}