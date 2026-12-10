package io.github.vovten.eventflow.publisher;

/**
 * Delivery strategy for transactional outbox publishing.
 * <p>
 * Both modes share the same durability model: the event row is committed
 * atomically with the business transaction, and the relay (watchdog + delivery
 * retry) never stops being a backstop. The difference is the fast path:
 * {@link #IMMEDIATE} dispatches through an after-commit callback (low latency,
 * requires {@code TransactionSupport}), {@link #POLLING} does not dispatch on
 * publish at all and leaves delivery entirely to the relay (works on any stack,
 * at the cost of latency).
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public enum OutboxMode {
    /**
     * Persist the intent inside the business transaction and dispatch after
     * commit via {@code TransactionSupport}; the relay only covers the crash
     * window between commit and dispatch.
     */
    IMMEDIATE,
    /**
     * Persist the intent inside the business transaction and do not dispatch on
     * publish; the relay (watchdog + delivery retry scheduler) delivers
     * committed rows. Requires no transaction adapter, at the cost of
     * delivery latency bounded by the relay cadence. Publish futures complete
     * with the fact of persistence — before commit and before delivery.
     */
    POLLING
}