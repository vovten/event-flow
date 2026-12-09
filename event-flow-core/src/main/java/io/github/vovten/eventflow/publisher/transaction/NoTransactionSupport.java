package io.github.vovten.eventflow.publisher.transaction;

/**
 * No-op {@link TransactionSupport} for stacks without an observable transaction
 * model: nothing is ever active and callback registration is rejected. Used by
 * {@link TransactionSupport#none()}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class NoTransactionSupport implements TransactionSupport {

    static final NoTransactionSupport INSTANCE = new NoTransactionSupport();

    private NoTransactionSupport() {
    }

    @Override
    public boolean isTransactionActive() {
        return false;
    }

    @Override
    public boolean isSynchronizationAvailable() {
        return false;
    }

    @Override
    public void register(TransactionCallback callback) {
        throw new IllegalStateException("No transaction support configured");
    }
}