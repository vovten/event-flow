package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Test double for {@link TransactionSupport}: records registered callbacks and
 * lets tests drive the transaction lifecycle deterministically without a framework.
 */
final class FakeTransactionSupport implements TransactionSupport {

    private final AtomicBoolean transactionActive = new AtomicBoolean(false);
    private final AtomicBoolean synchronizationAvailable = new AtomicBoolean(true);
    private final AtomicBoolean registrationFails = new AtomicBoolean(false);
    private final List<TransactionCallback> callbacks = new CopyOnWriteArrayList<>();

    @Override
    public boolean isTransactionActive() {
        return transactionActive.get();
    }

    @Override
    public boolean isSynchronizationAvailable() {
        return synchronizationAvailable.get();
    }

    @Override
    public void register(TransactionCallback callback) {
        if (registrationFails.get()) {
            throw new IllegalStateException("transaction support registration failed");
        }
        callbacks.add(callback);
    }

    /**
     * Simulates the start of an active transaction.
     */
    void beginTransaction() {
        transactionActive.set(true);
    }

    /**
     * Simulates an active transaction whose completion callbacks cannot fire.
     */
    void withoutSynchronization() {
        synchronizationAvailable.set(false);
    }

    /**
     * Makes {@link #register(TransactionCallback)} fail, simulating a broken
     * adapter or a transaction manager that rejects synchronization.
     */
    void failRegistration() {
        registrationFails.set(true);
    }

    /**
     * Fires {@code afterCommit} on every registered callback.
     */
    void fireAfterCommit() {
        for (TransactionCallback callback : callbacks) {
            callback.afterCommit();
        }
    }

    /**
     * Fires {@code afterCompletion} with the given status on every registered callback.
     *
     * @param status the commit outcome to report
     */
    void fireAfterCompletion(CompletionStatus status) {
        for (TransactionCallback callback : callbacks) {
            callback.afterCompletion(status);
        }
    }

    /**
     * Resets the fake to the "no transaction" state, dropping registered callbacks.
     */
    void reset() {
        transactionActive.set(false);
        synchronizationAvailable.set(true);
        registrationFails.set(false);
        callbacks.clear();
    }
}