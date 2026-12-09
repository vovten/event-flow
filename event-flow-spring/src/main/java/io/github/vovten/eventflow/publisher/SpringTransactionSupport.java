package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Spring adapter for the core {@link TransactionSupport} SPI, backed by
 * {@link TransactionSynchronizationManager}.
 * <p>
 * Maps Spring transaction state and synchronization callbacks onto the
 * framework-neutral contract so {@link TransactionalEventPublisher} and
 * {@link OutboxTransactionalEventPublisher} (core classes) keep their exact
 * Spring semantics without a compile-time Spring dependency in core.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class SpringTransactionSupport implements TransactionSupport {

    /**
     * Shared stateless instance.
     */
    public static final SpringTransactionSupport INSTANCE = new SpringTransactionSupport();

    private SpringTransactionSupport() {
    }

    @Override
    public boolean isTransactionActive() {
        return TransactionSynchronizationManager.isActualTransactionActive();
    }

    @Override
    public boolean isSynchronizationAvailable() {
        return TransactionSynchronizationManager.isSynchronizationActive();
    }

    @Override
    public void register(TransactionCallback callback) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                callback.afterCommit();
            }

            @Override
            public void afterCompletion(int status) {
                callback.afterCompletion(switch (status) {
                    case STATUS_COMMITTED -> CompletionStatus.COMMITTED;
                    case STATUS_ROLLED_BACK -> CompletionStatus.ROLLED_BACK;
                    default -> CompletionStatus.UNKNOWN;
                });
            }
        });
    }
}