package io.github.vovten.eventflow.lifecycle.retry;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;

import java.util.UUID;

/**
 * Scheduled durable retries for the {@link RetryKind#DELIVERY} domain.
 * <p>
 * The scheduler reads due {@code DELIVERY} rows from the retry store, claims
 * them optimistically and re-publishes the stored event with the
 * {@code DELIVERY} retry context. The row stays {@link RetryState#IN_PROGRESS}
 * until an {@code AcceptedAck} removes it. If the lease expires first, the row
 * is returned to {@link RetryState#PENDING} with an incremented attempt. When
 * {@link DeliveryRetryOptions#maxRetries()} is exhausted, the row and the event
 * are dead-lettered through the {@link LifecycleRepository}.
 * <p>
 * The scheduler only selects {@code DELIVERY} rows. It never scans
 * {@code event_store} by status, so
 * {@link io.github.vovten.eventflow.lifecycle.store.EventStatus#ACCEPTED} events
 * are not retried by the delivery layer.
 * <p>
 * When a processing retry is also pending or in progress for the same event,
 * delivery defers to it: a processing re-publish is itself a delivery, so this
 * avoids a duplicate publish. Attempt numbers are 1-based and count the
 * original publish; each scheduler publish uses {@code attempt + 1}.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class DeliveryRetryScheduler extends AbstractRetryScheduler {

    /**
     * Creates a delivery retry scheduler with its own support object.
     *
     * @param retryStore          durable retry store
     * @param eventStore          event store holding the payloads
     * @param lifecycleRepository transactional lifecycle facade for dead-lettering
     * @param publisher           publisher used to re-publish stored events
     * @param options             scheduler options
     */
    public DeliveryRetryScheduler(EventRetryStore retryStore,
                                  EventStore eventStore,
                                  LifecycleRepository lifecycleRepository,
                                  EventPublisher publisher,
                                  DeliveryRetryOptions options) {
        this(new RetrySchedulerSupport(retryStore, lifecycleRepository,
                        "delivery-retry-" + UUID.randomUUID()),
                eventStore, publisher, options);
    }

    /**
     * Creates a delivery retry scheduler with a shared support object.
     *
     * @param support   shared scheduler support
     * @param eventStore event store holding the payloads
     * @param publisher  publisher used to re-publish stored events
     * @param options    scheduler options
     */
    public DeliveryRetryScheduler(RetrySchedulerSupport support,
                                  EventStore eventStore,
                                  EventPublisher publisher,
                                  DeliveryRetryOptions options) {
        super(support, eventStore, publisher, options, "delivery-retry-scheduler");
    }

    @Override
    protected RetryKind retryKind() {
        return RetryKind.DELIVERY;
    }

    @Override
    protected String domain() {
        return "delivery";
    }

    @Override
    protected boolean shouldDefer(RetryTask task) {
        return support().find(task.eventId(), RetryKind.PROCESSING)
                .filter(row -> row.state() == RetryState.PENDING
                        || row.state() == RetryState.IN_PROGRESS)
                .isPresent();
    }

    @Override
    protected String deferralDescription() {
        return "a processing retry is active";
    }

    @Override
    protected RetryReason ackTimeoutReason() {
        return RetryReason.ACK_TIMEOUT;
    }

    @Override
    protected String ackTimeoutDescription() {
        return "no AcceptedAck within";
    }

    @Override
    protected String successSuffix() {
        return "";
    }
}
