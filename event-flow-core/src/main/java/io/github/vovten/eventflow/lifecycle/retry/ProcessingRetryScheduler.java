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
 * Scheduled durable retries for the {@link RetryKind#PROCESSING} domain.
 * <p>
 * The scheduler reads due {@code PROCESSING} rows, claims them optimistically
 * and re-publishes the stored event with the {@code PROCESSING} retry context.
 * Durable processing retries re-run all handlers, so handlers must be
 * idempotent.
 * <p>
 * The row stays {@link RetryState#IN_PROGRESS} until a {@code SuccessAck} or
 * {@code FailureAck} is routed to the {@link LifecycleRepository}. If the lease
 * expires, the scheduler returns the row to {@link RetryState#PENDING} with the
 * next attempt and a jittered exponential backoff. When
 * {@link ProcessingRetryOptions#maxRetries()} is exhausted, the row and the
 * event are dead-lettered.
 * <p>
 * A processing retry is deferred while a {@code DELIVERY} row for the same
 * event is {@link RetryState#IN_PROGRESS}: the in-flight delivery re-publish is
 * itself a dispatch and provides the next processing attempt.
 * <p>
 * Attempt numbers are 1-based and count the original publish. The row stores
 * the last attempted number; each scheduler publish uses {@code attempt + 1}.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class ProcessingRetryScheduler extends AbstractRetryScheduler {

    /**
     * Creates a processing retry scheduler with its own support object.
     *
     * @param retryStore          durable retry store
     * @param eventStore          event store holding the payloads
     * @param lifecycleRepository transactional lifecycle facade for dead-lettering
     * @param publisher           publisher used to re-publish stored events
     * @param options             scheduler options
     */
    public ProcessingRetryScheduler(EventRetryStore retryStore,
                                    EventStore eventStore,
                                    LifecycleRepository lifecycleRepository,
                                    EventPublisher publisher,
                                    ProcessingRetryOptions options) {
        this(new RetrySchedulerSupport(retryStore, lifecycleRepository,
                        "processing-retry-" + UUID.randomUUID()),
                eventStore, publisher, options);
    }

    /**
     * Creates a processing retry scheduler with a shared support object.
     *
     * @param support    shared scheduler support
     * @param eventStore event store holding the payloads
     * @param publisher  publisher used to re-publish stored events
     * @param options    scheduler options
     */
    public ProcessingRetryScheduler(RetrySchedulerSupport support,
                                    EventStore eventStore,
                                    EventPublisher publisher,
                                    ProcessingRetryOptions options) {
        super(support, eventStore, publisher, options, "processing-retry-scheduler");
    }

    @Override
    protected RetryKind retryKind() {
        return RetryKind.PROCESSING;
    }

    @Override
    protected String domain() {
        return "processing";
    }

    @Override
    protected boolean shouldDefer(RetryTask task) {
        return support().find(task.eventId(), RetryKind.DELIVERY)
                .filter(row -> row.state() == RetryState.IN_PROGRESS)
                .isPresent();
    }

    @Override
    protected String deferralDescription() {
        return "a delivery retry is in flight";
    }

    @Override
    protected RetryReason ackTimeoutReason() {
        return RetryReason.PROCESSING_TIMEOUT;
    }

    @Override
    protected String ackTimeoutDescription() {
        return "no final ack within";
    }

    @Override
    protected String successSuffix() {
        return "; awaiting final ack";
    }
}
