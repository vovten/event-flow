package io.github.vovten.eventflow.lifecycle.retry;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.retry.RetryKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Bridges the legacy manual retry flag into the durable retry machinery.
 * <p>
 * Operators still trigger a manual retry with
 * {@code UPDATE event_store SET retry = TRUE}. With the two-domain schedulers
 * auto-configured, nothing consumes that flag anymore. This bridge scans
 * flagged events of its service and, for each one, performs an atomic
 * transition:
 * <ul>
 *   <li>the event moves to {@code NEW} preserving {@code retry_count};</li>
 *   <li>an {@code event_retry} row is created or revived as {@code PENDING}
 *       with {@code attempt = 1}.</li>
 * </ul>
 * The {@code retry} flag itself is not cleared by the bridge: the first
 * lifecycle transition to a non-{@code NEW} status clears it. An
 * {@code IN_PROGRESS} retry row is never touched, so a concurrent scheduler
 * claim cannot cause duplicate work.
 * <p>
 * The work is delegated to {@link LifecycleRepository}; the bridge is only a
 * periodic scanner.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class ManualRetryFlagBridge implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ManualRetryFlagBridge.class);

    private final EventStore eventStore;
    private final LifecycleRepository repository;
    private final ManualRetryFlagOptions options;
    private final ScheduledExecutorService scheduler;

    /**
     * Creates a bridge.
     *
     * @param eventStore event store to scan
     * @param repository transactional lifecycle facade
     * @param options    bridge options
     */
    public ManualRetryFlagBridge(EventStore eventStore,
                                 LifecycleRepository repository,
                                 ManualRetryFlagOptions options) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "manual-retry-flag-bridge");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Starts periodic bridge cycles.
     */
    public void start() {
        scheduler.scheduleWithFixedDelay(
                SchedulerGuard.guard("manual-retry-flag-bridge", this::bridgeCycle),
                options.interval().toMillis(),
                options.interval().toMillis(),
                TimeUnit.MILLISECONDS
        );
        log.info("Manual retry flag bridge started: interval={}, batchSize={}, "
                        + "deliveryEnabled={}, processingEnabled={}",
                options.interval(), options.batchSize(),
                options.deliveryEnabled(), options.processingEnabled());
    }

    /**
     * Stops the bridge gracefully.
     */
    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Manual retry flag bridge stopped");
    }

    /**
     * Performs a single bridge cycle.
     */
    void bridgeCycle() {
        List<StoredEvent> flagged = eventStore.findManualRetryFlagged(
                options.service(), options.batchSize());
        for (StoredEvent event : flagged) {
            try {
                repository.ensureManualRetryFromFlag(
                        event.eventId(), options.service(), retryKindFor(event));
            } catch (RuntimeException e) {
                log.error("Failed to bridge manual retry flag for event {}",
                        event.eventId(), e);
            }
        }
    }

    private RetryKind retryKindFor(StoredEvent event) {
        if (!options.processingEnabled()) {
            return RetryKind.DELIVERY;
        }
        if (!options.deliveryEnabled()) {
            return RetryKind.PROCESSING;
        }
        return event.status() == EventStatus.PUBLISHED
                ? RetryKind.DELIVERY
                : RetryKind.PROCESSING;
    }

    @Override
    public void close() {
        stop();
    }
}
