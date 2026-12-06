package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * Coalesces acknowledgment database writes into JDBC batches.
 * <p>
 * Each ack that passed the service, stale and attempt filters is submitted as
 * an {@link AckWrite}. A bounded queue applies backpressure: {@link #submit}
 * blocks while the queue is full. A worker flushes a batch when it reaches
 * {@link AckDbBatchingOptions#maxBatchSize()} or when
 * {@link AckDbBatchingOptions#flushInterval()} elapses.
 * <p>
 * When a batch fails, the transaction is rolled back by the repository and the
 * batch is retried per item through the current repository methods, isolating a
 * poisoned row. Acks submitted after {@link #close()} are applied
 * synchronously; a failure there is logged and never propagates to the
 * dispatcher.
 * <p>
 * With more than one worker, writes are sharded by event id so all writes for
 * one event land on the same worker and per-event ordering is preserved.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class AckWriteBatcher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AckWriteBatcher.class);

    private static final long ENQUEUE_POLL_MILLIS = 100L;
    private static final long SHUTDOWN_JOIN_MILLIS = 10_000L;

    private final LifecycleRepository repository;
    private final AckDbBatchingOptions options;
    private final List<Worker> workers;
    private final Object lifecycleMonitor = new Object();
    private final LongAdder batches = new LongAdder();
    private final LongAdder acks = new LongAdder();
    private final LongAdder fallbackItems = new LongAdder();
    private final LongAdder failedItems = new LongAdder();
    private volatile boolean closed;

    /**
     * Creates and starts the batcher.
     *
     * @param repository transactional lifecycle repository
     * @param options    batching options
     */
    public AckWriteBatcher(LifecycleRepository repository, AckDbBatchingOptions options) {
        this.repository = Objects.requireNonNull(repository, "repository must not be null");
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.workers = new ArrayList<>(options.workers());
        for (int i = 0; i < options.workers(); i++) {
            workers.add(new Worker(i));
        }
    }

    /**
     * Submits an acknowledgment write for batched persistence.
     * <p>
     * Blocks while the queue is full (backpressure). After {@link #close()}
     * the write is applied synchronously.
     *
     * @param write the write to persist
     */
    public void submit(AckWrite write) {
        Objects.requireNonNull(write, "write must not be null");
        synchronized (lifecycleMonitor) {
            if (!closed) {
                workerFor(write.eventId()).enqueue(write);
                return;
            }
        }
        applySynchronously(write);
    }

    /**
     * Flushes queued writes and stops the workers.
     */
    @Override
    public void close() {
        synchronized (lifecycleMonitor) {
            if (closed) {
                return;
            }
            closed = true;
        }
        for (Worker worker : workers) {
            worker.stop();
        }
        log.debug("Ack write batcher closed: batches={}, acks={}, fallbackItems={}, failedItems={}",
                batches.sum(), acks.sum(), fallbackItems.sum(), failedItems.sum());
    }

    /**
     * Returns the total number of writes currently queued across workers.
     *
     * @return queued write count
     */
    public int queueDepth() {
        int depth = 0;
        for (Worker worker : workers) {
            depth += worker.queue.size();
        }
        return depth;
    }

    /**
     * @return number of successfully applied batches
     */
    public long appliedBatches() {
        return batches.sum();
    }

    /**
     * @return number of writes applied through a batch
     */
    public long appliedAcks() {
        return acks.sum();
    }

    /**
     * @return number of writes routed through the per-item fallback
     */
    public long fallbackItems() {
        return fallbackItems.sum();
    }

    private Worker workerFor(UUID eventId) {
        if (workers.size() == 1) {
            return workers.getFirst();
        }
        int shard = Math.floorMod(eventId.hashCode(), workers.size());
        return workers.get(shard);
    }

    private void applyBatch(List<AckWrite> batch) {
        try {
            int applied = repository.applyAckBatch(batch);
            batches.increment();
            acks.add(applied);
        } catch (RuntimeException e) {
            log.warn("Ack write batch of {} item(s) failed; retrying per item: {}",
                    batch.size(), e.getMessage());
            for (AckWrite write : batch) {
                applySynchronously(write);
            }
        }
    }

    private void applySynchronously(AckWrite write) {
        fallbackItems.increment();
        try {
            switch (write) {
                case HandledWrite handled ->
                        repository.tryOnHandled(handled.eventId(), handled.attempt());
                case AcceptedWrite accepted -> repository.tryOnAccepted(
                        accepted.eventId(), accepted.attempt(), accepted.service(),
                        accepted.processingDeadline());
            }
        } catch (RuntimeException e) {
            failedItems.increment();
            log.error("Failed to apply ack write for event {} synchronously",
                    write.eventId(), e);
        }
    }

    /**
     * One sharded worker with its own bounded queue and virtual thread.
     */
    private final class Worker {

        private final int index;
        private final BlockingQueue<AckWrite> queue;
        private final Thread thread;
        private volatile boolean stopped;

        private Worker(int index) {
            this.index = index;
            this.queue = new LinkedBlockingQueue<>(options.queueCapacity());
            this.thread = Thread.ofVirtual()
                    .name("event-flow-ack-db-batcher-" + index)
                    .start(this::run);
        }

        private void enqueue(AckWrite write) {
            while (!stopped) {
                try {
                    if (queue.offer(write, ENQUEUE_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                        return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            applySynchronously(write);
        }

        private void stop() {
            stopped = true;
            thread.interrupt();
            try {
                thread.join(SHUTDOWN_JOIN_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (thread.isAlive()) {
                log.warn("Ack write batcher worker {} did not stop within {} ms; "
                                + "{} write(s) may remain unflushed",
                        index, SHUTDOWN_JOIN_MILLIS, queue.size());
            }
        }

        private void run() {
            while (!stopped || !queue.isEmpty()) {
                AckWrite first;
                try {
                    first = queue.poll(options.flushInterval().toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    // close() interrupts the worker; the loop condition drains
                    // anything still queued before exiting.
                    continue;
                }
                if (first == null) {
                    continue;
                }
                applyBatch(fillBatch(first));
            }
            drainRemaining();
        }

        /**
         * Collects the first write and waits up to {@code flushInterval} for
         * more writes, capped at {@code maxBatchSize}. Under load the batch
         * fills up quickly; at low load a single write waits at most one
         * interval before it is flushed.
         *
         * @param first the write that woke the worker
         * @return the collected batch, never empty
         */
        private List<AckWrite> fillBatch(AckWrite first) {
            List<AckWrite> batch = new ArrayList<>(options.maxBatchSize());
            batch.add(first);
            long deadline = System.nanoTime() + options.flushInterval().toNanos();
            while (batch.size() < options.maxBatchSize() && !stopped) {
                long waitNanos = deadline - System.nanoTime();
                if (waitNanos <= 0) {
                    break;
                }
                AckWrite next;
                try {
                    next = queue.poll(waitNanos, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    break;
                }
                if (next == null) {
                    break;
                }
                batch.add(next);
            }
            return batch;
        }

        private void drainRemaining() {
            List<AckWrite> remaining = new ArrayList<>();
            queue.drainTo(remaining);
            for (int from = 0; from < remaining.size(); from += options.maxBatchSize()) {
                int to = Math.min(from + options.maxBatchSize(), remaining.size());
                applyBatch(remaining.subList(from, to));
            }
        }
    }
}
