package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.LongAdder;

/**
 * Coalesces lifecycle database writes (acknowledgments and publish results)
 * into JDBC batches.
 * <p>
 * Each acknowledgment that passed the service filter and each successful
 * lifecycle-managed publish is submitted as an {@link AckWrite}. A bounded
 * queue applies backpressure: {@link #submit} blocks while the queue is full.
 * A worker flushes a batch when it reaches
 * {@link AckDbBatchingOptions#maxBatchSize()} or when
 * {@link AckDbBatchingOptions#flushInterval()} elapses.
 * <p>
 * When a batch fails, the transaction is rolled back by the repository and each
 * write is reapplied through {@link LifecycleRepository#applyAckBatch(List)},
 * isolating a poisoned row while repeating the stale-ack check. Acks submitted
 * after {@link #close()} are applied synchronously; a failure there is logged
 * and never propagates to the dispatcher.
 * <p>
 * With more than one worker, writes are sharded by event id so all writes for
 * one event land on the same worker and per-event ordering is preserved.
 * <p>
 * {@link #drain(UUID)} exposes that ordering to callers that must perform a
 * lifecycle transition synchronously: it queues a barrier behind the writes
 * already pending for one event and waits until the worker has applied them.
 * Without the barrier a queued write could be flushed <em>after</em> a
 * synchronous transition and silently revert it, because the conditional
 * source sets accept both {@code NEW} and {@code FAILED}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class AckWriteBatcher implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AckWriteBatcher.class);

    private static final long ENQUEUE_POLL_MILLIS = 100L;
    private static final long SHUTDOWN_JOIN_MILLIS = 10_000L;

    /**
     * Upper bound for {@link #drain(UUID)}. A barrier normally completes within
     * one {@link AckDbBatchingOptions#flushInterval()}; the bound only protects
     * the caller from an unbounded wait when the worker makes no progress, for
     * example when the database stalls.
     */
    private static final Duration DRAIN_TIMEOUT = Duration.ofSeconds(2);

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
     * Submits a lifecycle write for batched persistence.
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
     * Waits until every write already queued for the given event has been
     * applied.
     * <p>
     * A barrier item is queued on the same shard as the event, so the worker
     * applies it strictly after the writes submitted before it. This makes the
     * batched writes visible to a caller that is about to perform a
     * synchronous transition for the same event.
     * <p>
     * The method is a no-op once the batcher is closed (queued writes have been
     * flushed and later submissions are applied synchronously) and inside the
     * worker thread itself, where waiting would deadlock the barrier.
     * <p>
     * The wait fails open: a {@code false} result does not stop the caller, it
     * only means the ordering could not be guaranteed within the timeout, so a
     * write flushed later may still arrive after the caller's own transition.
     *
     * @param eventId the event whose queued writes must be applied first
     * @return {@code true} if no write for the event can still be pending,
     *         {@code false} if the barrier could not be reached
     */
    public boolean drain(UUID eventId) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Worker worker = workerFor(eventId);
        if (closed) {
            return true;
        }
        if (Thread.currentThread() == worker.thread) {
            log.warn("Ack write barrier requested for event {} from the batcher worker "
                    + "thread itself; skipping the wait to avoid a self-deadlock", eventId);
            return false;
        }
        CompletableFuture<Void> reached = new CompletableFuture<>();
        if (!worker.enqueueBarrier(reached)) {
            return true;
        }
        try {
            reached.get(DRAIN_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException e) {
            log.warn("Ack write barrier for event {} timed out after {} ms; writes queued "
                            + "for this event may still be pending",
                    eventId, DRAIN_TIMEOUT.toMillis());
            return false;
        } catch (ExecutionException e) {
            log.warn("Ack write barrier for event {} failed: {}", eventId, e.getMessage());
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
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
            repository.applyAckBatch(List.of(write));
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
        private final BlockingQueue<Queued> queue;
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
            Queued item = new Queued(write, null);
            while (!stopped) {
                try {
                    if (queue.offer(item, ENQUEUE_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                        return;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            applySynchronously(write);
        }

        /**
         * Queues a barrier marker behind the writes already pending for the
         * shard.
         *
         * @param reached completed by the worker once every earlier item has
         *                been applied
         * @return {@code false} if the worker is stopped and nothing is pending
         */
        private boolean enqueueBarrier(CompletableFuture<Void> reached) {
            Queued barrier = new Queued(null, reached);
            while (!stopped) {
                try {
                    if (queue.offer(barrier, ENQUEUE_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                        return true;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            reached.complete(null);
            return false;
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
            while (!stopped) {
                Queued first;
                try {
                    first = queue.poll(options.flushInterval().toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    // close() interrupts the worker; drain everything queued
                    // below in max-size batches instead of one item at a time.
                    break;
                }
                if (first == null) {
                    continue;
                }
                process(fillBatch(first));
            }
            drainRemaining();
        }

        /**
         * Applies the writes of one batch and only then releases the barriers
         * it contains, so a barrier never completes before the writes queued
         * ahead of it.
         *
         * @param items queue items in arrival order
         */
        private void process(List<Queued> items) {
            List<AckWrite> writes = new ArrayList<>(items.size());
            for (Queued item : items) {
                if (item.write != null) {
                    writes.add(item.write);
                }
            }
            if (!writes.isEmpty()) {
                applyBatch(writes);
            }
            for (Queued item : items) {
                if (item.barrier != null) {
                    item.barrier.complete(null);
                }
            }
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
        private List<Queued> fillBatch(Queued first) {
            List<Queued> batch = new ArrayList<>(options.maxBatchSize());
            batch.add(first);
            if (first.barrier != null) {
                return batch;
            }
            long deadline = System.nanoTime() + options.flushInterval().toNanos();
            while (batch.size() < options.maxBatchSize() && !stopped) {
                long waitNanos = deadline - System.nanoTime();
                if (waitNanos <= 0) {
                    break;
                }
                Queued next;
                try {
                    next = queue.poll(waitNanos, TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    break;
                }
                if (next == null) {
                    break;
                }
                batch.add(next);
                if (next.barrier != null) {
                    // Writes queued after the barrier must be applied after it.
                    break;
                }
            }
            return batch;
        }

        private void drainRemaining() {
            List<Queued> remaining = new ArrayList<>();
            queue.drainTo(remaining);
            for (int from = 0; from < remaining.size(); from += options.maxBatchSize()) {
                int to = Math.min(from + options.maxBatchSize(), remaining.size());
                process(remaining.subList(from, to));
            }
        }
    }

    /**
     * Queue item: either a lifecycle write or a barrier marker used by
     * {@link #drain(UUID)}.
     */
    private static final class Queued {

        private final AckWrite write;
        private final CompletableFuture<Void> barrier;

        private Queued(AckWrite write, CompletableFuture<Void> barrier) {
            this.write = write;
            this.barrier = barrier;
        }
    }
}
