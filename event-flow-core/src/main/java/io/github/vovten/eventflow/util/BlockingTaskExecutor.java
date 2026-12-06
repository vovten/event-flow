package io.github.vovten.eventflow.util;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Bounded executor for blocking tasks that runs each task on a named virtual thread.
 * <p>
 * The executor is intended for publisher-side database work: lifecycle-store
 * updates, after-commit dispatch and other blocking JDBC calls. A shared
 * {@link Semaphore} caps the number of tasks that may block at the same time,
 * while virtual threads keep the cost of waiting low. The bound should be close
 * to the size of the JDBC connection pool: a much larger value only queues
 * virtual threads on the pool, and a much smaller value leaves connections
 * idle.
 * <p>
 * Every {@link #named(String)} call returns a new view over the same permit
 * budget, so several publisher components can share one configured limit while
 * keeping distinct thread-name prefixes.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class BlockingTaskExecutor {

    /**
     * Default number of concurrent blocking tasks.
     */
    public static final int DEFAULT_PARALLELISM = 32;

    private final int parallelism;
    private final Semaphore permits;
    private final AtomicLong taskIds = new AtomicLong();

    /**
     * Creates an executor with the given concurrency limit.
     *
     * @param parallelism maximum number of concurrent blocking tasks (must be at least 1)
     * @throws IllegalArgumentException when {@code parallelism} is less than 1
     */
    public BlockingTaskExecutor(int parallelism) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("parallelism must be >= 1, got " + parallelism);
        }
        this.parallelism = parallelism;
        this.permits = new Semaphore(parallelism);
    }

    /**
     * Returns the configured concurrency limit.
     *
     * @return maximum number of concurrent blocking tasks
     */
    public int parallelism() {
        return parallelism;
    }

    /**
     * Returns a view of this executor whose virtual threads use the given name prefix.
     * <p>
     * The returned executor shares the concurrency limit of this instance. It is
     * safe to call this method once per component and reuse the returned
     * executor for all of that component's tasks.
     *
     * @param threadPrefix prefix for the virtual thread names (must not be null)
     * @return executor that bounds blocking work and names its threads
     */
    public Executor named(String threadPrefix) {
        Objects.requireNonNull(threadPrefix, "threadPrefix must not be null");
        return task -> start(threadPrefix, Objects.requireNonNull(task, "task must not be null"));
    }

    private void start(String threadPrefix, Runnable task) {
        Thread.ofVirtual()
                .name(threadPrefix + "-" + taskIds.incrementAndGet())
                .start(() -> {
                    permits.acquireUninterruptibly();
                    try {
                        task.run();
                    } finally {
                        permits.release();
                    }
                });
    }
}
