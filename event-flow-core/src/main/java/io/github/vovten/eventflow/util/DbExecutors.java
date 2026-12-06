package io.github.vovten.eventflow.util;

import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared executor for blocking lifecycle-store work.
 * <p>
 * The lifecycle publisher and the transactional outbox used to run every store
 * update and every deferred dispatch on {@link java.util.concurrent.Executors#newCachedThreadPool()}.
 * Under load that creates one platform thread per event: the thread count grows
 * without bound and thousands of threads contend for a small JDBC pool.
 * <p>
 * This executor starts a named virtual thread per task (cheap parking) and uses
 * a shared {@link Semaphore} to bound the number of concurrent blocking
 * database operations. The bound is intentionally independent of any particular
 * connection pool: it is a safe default that keeps the JVM from creating
 * thousands of platform threads while still allowing more in-flight work than
 * a typical pool would.
 * <p>
 * The parallelism can be tuned with the
 * {@code event-flow.db-executor.parallelism} system property. The default is
 * {@value #DEFAULT_PARALLELISM}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class DbExecutors {

    /**
     * Default number of concurrent blocking database tasks.
     */
    public static final int DEFAULT_PARALLELISM = 32;

    /**
     * System property that overrides the default parallelism.
     */
    public static final String PARALLELISM_PROPERTY = "event-flow.db-executor.parallelism";

    private static final int PARALLELISM = parallelism();
    private static final Semaphore PERMITS = new Semaphore(PARALLELISM);
    private static final AtomicLong THREAD_IDS = new AtomicLong();

    private DbExecutors() {
    }

    /**
     * Returns an executor whose virtual threads use the given name prefix.
     *
     * @param threadPrefix prefix for the virtual thread names (must not be null)
     * @return executor that bounds blocking database work
     */
    public static Executor executor(String threadPrefix) {
        Objects.requireNonNull(threadPrefix, "threadPrefix must not be null");
        return task -> start(threadPrefix, task);
    }

    /**
     * Returns the configured parallelism (for diagnostics and tests).
     *
     * @return maximum number of concurrent blocking tasks
     */
    public static int parallelismLimit() {
        return PARALLELISM;
    }

    /**
     * Resolves the effective parallelism from the system property.
     *
     * @return positive parallelism value
     */
    static int parallelism() {
        String configured = System.getProperty(PARALLELISM_PROPERTY);
        if (configured == null || configured.isBlank()) {
            return DEFAULT_PARALLELISM;
        }
        try {
            int value = Integer.parseInt(configured.trim());
            return value > 0 ? value : DEFAULT_PARALLELISM;
        } catch (NumberFormatException e) {
            return DEFAULT_PARALLELISM;
        }
    }

    private static void start(String threadPrefix, Runnable task) {
        Thread.ofVirtual()
                .name(threadPrefix + "-" + THREAD_IDS.incrementAndGet())
                .start(() -> {
                    PERMITS.acquireUninterruptibly();
                    try {
                        task.run();
                    } finally {
                        PERMITS.release();
                    }
                });
    }
}
