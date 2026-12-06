package io.github.vovten.eventflow.util;

import java.util.concurrent.Executor;

/**
 * Shared fallback executor for blocking lifecycle-store work.
 * <p>
 * The lifecycle publisher and the transactional outbox used to run every store
 * update and every deferred dispatch on {@link java.util.concurrent.Executors#newCachedThreadPool()}.
 * Under load that creates one platform thread per event: the thread count grows
 * without bound and thousands of threads contend for a small JDBC pool.
 * <p>
 * This class delegates to {@link BlockingTaskExecutor}: it starts a named
 * virtual thread per task (cheap parking) and uses a shared semaphore to bound
 * the number of concurrent blocking database operations.
 * <p>
 * Spring users configure the bound through
 * {@code event-flow.publisher.db-executor.parallelism}. The
 * {@code event-flow.db-executor.parallelism} system property remains as a
 * fallback for core and non-Spring applications. The default is
 * {@value #DEFAULT_PARALLELISM}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 * @see BlockingTaskExecutor
 */
public final class DbExecutors {

    /**
     * Default number of concurrent blocking database tasks.
     */
    public static final int DEFAULT_PARALLELISM = BlockingTaskExecutor.DEFAULT_PARALLELISM;

    /**
     * System property that overrides the default parallelism for core and
     * non-Spring applications.
     */
    public static final String PARALLELISM_PROPERTY = "event-flow.db-executor.parallelism";

    private DbExecutors() {
    }

    /**
     * Returns an executor whose virtual threads use the given name prefix.
     *
     * @param threadPrefix prefix for the virtual thread names (must not be null)
     * @return executor that bounds blocking database work
     */
    public static Executor executor(String threadPrefix) {
        return defaultExecutor().named(threadPrefix);
    }

    /**
     * Returns the configured parallelism (for diagnostics and tests).
     *
     * @return maximum number of concurrent blocking tasks
     */
    public static int parallelismLimit() {
        return defaultExecutor().parallelism();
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

    private static BlockingTaskExecutor defaultExecutor() {
        return DefaultHolder.INSTANCE;
    }

    private static final class DefaultHolder {
        private static final BlockingTaskExecutor INSTANCE = new BlockingTaskExecutor(parallelism());
    }
}
