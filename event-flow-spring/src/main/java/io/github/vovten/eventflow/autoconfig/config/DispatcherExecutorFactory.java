package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties.ThreadPoolConfig;

import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Creates the dispatcher executor from {@link ThreadPoolConfig}.
 * <p>
 * Virtual threads are the default. The platform-only pool fields are rejected
 * in virtual mode instead of being silently ignored, and {@code concurrency-limit}
 * is rejected in platform mode because the pool bounds concurrency there.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
final class DispatcherExecutorFactory {

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger();

    private DispatcherExecutorFactory() {
    }

    /**
     * Creates and validates the dispatcher executor.
     *
     * @param config thread pool configuration
     * @return the dispatcher executor
     * @throws IllegalStateException if the configuration is invalid
     */
    static ExecutorService create(ThreadPoolConfig config) {
        String type = normalizeType(config.getExecutorType());
        return switch (type) {
            case "virtual" -> createVirtual(config);
            case "platform" -> createPlatform(config);
            default -> throw new IllegalStateException(
                    "Unsupported event-flow.dispatcher.thread-pool.executor-type='"
                            + config.getExecutorType()
                            + "'. Allowed values: virtual, platform.");
        };
    }

    private static ExecutorService createVirtual(ThreadPoolConfig config) {
        if (config.getCoreSize() != ThreadPoolConfig.DEFAULT_CORE_SIZE
                || config.getMaxSize() != ThreadPoolConfig.DEFAULT_MAX_SIZE
                || config.getQueueCapacity() != ThreadPoolConfig.DEFAULT_QUEUE_CAPACITY
                || config.getKeepAliveSeconds() != ThreadPoolConfig.DEFAULT_KEEP_ALIVE_SECONDS) {
            throw new IllegalStateException(
                    "event-flow.dispatcher.thread-pool.executor-type=virtual does not support "
                            + "core-size/max-size/queue-capacity/keep-alive-seconds. "
                            + "Use executor-type=platform or remove the platform-only values.");
        }
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    private static ExecutorService createPlatform(ThreadPoolConfig config) {
        if (config.getConcurrencyLimit() > 0) {
            throw new IllegalStateException(
                    "event-flow.dispatcher.thread-pool.concurrency-limit is only supported "
                            + "for executor-type=virtual; use max-size for platform.");
        }
        if (config.getCoreSize() < 1) {
            throw new IllegalStateException(
                    "event-flow.dispatcher.thread-pool.core-size must be >= 1");
        }
        if (config.getMaxSize() < config.getCoreSize()) {
            throw new IllegalStateException(
                    "event-flow.dispatcher.thread-pool.max-size must be >= core-size");
        }
        if (config.getQueueCapacity() < 0) {
            throw new IllegalStateException(
                    "event-flow.dispatcher.thread-pool.queue-capacity must be >= 0");
        }
        if (config.getKeepAliveSeconds() < 0) {
            throw new IllegalStateException(
                    "event-flow.dispatcher.thread-pool.keep-alive-seconds must be >= 0");
        }

        ThreadFactory threadFactory = task -> {
            Thread thread = new Thread(task,
                    "event-flow-dispatcher-" + THREAD_COUNTER.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        var queue = config.getQueueCapacity() == 0
                ? new SynchronousQueue<Runnable>()
                : new LinkedBlockingQueue<Runnable>(config.getQueueCapacity());
        return new ThreadPoolExecutor(
                config.getCoreSize(),
                config.getMaxSize(),
                config.getKeepAliveSeconds(),
                TimeUnit.SECONDS,
                queue,
                threadFactory,
                new ThreadPoolExecutor.CallerRunsPolicy());
    }

    private static String normalizeType(String executorType) {
        if (executorType == null || executorType.isBlank()) {
            return "virtual";
        }
        return executorType.trim().toLowerCase(Locale.ROOT);
    }
}
