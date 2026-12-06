package io.github.vovten.eventflow.lifecycle.ack;

import java.time.Duration;
import java.util.Objects;

/**
 * Tuning options for {@link AckWriteBatcher}.
 *
 * @param maxBatchSize maximum number of ack writes per JDBC batch (positive)
 * @param flushInterval maximum delay before a partially filled batch is flushed
 *                      (positive)
 * @param queueCapacity per-worker queue capacity used for backpressure (positive)
 * @param workers       number of sharded workers; writes for one event id always
 *                      land on the same worker (positive)
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record AckDbBatchingOptions(
        int maxBatchSize,
        Duration flushInterval,
        int queueCapacity,
        int workers
) {

    public AckDbBatchingOptions {
        Objects.requireNonNull(flushInterval, "flushInterval must not be null");
        if (maxBatchSize <= 0) {
            throw new IllegalArgumentException("maxBatchSize must be positive");
        }
        if (flushInterval.isZero() || flushInterval.isNegative()) {
            throw new IllegalArgumentException("flushInterval must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive");
        }
        if (workers <= 0) {
            throw new IllegalArgumentException("workers must be positive");
        }
    }
}
