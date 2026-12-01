package io.github.vovten.eventflow.lifecycle.retry;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for the {@link ManualRetryFlagBridge}.
 *
 * @param service           the local service whose flagged events are bridged (must not be blank)
 * @param interval          delay between bridge cycles (must be positive)
 * @param batchSize         maximum number of flagged events handled per cycle (must be positive)
 * @param deliveryEnabled   whether the delivery retry domain is active
 * @param processingEnabled whether the processing retry domain is active
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public record ManualRetryFlagOptions(
        String service,
        Duration interval,
        int batchSize,
        boolean deliveryEnabled,
        boolean processingEnabled
) {

    /**
     * Validates the options.
     *
     * @throws IllegalArgumentException if a value is invalid
     */
    public ManualRetryFlagOptions {
        if (service == null || service.isBlank()) {
            throw new IllegalArgumentException("service must not be null or blank");
        }
        Objects.requireNonNull(interval, "interval must not be null");
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (!deliveryEnabled && !processingEnabled) {
            throw new IllegalArgumentException(
                    "at least one retry domain must be enabled");
        }
    }
}
