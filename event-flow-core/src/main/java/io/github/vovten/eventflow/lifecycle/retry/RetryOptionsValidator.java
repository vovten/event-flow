package io.github.vovten.eventflow.lifecycle.retry;

import java.time.Duration;
import java.util.Objects;

/**
 * Shared validation for the delivery and processing retry options.
 * <p>
 * The two option records have the same shape and validation rules; only their
 * domain meaning differs. Keeping the checks in one place prevents the two
 * constructors from drifting apart.
 */
final class RetryOptionsValidator {

    private RetryOptionsValidator() {
    }

    /**
     * Validates the shared retry-option invariants.
     *
     * @param service               the local service name
     * @param interval              delay between retry cycles
     * @param ackTimeout            maximum time to wait for an ack
     * @param retryDelay            base backoff delay
     * @param multiplier            exponential backoff multiplier
     * @param jitter                symmetric jitter fraction
     * @param maxRetryDelay         upper bound for the backoff delay
     * @param maxRetries            maximum number of retries
     * @param batchSize             maximum retry rows per cycle
     * @param payloadRetryThreshold maximum transient payload attempts
     * @param publishTimeout        maximum publish duration
     * @throws IllegalArgumentException when a value is invalid
     */
    static void validate(String service,
                         Duration interval,
                         Duration ackTimeout,
                         Duration retryDelay,
                         double multiplier,
                         double jitter,
                         Duration maxRetryDelay,
                         int maxRetries,
                         int batchSize,
                         int payloadRetryThreshold,
                         Duration publishTimeout) {
        if (service == null || service.isBlank()) {
            throw new IllegalArgumentException("service must not be null or blank");
        }
        Objects.requireNonNull(interval, "interval must not be null");
        Objects.requireNonNull(ackTimeout, "ackTimeout must not be null");
        Objects.requireNonNull(retryDelay, "retryDelay must not be null");
        Objects.requireNonNull(maxRetryDelay, "maxRetryDelay must not be null");
        Objects.requireNonNull(publishTimeout, "publishTimeout must not be null");
        if (interval.isZero() || interval.isNegative()) {
            throw new IllegalArgumentException("interval must be positive");
        }
        if (ackTimeout.isZero() || ackTimeout.isNegative()) {
            throw new IllegalArgumentException("ackTimeout must be positive");
        }
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retryDelay must not be negative");
        }
        if (!Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        if (!Double.isFinite(jitter) || jitter < 0.0 || jitter > 1.0) {
            throw new IllegalArgumentException("jitter must be between 0 and 1");
        }
        if (maxRetryDelay.compareTo(retryDelay) < 0) {
            throw new IllegalArgumentException("maxRetryDelay must not be shorter than retryDelay");
        }
        if (maxRetries < 0) {
            throw new IllegalArgumentException("maxRetries must be >= 0");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive");
        }
        if (payloadRetryThreshold < 1) {
            throw new IllegalArgumentException("payloadRetryThreshold must be >= 1");
        }
        if (publishTimeout.isZero() || publishTimeout.isNegative()) {
            throw new IllegalArgumentException("publishTimeout must be positive");
        }
    }
}
