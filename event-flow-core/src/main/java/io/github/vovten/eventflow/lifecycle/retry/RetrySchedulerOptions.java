package io.github.vovten.eventflow.lifecycle.retry;

import java.time.Duration;

/**
 * Common configuration contract for the durable retry schedulers.
 * <p>
 * The contract lets {@link AbstractRetryScheduler} implement a single retry
 * cycle template while the concrete options remain strongly typed records.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public interface RetrySchedulerOptions {

    /**
     * @return the local service that owns the retried events
     */
    String service();

    /**
     * @return delay between retry cycles
     */
    Duration interval();

    /**
     * @return maximum time to wait for an ack
     */
    Duration ackTimeout();

    /**
     * @return base backoff delay used when the scheduler reschedules
     */
    Duration retryDelay();

    /**
     * @return exponential backoff multiplier
     */
    double multiplier();

    /**
     * @return symmetric jitter fraction in [0, 1]
     */
    double jitter();

    /**
     * @return upper bound for the backoff delay
     */
    Duration maxRetryDelay();

    /**
     * @return maximum number of retries after the first attempt
     */
    int maxRetries();

    /**
     * @return maximum number of retry rows handled per cycle
     */
    int batchSize();

    /**
     * @return maximum number of attempts for a transient payload failure
     */
    int payloadRetryThreshold();

    /**
     * Computes the exponential backoff for a failed attempt.
     * <p>
     * The delay is {@code min(retryDelay × multiplier^(attempt-1), maxRetryDelay)}.
     *
     * @param attempt 1-based attempt number that failed
     * @return the backoff delay
     * @throws IllegalArgumentException if {@code attempt} is less than 1
     */
    default Duration backoff(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
        double millis = retryDelay().toMillis() * Math.pow(multiplier(), attempt - 1);
        long capped = Math.min((long) millis, maxRetryDelay().toMillis());
        return Duration.ofMillis(capped);
    }
}
