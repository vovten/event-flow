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
     * Default upper bound for a single re-publish call. Covers Kafka's default
     * {@code delivery.timeout.ms} of 120 seconds; deployments with longer
     * transport timeouts must raise
     * {@code event-flow.publisher.lifecycle.retry.publish-timeout}.
     */
    Duration DEFAULT_PUBLISH_TIMEOUT = Duration.ofMinutes(3);

    /**
     * @return the local service that owns the retried events
     */
    String service();

    /**
     * @return delay between retry cycles
     */
    Duration interval();

    /**
     * Maximum time to wait for an ack after the re-publish call completes.
     *
     * @return ack timeout
     */
    Duration ackTimeout();

    /**
     * Upper bound for a single re-publish call.
     * <p>
     * A retry row is claimed for this duration before the scheduler calls the
     * publisher. The claim must not expire while the publish is still running,
     * otherwise the next scheduler cycle would start a second publish for the
     * same event. After a successful publish the claim is renewed to
     * {@link #ackTimeout()} while the scheduler waits for the acknowledgment.
     * <p>
     * The default preserves the legacy behaviour for custom implementations:
     * the claim lease equals {@link #ackTimeout()}.
     *
     * @return maximum publish duration
     * @since 2.0.0
     */
    default Duration publishTimeout() {
        return ackTimeout();
    }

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
