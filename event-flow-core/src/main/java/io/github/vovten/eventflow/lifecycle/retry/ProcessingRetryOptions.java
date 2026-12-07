package io.github.vovten.eventflow.lifecycle.retry;

import io.github.vovten.eventflow.lifecycle.retry.payload.PayloadFailure;
import java.time.Duration;

/**
 * Configuration for the {@link ProcessingRetryScheduler}.
 *
 * @param service       the local service that owns the retried events (must not be blank)
 * @param interval      delay between retry cycles (must be positive)
 * @param ackTimeout    maximum time to wait for a final ack (must be positive)
 * @param retryDelay    base backoff delay used when the scheduler reschedules (must not be negative)
 * @param multiplier    exponential backoff multiplier (must be &gt;= 1.0)
 * @param jitter        symmetric jitter fraction in [0, 1]
 * @param maxRetryDelay upper bound for the backoff delay (must not be shorter than {@code retryDelay})
 * @param maxRetries    maximum number of retries after the first attempt (must be &gt;= 0)
 * @param batchSize     maximum number of retry rows handled per cycle (must be positive)
 * @param payloadRetryThreshold maximum number of attempts for a transient payload failure
 *                      before the event is dead-lettered (must be &gt;= 1)
 * @param publishTimeout maximum duration of a single re-publish call; the retry
 *                      row is claimed for this duration before publishing
 *                      (must be positive)
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public record ProcessingRetryOptions(
        String service,
        Duration interval,
        Duration ackTimeout,
        Duration retryDelay,
        double multiplier,
        double jitter,
        Duration maxRetryDelay,
        int maxRetries,
        int batchSize,
        int payloadRetryThreshold,
        Duration publishTimeout
) implements RetrySchedulerOptions {

    /**
     * Creates options with the default payload retry threshold.
     *
     * @param service       the local service that owns the retried events
     * @param interval      delay between retry cycles
     * @param ackTimeout    maximum time to wait for a final ack
     * @param retryDelay    base backoff delay
     * @param multiplier    exponential backoff multiplier
     * @param jitter        symmetric jitter fraction in [0, 1]
     * @param maxRetryDelay upper bound for the backoff delay
     * @param maxRetries    maximum number of retries after the first attempt
     * @param batchSize     maximum number of retry rows handled per cycle
     */
    public ProcessingRetryOptions(String service, Duration interval, Duration ackTimeout,
                                  Duration retryDelay, double multiplier, double jitter,
                                  Duration maxRetryDelay, int maxRetries, int batchSize) {
        this(service, interval, ackTimeout, retryDelay, multiplier, jitter,
                maxRetryDelay, maxRetries, batchSize, PayloadFailure.DEFAULT_RETRY_THRESHOLD);
    }

    /**
     * Creates options with the default publish timeout.
     *
     * @param service               the local service that owns the retried events
     * @param interval              delay between retry cycles
     * @param ackTimeout            maximum time to wait for a final ack
     * @param retryDelay            base backoff delay
     * @param multiplier            exponential backoff multiplier
     * @param jitter                symmetric jitter fraction in [0, 1]
     * @param maxRetryDelay         upper bound for the backoff delay
     * @param maxRetries            maximum number of retries after the first attempt
     * @param batchSize             maximum number of retry rows handled per cycle
     * @param payloadRetryThreshold maximum transient payload attempts
     */
    public ProcessingRetryOptions(String service, Duration interval, Duration ackTimeout,
                                  Duration retryDelay, double multiplier, double jitter,
                                  Duration maxRetryDelay, int maxRetries, int batchSize,
                                  int payloadRetryThreshold) {
        this(service, interval, ackTimeout, retryDelay, multiplier, jitter,
                maxRetryDelay, maxRetries, batchSize, payloadRetryThreshold,
                RetrySchedulerOptions.DEFAULT_PUBLISH_TIMEOUT);
    }

    public ProcessingRetryOptions {
        RetryOptionsValidator.validate(service, interval, ackTimeout, retryDelay, multiplier, jitter,
                maxRetryDelay, maxRetries, batchSize, payloadRetryThreshold, publishTimeout);
    }
}
