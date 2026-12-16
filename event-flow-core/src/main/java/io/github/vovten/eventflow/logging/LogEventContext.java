package io.github.vovten.eventflow.logging;

import org.slf4j.MDC;

import java.time.Duration;
import java.time.Instant;

/**
 * Immutable snapshot of the caller-side logging context captured before an
 * asynchronous publish or dispatch: the start timestamp and MDC correlation values.
 * <p>
 * Must be captured on the calling thread <em>before</em> the async operation starts:
 * MDC is thread-local, so reading it inside the completion callback would yield
 * the worker thread's (usually empty) context instead of the caller's.
 *
 * @param start         moment the operation started
 * @param traceId       distributed trace ID from MDC, may be {@code null}
 * @param spanId        span ID from MDC, may be {@code null}
 * @param deliveredFrom source identifier from MDC, may be {@code null}
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record LogEventContext(Instant start, String traceId, String spanId, String deliveredFrom) {

    /**
     * Capture the current time and MDC correlation values on the calling thread.
     *
     * @return the captured context
     */
    public static LogEventContext capture() {
        return new LogEventContext(Instant.now(),
                MDC.get("traceId"),
                MDC.get("spanId"),
                MDC.get("deliveredFrom"));
    }

    /**
     * Milliseconds elapsed since {@link #start()} until now.
     *
     * @return duration in milliseconds
     */
    public long elapsedMs() {
        return Duration.between(start, Instant.now()).toMillis();
    }
}
