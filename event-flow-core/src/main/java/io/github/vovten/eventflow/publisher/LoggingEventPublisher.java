package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.logging.AbstractLoggingDecorator;
import io.github.vovten.eventflow.logging.EventLogUtils.Outcome;
import io.github.vovten.eventflow.logging.JsonBuilder;
import io.github.vovten.eventflow.logging.LogEventContext;
import io.github.vovten.eventflow.logging.LoggingConfig;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Decorator for {@link EventPublisher} that adds structured logging when events are published.
 * <p>
 * Logs event publishing information with machine-parseable JSON format:
 * <ul>
 *   <li>eventId - envelope identifier</li>
 *   <li>processId - process correlation identifier</li>
 *   <li>occurredAt - event timestamp</li>
 *   <li>channels - target channel names</li>
 *   <li>payload - event payload as string (truncated if too long)</li>
 *   <li>status - publication result (published/partial/failed)</li>
 *   <li>deliveredTo - list of successfully delivered destinations</li>
 *   <li>failedOn - list of failed destinations (if partial/failure)</li>
 *   <li>traceId - distributed trace ID from MDC</li>
 *   <li>spanId - span ID from MDC</li>
 *   <li>deliveredFrom - source identifier from MDC</li>
 * </ul>
 * <p>
 * Logging is performed asynchronously after the publish operation completes,
 * allowing capture of the actual result status and channel delivery details.
 * MDC context is captured before the publish to ensure it reflects the caller's context.
 * <p>
 * Configuration, the excluded-event shortcut, level resolution and the
 * logging-failure containment are inherited from {@link AbstractLoggingDecorator}.
 *
 * @author Vladimir Aleshkov
 * @see ChannelEventPublisher
 * @see RetryEventPublisher
 * @since 1.1.0
 */
public final class LoggingEventPublisher extends AbstractLoggingDecorator<SendResults>
        implements EventPublisher {

    private static final Logger log = LoggerFactory.getLogger(LoggingEventPublisher.class);

    private final EventPublisher origin;

    /**
     * Create logging decorator with default settings.
     *
     * @param origin the delegate publisher to wrap
     * @throws NullPointerException if origin is null
     */
    public LoggingEventPublisher(EventPublisher origin) {
        this(origin, 1024, Collections.emptySet(), Collections.emptyMap(), "INFO");
    }

    /**
     * Create logging decorator with custom max payload length.
     *
     * @param origin           the delegate publisher to wrap
     * @param maxPayloadLength maximum length of payload in log output
     * @throws NullPointerException if origin is null
     */
    public LoggingEventPublisher(EventPublisher origin, int maxPayloadLength) {
        this(origin, maxPayloadLength, Collections.emptySet(), Collections.emptyMap(), "INFO");
    }

    /**
     * Create logging decorator with custom max payload length and excluded event types.
     *
     * @param origin             the delegate publisher to wrap
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @throws NullPointerException if origin is null
     */
    public LoggingEventPublisher(EventPublisher origin, int maxPayloadLength, Set<String> excludedEvents) {
        this(origin, maxPayloadLength, excludedEvents, Collections.emptyMap(), "INFO");
    }

    /**
     * Create logging decorator with per-event log levels and the default level.
     *
     * @param origin             the delegate publisher to wrap
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @param logLevels     per-event log level (payload simple class name → level),
     *                      overriding {@code defaultLevel} for matching events
     * @throws NullPointerException if origin is null
     */
    public LoggingEventPublisher(EventPublisher origin, int maxPayloadLength,
                                 Set<String> excludedEvents, Map<String, String> logLevels) {
        this(origin, maxPayloadLength, excludedEvents, logLevels, "INFO");
    }

    /**
     * Create logging decorator with full configuration.
     *
     * @param origin             the delegate publisher to wrap
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @param logLevels     per-event log level (payload simple class name → level),
     *                      overriding {@code defaultLevel} for matching events
     * @param defaultLevel default log level for events without a per-event entry:
     *                     {@code TRACE}/{@code DEBUG} emit successful outcomes at that level,
     *                     {@code INFO} keeps the natural {@code INFO}/{@code WARN}/{@code ERROR}
     *                     mapping, {@code WARN} suppresses successes, {@code ERROR} suppresses
     *                     successes and partial outcomes
     * @throws NullPointerException if origin is null
     * @throws IllegalArgumentException if {@code defaultLevel} is {@code null} or not a known
     *                                  log level, or any {@code logLevels} value is not a known
     *                                  log level
     * @since 2.0.0
     */
    public LoggingEventPublisher(EventPublisher origin, int maxPayloadLength,
                                 Set<String> excludedEvents, Map<String, String> logLevels,
                                 String defaultLevel) {
        super(new LoggingConfig(maxPayloadLength, excludedEvents, logLevels, defaultLevel,
                "publisher logging config"));
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
    }

    @Override
    public CompletableFuture<SendResults> publish(Event event) {
        if (config.isExcluded(event)) {
            return origin.publish(event);
        }
        LogEventContext context = LogEventContext.capture();
        return logOnCompletion(origin.publish(event), event, context);
    }

    @Override
    protected Logger logger() {
        return log;
    }

    @Override
    protected Outcome outcomeOf(SendResults result, Throwable error) {
        return LoggingConfig.classify(error != null || (result != null && result.isAllFailure()),
                result != null && result.isPartialSuccess());
    }

    @Override
    protected void reportLoggingFailure(RuntimeException e) {
        // Deliberately not via SLF4J: the logger itself may be the failing component,
        // and this must never throw out of a completion callback.
        System.err.println("event-flow: failed to log a published event: " + e);
    }

    @Override
    protected void appendStatus(JsonBuilder jb, SendResults result, Throwable error) {
        jb.appendString("status", computeStatus(result, error));
    }

    @Override
    protected void appendDetails(JsonBuilder jb, Event event, SendResults result) {
        appendChannels(jb, event);
        appendDeliveryResults(jb, result);
    }

    private static String computeStatus(SendResults result, Throwable error) {
        if (error != null) {
            return "failed";
        }
        if (result != null) {
            if (result.isAllSuccess()) {
                return "published";
            }
            if (result.isPartialSuccess()) {
                return "partial";
            }
            if (result.isAllFailure()) {
                return "failed";
            }
        }
        return "unknown";
    }

    private static void appendChannels(JsonBuilder jb, Event event) {
        var channels = event.channels();
        jb.beginArray("channels");
        for (var channel : channels) {
            jb.appendArrayItem(channel.getSimpleName());
        }
        jb.endArray();
    }

    private void appendDeliveryResults(JsonBuilder jb, SendResults result) {
        if (result == null || result.isEmpty()) {
            return;
        }
        jb.beginArray("deliveredTo");
        for (SendResult s : result.getSuccesses()) {
            jb.appendArrayItem(s.destination());
        }
        jb.endArray();

        if (result.isPartialSuccess() || result.isAllFailure()) {
            jb.beginArray("failedOn");
            for (SendResult f : result.getFailures()) {
                jb.appendArrayItem(formatFailedDestination(f));
            }
            jb.endArray();
        }
    }

    private static String formatFailedDestination(SendResult f) {
        String err = f.errorDetails();
        if (err != null) {
            return f.destination() + ": " + err;
        }
        return f.destination();
    }
}
