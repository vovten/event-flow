package io.github.vovten.eventflow.dispatcher;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;
import io.github.vovten.eventflow.logging.EventLogUtils;
import io.github.vovten.eventflow.logging.EventLogUtils.Outcome;
import io.github.vovten.eventflow.logging.JsonBuilder;
import io.github.vovten.eventflow.logging.LogEventContext;
import io.github.vovten.eventflow.logging.LogLevel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Decorator for {@link EventDispatcher} that adds structured logging when events are dispatched.
 * <p>
 * Logs event handling information with machine-parseable JSON format:
 * <ul>
 *   <li>status - handling result (handled/partial/failed/skipped)</li>
 *   <li>eventId - envelope identifier</li>
 *   <li>payload - event payload as string (truncated if too long)</li>
 *   <li>occurredAt - event occurrence timestamp</li>
 *   <li>processId - process correlation identifier</li>
 *   <li>handlers - list of successful handler names</li>
 *   <li>failedHandlers - list of failed handler names with errors</li>
 *   <li>failedCount - number of failed handlers</li>
 *   <li>durationMs - processing duration in milliseconds</li>
 *   <li>error - error details if dispatch failed</li>
 *   <li>traceId - distributed trace ID from MDC</li>
 *   <li>spanId - span ID from MDC</li>
 *   <li>deliveredFrom - source identifier from MDC</li>
 * </ul>
 * <p>
 * Logging is performed after the dispatch operation completes.
 * MDC context is captured before the dispatch to ensure it reflects the caller's context.
 *
 * @author Vladimir Aleshkov
 * @see IdempotentEventDispatcher
 * @since 1.1.0
 */
public final class LoggingEventDispatcher implements EventDispatcher {

    private static final Logger log = LoggerFactory.getLogger(LoggingEventDispatcher.class);

    private final EventDispatcher origin;
    private final int maxPayloadLength;
    private final Set<String> excludedEvents;
    private final Map<String, LogLevel> logLevels;
    private final LogLevel defaultLevel;

    /**
     * Create logging decorator with default settings.
     *
     * @param origin the delegate dispatcher to wrap
     * @throws NullPointerException if origin is null
     */
    public LoggingEventDispatcher(EventDispatcher origin) {
        this(origin, 1024, Collections.emptySet(), Collections.emptyMap(), "INFO");
    }

    /**
     * Create logging decorator with custom max payload length.
     *
     * @param origin           the delegate dispatcher to wrap
     * @param maxPayloadLength maximum length of payload in log output
     * @throws NullPointerException if origin is null
     */
    public LoggingEventDispatcher(EventDispatcher origin, int maxPayloadLength) {
        this(origin, maxPayloadLength, Collections.emptySet(), Collections.emptyMap(), "INFO");
    }

    /**
     * Create logging decorator with custom max payload length and excluded event types.
     *
     * @param origin             the delegate dispatcher to wrap
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @throws NullPointerException if origin is null
     */
    public LoggingEventDispatcher(EventDispatcher origin, int maxPayloadLength, Set<String> excludedEvents) {
        this(origin, maxPayloadLength, excludedEvents, Collections.emptyMap(), "INFO");
    }

    /**
     * Create logging decorator with per-event log levels and the default level.
     *
     * @param origin             the delegate dispatcher to wrap
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @param logLevels     per-event log level (payload simple class name → level),
     *                      overriding {@code defaultLevel} for matching events
     * @throws NullPointerException if origin is null
     */
    public LoggingEventDispatcher(EventDispatcher origin, int maxPayloadLength,
                                  Set<String> excludedEvents, Map<String, String> logLevels) {
        this(origin, maxPayloadLength, excludedEvents, logLevels, "INFO");
    }

    /**
     * Create logging decorator with full configuration.
     *
     * @param origin             the delegate dispatcher to wrap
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
    public LoggingEventDispatcher(EventDispatcher origin, int maxPayloadLength,
                                  Set<String> excludedEvents, Map<String, String> logLevels,
                                  String defaultLevel) {
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
        this.maxPayloadLength = EventLogUtils.validateMaxPayloadLength(maxPayloadLength,
                "dispatcher logging config");
        this.excludedEvents = excludedEvents != null
                ? Set.copyOf(excludedEvents) : Collections.emptySet();
        this.logLevels = EventLogUtils.parseLogLevels(logLevels, "dispatcher logging config");
        this.defaultLevel = EventLogUtils.validateLogLevelValue(defaultLevel, "dispatcher logging config");
    }

    @Override
    public CompletableFuture<HandlerResults> dispatch(Event event) {
        return dispatch(event, DispatchOrigin.INTERNAL);
    }

    @Override
    public CompletableFuture<HandlerResults> dispatch(Event event, DispatchOrigin dispatchOrigin) {
        if (isExcluded(event)) {
            return origin.dispatch(event, dispatchOrigin);
        }
        LogEventContext context = LogEventContext.capture();
        return origin.dispatch(event, dispatchOrigin)
                .whenComplete((results, error) -> logSafely(event, results, error, context));
    }

    /**
     * Log the completed dispatch operation without letting a logging failure affect the
     * caller's future.
     * <p>
     * This runs inside a {@link CompletableFuture#whenComplete} callback, where a thrown
     * exception would complete the returned future exceptionally and turn a successful
     * dispatch into a failure. Logging is observability only, so any error raised while
     * building or emitting the entry is caught and reported on stderr instead.
     *
     * @param event   the dispatched event
     * @param results the handler results, may be {@code null} when an error occurred
     * @param error   the failure, or {@code null} on success
     * @param context the caller-side logging context
     */
    private void logSafely(Event event, HandlerResults results, Throwable error, LogEventContext context) {
        try {
            logEvent(event, results, error, context);
        } catch (RuntimeException e) {
            logLoggingFailure(e);
        }
    }

    private static void logLoggingFailure(RuntimeException e) {
        // Deliberately not via SLF4J: the logger itself may be the failing component,
        // and this must never throw out of a completion callback.
        System.err.println("event-flow: failed to log a dispatched event: " + e);
    }

    private boolean isExcluded(Event event) {
        if (excludedEvents.isEmpty()) {
            return false;
        }
        return EventLogUtils.isExcludedType(excludedEvents, EventLogUtils.extractPayload(event));
    }

    private void logEvent(Event event, HandlerResults results, Throwable error, LogEventContext context) {
        LogLevel level = defineLogLevel(event, results, error);
        if (level == null || !level.isEnabled(log)) {
            return;
        }
        level.emit(log, buildLogEntry(event, results, error, context));
    }

    /**
     * Resolve the effective log level for an event outcome: the per-event
     * {@code log-levels} entry when present, otherwise {@link #defaultLevel}.
     *
     * @param event   the dispatched event
     * @param results the handler results, may be {@code null} when an error occurred
     * @param error   the failure, or {@code null} on success
     * @return the level to emit at, or {@code null} when the event must be suppressed
     */
    private LogLevel defineLogLevel(Event event, HandlerResults results, Throwable error) {
        Outcome outcome = resolveOutcome(results, error);
        LogLevel perEventLevel = EventLogUtils.findLogLevel(logLevels, EventLogUtils.extractPayload(event));
        return EventLogUtils.resolveEmissionLevel(outcome, perEventLevel != null ? perEventLevel : defaultLevel);
    }

    private static Outcome resolveOutcome(HandlerResults results, Throwable error) {
        if (error != null || (results != null && results.isAllFailure())) {
            return Outcome.FAILURE;
        }
        if (results != null && results.isPartialSuccess()) {
            return Outcome.PARTIAL;
        }
        return Outcome.SUCCESS;
    }

    private String buildLogEntry(Event event, HandlerResults results, Throwable error,
                                  LogEventContext context) {
        JsonBuilder jb = new JsonBuilder(256 + maxPayloadLength);
        jb.beginObject();
        jb.beginObject("event");
        appendStatus(jb, results, error);
        jb.appendString("eventId", EventLogUtils.extractEventId(event));
        jb.appendString("payload", EventLogUtils.extractPayloadString(event, maxPayloadLength));
        EventLogUtils.appendEnvelopeMetadata(jb, event);
        appendHandlerResults(jb, results);
        EventLogUtils.appendErrorInfo(jb, error);
        jb.appendNumber("durationMs", context.elapsedMs());
        jb.endObject();
        EventLogUtils.appendRootContext(jb, context);
        jb.endObject();
        return jb.build();
    }

    private void appendStatus(JsonBuilder jb, HandlerResults results, Throwable error) {
        jb.appendString("status", computeStatus(results, error));
        appendStatusDesc(jb, results);
    }

    private static String computeStatus(HandlerResults results, Throwable error) {
        if (error != null) {
            return "failed";
        }
        if (results != null && !results.isEmpty()) {
            if (results.isAllSuccess()) {
                return "handled";
            }
            if (results.isPartialSuccess()) {
                return "partial";
            }
            return "failed";
        }
        return "skipped";
    }

    private static void appendStatusDesc(JsonBuilder jb, HandlerResults results) {
        if (results == null) {
            return;
        }
        if (!results.isEmpty() && results.getFailedCount() > 0) {
            jb.appendString("statusDesc", "some handlers failed");
        } else if (results.getSkipReason() != null) {
            jb.appendString("statusDesc", results.getSkipReason());
        }
    }

    private void appendHandlerResults(JsonBuilder jb, HandlerResults results) {
        if (results == null || results.isEmpty()) {
            return;
        }
        if (results.getSuccessfulCount() > 0) {
            jb.beginArray("handlers");
            for (HandlerResult r : results.getSuccesses()) {
                jb.appendArrayItem(r.handlerName());
            }
            jb.endArray();
        }
        if (results.getFailedCount() > 0) {
            jb.beginArray("failedHandlers");
            for (HandlerResult r : results.getFailures()) {
                jb.appendArrayItem(formatFailedHandler(r));
            }
            jb.endArray();
            jb.appendNumber("failedCount", results.getFailedCount());
        }
    }

    private static String formatFailedHandler(HandlerResult r) {
        String err = r.errorDetails();
        if (err != null) {
            return r.handlerName() + ": " + err;
        }
        return r.handlerName();
    }

    @Override
    public long maxProcessingMs(Event event) {
        return origin.maxProcessingMs(event);
    }

    @Override
    public void register(Object listener) {
        origin.register(listener);
    }

    @Override
    public boolean isRegistered(Object listener) {
        return origin.isRegistered(listener);
    }

    @Override
    public void start(AsyncEventConsumer dispatchConsumer) {
        origin.start(dispatchConsumer);
    }

    @Override
    public void stop() {
        origin.stop();
    }
}
