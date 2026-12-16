package io.github.vovten.eventflow.logging;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.logging.EventLogUtils.Outcome;

import java.util.Collections;
import java.util.Map;
import java.util.Set;

/**
 * Validated configuration shared by the logging decorators.
 * <p>
 * Both the publishing and the dispatching decorator are configured with the same four
 * knobs — payload truncation length, excluded event types, per-event levels and a default
 * level — and they must interpret them identically. Keeping the values and their
 * validation in one place prevents the two decorators from silently drifting apart: before
 * this class existed the same checks were written twice and differed only in the context
 * string used in error messages.
 * <p>
 * The class is immutable and has no dependency outside {@code logging} and {@code event},
 * so it can be used from any layer without creating a cycle.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class LoggingConfig {

    private final int maxPayloadLength;
    private final Set<String> excludedEvents;
    private final Map<String, LogLevel> logLevels;
    private final LogLevel defaultLevel;

    /**
     * Create a validated configuration.
     *
     * @param maxPayloadLength maximum length of the payload in log output
     * @param excludedEvents   simple class names of event types to exclude from logging,
     *                         or {@code null} for none
     * @param logLevels        per-event log level (payload simple class name to level),
     *                         or {@code null} for none
     * @param defaultLevel     log level for events without a per-event entry
     * @param context          human-readable name of the component being configured, used
     *                         in validation error messages
     * @throws IllegalArgumentException if {@code maxPayloadLength} is negative, if
     *                                  {@code defaultLevel} is {@code null} or not a known log
     *                                  level, or if any {@code logLevels} value is not a known
     *                                  log level
     */
    public LoggingConfig(int maxPayloadLength, Set<String> excludedEvents,
                         Map<String, String> logLevels, String defaultLevel, String context) {
        this.maxPayloadLength = EventLogUtils.validateMaxPayloadLength(maxPayloadLength, context);
        this.excludedEvents = excludedEvents != null
                ? Set.copyOf(excludedEvents) : Collections.emptySet();
        this.logLevels = EventLogUtils.parseLogLevels(logLevels, context);
        this.defaultLevel = EventLogUtils.validateLogLevelValue(defaultLevel, context);
    }

    /**
     * Maximum length of the payload in log output.
     *
     * @return the truncation length
     */
    public int maxPayloadLength() {
        return maxPayloadLength;
    }

    /**
     * Log level used for events without a per-event entry.
     *
     * @return the default level
     */
    public LogLevel defaultLevel() {
        return defaultLevel;
    }

    /**
     * Decide whether an event must be skipped by the decorator entirely.
     *
     * @param event the event about to be handled
     * @return {@code true} when the event type is configured as excluded
     */
    public boolean isExcluded(Event event) {
        if (excludedEvents.isEmpty()) {
            return false;
        }
        return EventLogUtils.isExcludedType(excludedEvents, EventLogUtils.extractPayload(event));
    }

    /**
     * Resolve the effective log level for an outcome: the per-event entry when present,
     * otherwise the configured default.
     *
     * @param event   the handled event
     * @param outcome the classified outcome of the operation
     * @return the level to emit at, or {@code null} when the outcome must be suppressed
     */
    public LogLevel defineLogLevel(Event event, Outcome outcome) {
        LogLevel perEventLevel = EventLogUtils.findLogLevel(logLevels, EventLogUtils.extractPayload(event));
        return EventLogUtils.resolveEmissionLevel(outcome,
                perEventLevel != null ? perEventLevel : defaultLevel);
    }

    /**
     * Classify an operation result into the shared outcome vocabulary.
     * <p>
     * The two decorators report different result types, so callers pass the two facts that
     * actually matter rather than the results themselves.
     *
     * @param failed  whether the operation failed outright
     * @param partial whether only some destinations or handlers succeeded
     * @return the matching outcome
     */
    public static Outcome classify(boolean failed, boolean partial) {
        if (failed) {
            return Outcome.FAILURE;
        }
        return partial ? Outcome.PARTIAL : Outcome.SUCCESS;
    }
}
