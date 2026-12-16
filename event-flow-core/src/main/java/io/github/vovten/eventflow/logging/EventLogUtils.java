package io.github.vovten.eventflow.logging;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Shared utilities for structured event logging: log-level parsing and validation,
 * the emission policy that maps an operation {@link Outcome} to a {@link LogLevel},
 * payload/exclusion lookups, and JSON entry building helpers used by both
 * {@code LoggingEventPublisher} and {@code LoggingEventDispatcher}.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public final class EventLogUtils {

    /**
     * A valid Java simple class name, as returned by {@code Class.getSimpleName()}.
     */
    private static final Pattern SIMPLE_CLASS_NAME = Pattern.compile("[A-Za-z_$][A-Za-z0-9_$]*");

    private EventLogUtils() {
        // utility class
    }

    /**
     * Outcome of an event operation, used to resolve the emission level.
     * <p>
     * Replaces the former {@code isError}/{@code isWarn} flag pair: exactly one
     * constant applies, so the "both true" ambiguity cannot arise.
     *
     * @since 2.0.0
     */
    public enum Outcome {
        /**
         * All handlers/transports succeeded — naturally emitted at {@link LogLevel#INFO}.
         */
        SUCCESS(LogLevel.INFO),
        /**
         * Some handlers/transports succeeded, some failed — naturally emitted at {@link LogLevel#WARN}.
         */
        PARTIAL(LogLevel.WARN),
        /**
         * Total failure or exception — naturally emitted at {@link LogLevel#ERROR}.
         */
        FAILURE(LogLevel.ERROR);

        private final LogLevel naturalLevel;

        Outcome(LogLevel naturalLevel) {
            this.naturalLevel = naturalLevel;
        }
    }

    /**
     * Validate and parse a single log level name at startup (fail-fast).
     *
     * @param level   the level name; {@code null} is rejected
     * @param context human-readable description of the config source for exception messages
     * @return the parsed level
     * @throws IllegalArgumentException when the level is {@code null} or not a known log level
     * @since 2.0.0
     */
    public static LogLevel validateLogLevelValue(String level, String context) {
        try {
            return LogLevel.parse(level);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid log level '" + level + "' in " + context
                    + ": expected one of " + LogLevel.names(), e);
        }
    }

    /**
     * Validate a {@code log-levels} configuration map at startup and pre-parse its values.
     * <p>
     * Keys may be either a simple class name (no package, e.g. {@code "HeartbeatEvent"})
     * or a fully-qualified class name (e.g. {@code "io.example.HeartbeatEvent"}).
     * Fully-qualified keys are resolved via {@link Class#forName(String, boolean, ClassLoader)}
     * and rejected when no such class exists. Simple-name keys are only format-checked,
     * since their package is unknown.
     * <p>
     * Values are validated via {@link #validateLogLevelValue(String, String)} and returned as
     * an immutable parsed map, so the per-event lookups never re-parse a level name. Parsed
     * levels follow the same emission semantics as the default level — see
     * {@link #resolveEmissionLevel(Outcome, LogLevel)}.
     * <p>
     * Malformed entries are rejected with an {@link IllegalArgumentException} so that
     * misconfiguration fails fast at startup instead of silently never matching.
     *
     * @param logLevels the configured map (may be {@code null} or empty)
     * @param context   human-readable description of the config source for exception messages
     * @return an immutable map of the same keys with parsed levels (never {@code null})
     * @throws IllegalArgumentException when any key or value is invalid
     * @since 2.0.0
     */
    public static Map<String, LogLevel> parseLogLevels(Map<String, String> logLevels, String context) {
        if (logLevels == null || logLevels.isEmpty()) {
            return Map.of();
        }
        Map<String, LogLevel> parsed = new HashMap<>(logLevels.size());
        for (Map.Entry<String, String> entry : logLevels.entrySet()) {
            validateLogLevelKey(entry.getKey(), context);
            parsed.put(entry.getKey(),
                    validateLogLevelValue(entry.getValue(), context + " for key '" + entry.getKey() + "'"));
        }
        return Map.copyOf(parsed);
    }

    /**
     * Validate a configured {@code max-payload-length} at startup (fail-fast).
     * <p>
     * A negative value would otherwise only surface as a
     * {@link StringIndexOutOfBoundsException} on the first truncated payload, so it is
     * rejected while the decorator is constructed. {@code 0} is allowed and means that
     * the payload is not included in the log entry.
     *
     * @param maxPayloadLength the configured maximum payload length
     * @param context          human-readable description of the config source for exception messages
     * @return the validated value
     * @throws IllegalArgumentException when the value is negative
     * @since 2.0.0
     */
    public static int validateMaxPayloadLength(int maxPayloadLength, String context) {
        if (maxPayloadLength < 0) {
            throw new IllegalArgumentException("Invalid max payload length " + maxPayloadLength
                    + " in " + context + ": the value must not be negative");
        }
        return maxPayloadLength;
    }

    private static void validateLogLevelKey(String key, String context) {
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Invalid log-levels key in " + context + ": the key must not be empty");
        }
        if (key.contains(".")) {
            try {
                Class.forName(key, false, classLoader());
            } catch (ClassNotFoundException e) {
                throw new IllegalArgumentException("Unknown log-levels key '" + key + "' in " + context
                        + ": no class with that fully-qualified name was found", e);
            } catch (LinkageError e) {
                throw new IllegalArgumentException("Log-levels key '" + key + "' in " + context
                        + " could not be loaded: " + e.getMessage(), e);
            }
            return;
        }
        if (!SIMPLE_CLASS_NAME.matcher(key).matches()) {
            throw new IllegalArgumentException("Invalid log-levels key '" + key + "' in " + context
                    + ": expected a simple class name without a package (e.g. \"HeartbeatEvent\")");
        }
    }

    /**
     * Class loader used to resolve fully-qualified {@code log-levels} keys.
     * <p>
     * The thread context class loader is preferred, because the application classes
     * (the ones a user configures) are usually visible only there — a framework class
     * loader misses them in Spring Boot DevTools restart class loaders, shared-library
     * setups or OSGi style environments, which would turn a valid key into a bogus
     * startup failure. Falls back to this class' loader when no context loader is set.
     *
     * @return the class loader to resolve configuration keys with
     */
    private static ClassLoader classLoader() {
        ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
        return contextLoader != null ? contextLoader : EventLogUtils.class.getClassLoader();
    }

    /**
     * Resolve a configured log level for an event payload.
     * <p>
     * Keys may use either the fully-qualified or the simple class name. The fully-qualified
     * name wins when both are configured, because it is more specific.
     * <p>
     * The lookup walks the payload type hierarchy: the concrete class first, then its
     * superclasses, then the implemented interfaces. Configuring a base event type therefore
     * matches its subclasses (and proxied instances), which an exact-class match misses.
     *
     * @param logLevels the configured map (may be {@code null} or empty)
     * @param payload   the event payload
     * @return the configured level, or {@code null} when no entry matches
     */
    public static LogLevel findLogLevel(Map<String, LogLevel> logLevels, Object payload) {
        if (logLevels == null || logLevels.isEmpty() || payload == null) {
            return null;
        }
        for (Class<?> type : typeHierarchy(payload.getClass())) {
            LogLevel level = logLevels.get(type.getName());
            if (level == null && !type.getSimpleName().isEmpty()) {
                level = logLevels.get(type.getSimpleName());
            }
            if (level != null) {
                return level;
            }
        }
        return null;
    }

    /**
     * Collect the type hierarchy of a class: the class itself, its superclasses and all
     * implemented interfaces, most specific first.
     *
     * @param type the class to walk
     * @return the hierarchy, most specific type first
     */
    private static List<Class<?>> typeHierarchy(Class<?> type) {
        List<Class<?>> hierarchy = new ArrayList<>();
        Deque<Class<?>> pending = new ArrayDeque<>();
        pending.add(type);
        while (!pending.isEmpty()) {
            Class<?> current = pending.poll();
            if (current == null || hierarchy.contains(current)) {
                continue;
            }
            hierarchy.add(current);
            if (current.getSuperclass() != null) {
                pending.add(current.getSuperclass());
            }
            pending.addAll(Arrays.asList(current.getInterfaces()));
        }
        return hierarchy;
    }

    /**
     * Resolve the level at which an outcome should be emitted under a configured level
     * (the default level or a per-event {@code log-levels} entry).
     * <p>
     * Combined semantics:
     * <ul>
     *   <li>{@code TRACE}/{@code DEBUG} — successful outcomes are emitted at the
     *       configured level instead of {@code INFO}, so they are only visible when
     *       the logger is configured accordingly; warn/error outcomes keep their
     *       natural level (severity is never downgraded).</li>
     *   <li>{@code INFO} — natural behaviour: {@code INFO}/{@code WARN}/{@code ERROR}
     *       by outcome (the default).</li>
     *   <li>{@code WARN} — suppresses successful outcomes; warn/error are emitted
     *       at their natural level.</li>
     *   <li>{@code ERROR} — suppresses successful and warn outcomes; only errors
     *       are emitted.</li>
     * </ul>
     *
     * @param outcome         the outcome of the operation
     * @param configuredLevel the effective configured level (default or per-event);
     *                        {@code null} is treated as {@code INFO}
     * @return the level to emit at, or {@code null} when the event must be suppressed
     * @since 2.0.0
     */
    public static LogLevel resolveEmissionLevel(Outcome outcome, LogLevel configuredLevel) {
        LogLevel effective = configuredLevel != null ? configuredLevel : LogLevel.INFO;
        LogLevel natural = outcome.naturalLevel;
        if (natural.ordinal() < effective.ordinal()) {
            return null;
        }
        if (outcome == Outcome.SUCCESS && effective.ordinal() < LogLevel.INFO.ordinal()) {
            return effective;
        }
        return natural;
    }

    /**
     * Check whether an event payload type is excluded from logging.
     * <p>
     * The exclusion set may contain either fully-qualified or simple class names.
     *
     * @param excludedEvents the configured set (may be {@code null} or empty)
     * @param payload        the event payload
     * @return true when the payload type matches any entry
     */
    public static boolean isExcludedType(Set<String> excludedEvents, Object payload) {
        if (excludedEvents == null || excludedEvents.isEmpty() || payload == null) {
            return false;
        }
        Class<?> type = payload.getClass();
        return excludedEvents.contains(type.getName()) || excludedEvents.contains(type.getSimpleName());
    }

    /**
     * Append event metadata (processId, occurredAt) to the JSON builder.
     *
     * @param jb    the JSON builder
     * @param event the event to extract metadata from
     */
    public static void appendEnvelopeMetadata(JsonBuilder jb, Event event) {
        if (event instanceof TraceableEvent te) {
            if (te.processId() != null) {
                jb.appendString("processId", te.processId().toString());
            }
            if (te.occurredAt() != null) {
                jb.appendString("occurredAt", te.occurredAt().toString());
            }
        }
    }

    /**
     * Append error information (message, type) to the JSON builder.
     *
     * @param jb    the JSON builder
     * @param error the error to append (may be null)
     */
    public static void appendErrorInfo(JsonBuilder jb, Throwable error) {
        if (error == null) {
            return;
        }
        jb.beginObject("error");
        jb.appendString("message", error.getMessage());
        jb.appendString("type", error.getClass().getSimpleName());
        jb.endObject();
    }

    /**
     * Append root-level context fields (traceId, spanId, deliveredFrom, @timestamp)
     * to the JSON builder.
     *
     * @param jb      the JSON builder
     * @param context the caller-side logging context captured before the async operation
     */
    public static void appendRootContext(JsonBuilder jb, LogEventContext context) {
        if (context.traceId() != null) {
            jb.appendString("traceId", context.traceId());
        }
        if (context.spanId() != null) {
            jb.appendString("spanId", context.spanId());
        }
        if (context.deliveredFrom() != null) {
            jb.appendString("deliveredFrom", context.deliveredFrom());
        }
        jb.appendString("@timestamp", context.start().toString());
    }

    /**
     * Extract a human-readable event identifier from an event.
     *
     * @param event the event
     * @return the event ID as string, or {@code "unknown"} if not traceable
     */
    public static String extractEventId(Event event) {
        if (event instanceof TraceableEvent te && te.eventId() != null) {
            return te.eventId().toString();
        }
        return "unknown";
    }

    /**
     * Extract the payload object from an event.
     * <p>
     * If the event is an {@link Envelope}, returns the wrapped payload.
     * Otherwise, returns the event itself.
     *
     * @param event the event
     * @return the payload object
     */
    public static Object extractPayload(Event event) {
        if (event instanceof Envelope<?> envelope) {
            return envelope.payload();
        }
        return event;
    }

    /**
     * Extract the payload as a string, truncated to the specified maximum length.
     *
     * @param event            the event
     * @param maxPayloadLength maximum length of the payload string
     * @return the payload string, possibly truncated
     */
    public static String extractPayloadString(Event event, int maxPayloadLength) {
        Object payloadObj = extractPayload(event);
        if (payloadObj == null) {
            return "";
        }
        String payloadStr = payloadObj.toString();
        if (payloadStr.length() > maxPayloadLength) {
            return payloadStr.substring(0, maxPayloadLength) + "...";
        }
        return payloadStr;
    }
}
