package io.github.vovten.eventflow.logging;

import org.slf4j.Logger;

import java.util.Arrays;
import java.util.Locale;

/**
 * Levels for structured event logging, ordered by severity:
 * {@code TRACE < DEBUG < INFO < WARN < ERROR} (declaration order equals severity rank).
 * <p>
 * Replaces raw level names ({@code "INFO"}, {@code "DEBUG"}, ...) in the logging
 * pipeline so that level comparison, validation and emission are type-safe and
 * implemented exactly once.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public enum LogLevel {
    TRACE, DEBUG, INFO, WARN, ERROR;

    /**
     * Parse a level name case-insensitively, trimming surrounding whitespace.
     *
     * @param raw the level name (e.g. {@code "debug"}); {@code null} is rejected
     * @return the parsed level
     * @throws IllegalArgumentException when the name is {@code null} or not a known level
     */
    public static LogLevel parse(String raw) {
        if (raw != null) {
            return switch (raw.trim().toUpperCase(Locale.ROOT)) {
                case "TRACE" -> TRACE;
                case "DEBUG" -> DEBUG;
                case "INFO" -> INFO;
                case "WARN" -> WARN;
                case "ERROR" -> ERROR;
                default -> throw new IllegalArgumentException(message(raw));
            };
        }
        throw new IllegalArgumentException(message(raw));
    }

    /**
     * All known level names for error messages: {@code [TRACE, DEBUG, INFO, WARN, ERROR]}.
     *
     * @return the bracketed, comma-separated list of level names
     */
    public static String names() {
        return Arrays.toString(values());
    }

    /**
     * Emit the pre-built log entry at this level on the given logger.
     *
     * @param logger the target logger
     * @param entry  the pre-formatted log entry
     * @throws IllegalStateException when a level constant is not handled (defensive)
     */
    public void emit(Logger logger, String entry) {
        switch (this) {
            case ERROR -> logger.error(entry);
            case WARN -> logger.warn(entry);
            case INFO -> logger.info(entry);
            case DEBUG -> logger.debug(entry);
            case TRACE -> logger.trace(entry);
            default -> throw new IllegalStateException("Unhandled log level: " + this);
        }
    }

    /**
     * Check whether the given logger would emit entries at this level.
     * <p>
     * Lets callers skip building an entry that the logger would discard anyway.
     *
     * @param logger the target logger
     * @return {@code true} when the logger is enabled for this level
     * @throws IllegalStateException when a level constant is not handled (defensive)
     */
    public boolean isEnabled(Logger logger) {
        return switch (this) {
            case ERROR -> logger.isErrorEnabled();
            case WARN -> logger.isWarnEnabled();
            case INFO -> logger.isInfoEnabled();
            case DEBUG -> logger.isDebugEnabled();
            case TRACE -> logger.isTraceEnabled();
            default -> throw new IllegalStateException("Unhandled log level: " + this);
        };
    }

    private static String message(String raw) {
        return "Invalid log level '" + raw + "': expected one of " + names();
    }
}
