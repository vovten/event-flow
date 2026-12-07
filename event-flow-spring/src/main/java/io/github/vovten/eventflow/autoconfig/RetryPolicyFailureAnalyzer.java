package io.github.vovten.eventflow.autoconfig;

import org.springframework.boot.diagnostics.AbstractFailureAnalyzer;
import org.springframework.boot.diagnostics.FailureAnalysis;

/**
 * Renders processing-retry configuration errors as a readable startup failure
 * with the offending property name and an actionable hint.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public class RetryPolicyFailureAnalyzer extends AbstractFailureAnalyzer<IllegalArgumentException> {

    private static final String PREFIX = "Invalid event-flow.dispatcher.processing-retry configuration: ";

    @Override
    protected FailureAnalysis analyze(Throwable rootFailure, IllegalArgumentException cause) {
        String message = cause.getMessage();
        if (message == null) {
            return null;
        }
        String property = offendingProperty(message);
        if (property == null) {
            return null;
        }
        return new FailureAnalysis(
                PREFIX + message,
                "Fix " + property + " and restart the application.",
                cause);
    }

    private static String offendingProperty(String message) {
        if (message.contains("jitter")) {
            return "event-flow.dispatcher.processing-retry.jitter (must be between 0 and 1)";
        }
        if (message.contains("maxDelay")) {
            return "event-flow.dispatcher.processing-retry.max-delay "
                    + "(must not be negative and must be >= initial-delay)";
        }
        if (message.contains("initialDelay")) {
            return "event-flow.dispatcher.processing-retry.initial-delay (must be positive)";
        }
        if (message.contains("localMaxRetries")) {
            return "event-flow.dispatcher.processing-retry.local-max-retries "
                    + "(must be >= 0 and <= total-retries)";
        }
        if (message.contains("totalRetries")) {
            return "event-flow.dispatcher.processing-retry.total-retries (must be >= 0)";
        }
        if (message.contains("multiplier")) {
            return "event-flow.dispatcher.processing-retry.multiplier (must be >= 1.0)";
        }
        return null;
    }
}
