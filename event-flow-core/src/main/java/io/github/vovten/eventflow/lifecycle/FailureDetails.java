package io.github.vovten.eventflow.lifecycle;

/**
 * Bounded failure description for a {@link PublishOutcome}: the exception class
 * name (when the dispatch threw) and the error message. Bundling the
 * {@code (errorType, errorMessage)} clump into one value object keeps the
 * description in a single place instead of threading two loose parameters.
 *
 * @param type    exception class name, or {@code null} when the failure was not an exception
 * @param message error message or result summary, may be {@code null}
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
record FailureDetails(String type, String message) {
}