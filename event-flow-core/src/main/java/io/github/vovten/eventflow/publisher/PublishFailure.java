package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.lifecycle.EventLifecycle;

/**
 * A single failed publish attempt, reported to every {@link PublishFailureListener}.
 * <p>
 * Fields are kept bounded on purpose: {@code errorType} is an exception class name,
 * {@code retryAttempt} the attempt number from the retry context. Event ids and
 * destinations are deliberately absent — they are unbounded and belong to logs, not
 * to metrics dimensions.
 *
 * @param lifecycle          the lifecycle of the published event ({@code PERSISTED} or
 *                           {@code MANAGED})
 * @param reason             why the attempt counts as a failure
 * @param service            the publishing service name, or {@code null} when unset
 * @param eventType          the simple event type name used for routing/labels
 * @param retryAttempt       attempt number from the retry context ({@code 0} when the
 *                           event carries no retry context)
 * @param schedulerInitiated {@code true} when the attempt was triggered by a retry
 *                           scheduler (the {@code retry} dimension)
 * @param errorType          exception class name when the attempt failed with an
 *                           exception, {@code null} otherwise
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record PublishFailure(
        EventLifecycle lifecycle,
        FailureReason reason,
        String service,
        String eventType,
        int retryAttempt,
        boolean schedulerInitiated,
        String errorType) {

    /**
     * Why a publish attempt is counted as a failure.
     *
     * @author Vladimir Aleshkov
     * @since 2.0.0
     */
    public enum FailureReason {
        /**
         * The dispatch threw before returning a future.
         */
        EXCEPTION,
        /**
         * The dispatch completed with a {@code null} result.
         */
        NULL_RESULT,
        /**
         * Every destination failed.
         */
        ALL_FAILURE,
        /**
         * Only some destinations received the event; the missed ones are not retried
         * automatically.
         */
        PARTIAL_FAILURE
    }
}