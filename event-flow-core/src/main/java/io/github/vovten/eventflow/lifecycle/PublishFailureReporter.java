package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.publisher.PublishFailure;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * Reports a failed publish attempt to the {@link PublishFailureListener}. It is
 * the single translation point from a {@link PublishOutcome} to a
 * {@link PublishFailure.FailureReason} — it consumes the already-classified
 * outcome instead of re-interrogating {@link io.github.vovten.eventflow.transport.SendResults}.
 * <p>
 * The listener is a Null Object ({@link PublishFailureListener#none()}), so no
 * null check is needed; a throwing listener is logged and swallowed so
 * observability never breaks the lifecycle flow. Only {@code PERSISTED} and
 * {@code MANAGED} dispatches report here — {@code PLAIN} (lifecycle ack / NONE)
 * has no lifecycle record and never notifies.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class PublishFailureReporter {

    private static final Logger log = LoggerFactory.getLogger(PublishFailureReporter.class);

    private final PublishFailureListener listener;
    private final String service;

    PublishFailureReporter(String service, PublishFailureListener listener) {
        this.service = service;
        this.listener = Objects.requireNonNull(listener, "listener must not be null");
    }

    /**
     * Reports the outcome unless it is a success. Called exactly once per
     * dispatched attempt.
     *
     * @param lifecycle the lifecycle being dispatched ({@code PERSISTED} or {@code MANAGED})
     * @param attempt   the publish attempt
     * @param outcome   the classified dispatch outcome
     */
    void report(EventLifecycle lifecycle, PublishAttempt attempt, PublishOutcome outcome) {
        PublishFailure.FailureReason reason = toFailureReason(outcome);
        if (reason == null) {
            return;
        }
        String errorType = outcome instanceof PublishOutcome.Exceptional exceptional
                ? exceptional.failure().type()
                : null;
        String eventType = attempt.identity().eventType();
        try {
            listener.onPublishFailure(new PublishFailure(lifecycle, reason, service,
                    eventType, attempt.attempt(), attempt.retryContextPresent(), errorType));
        } catch (RuntimeException e) {
            log.warn("PublishFailureListener failed for event type {}", eventType, e);
        }
    }

    /**
     * Exhaustively translates an outcome into a failure reason; a success has no
     * reason ({@code null}) and is not reported.
     *
     * @param outcome the classified dispatch outcome
     * @return the failure reason, or {@code null} when the outcome is a success
     */
    private static PublishFailure.FailureReason toFailureReason(PublishOutcome outcome) {
        return switch (outcome) {
            case PublishOutcome.Success success -> null;
            case PublishOutcome.PartialFailure partial -> PublishFailure.FailureReason.PARTIAL_FAILURE;
            case PublishOutcome.AllFailure all -> PublishFailure.FailureReason.ALL_FAILURE;
            case PublishOutcome.Exceptional exceptional -> PublishFailure.FailureReason.EXCEPTION;
            case PublishOutcome.NullResult nullResult -> PublishFailure.FailureReason.NULL_RESULT;
        };
    }
}