package io.github.vovten.eventflow.lifecycle;

import java.util.Objects;

/**
 * Thin dispatcher from a classified {@link PublishOutcome} to the
 * {@link DeliveryRetryCoordinator}: one exhaustive switch translates the outcome
 * into the coordinator's {@code onSuccess} / {@code onAllFailure} /
 * {@code onPartial} calls. It carries no routing policy — no
 * {@code if (durable)} or {@code if (requireAcceptedAck)} lives here — so the
 * translation of an outcome and the routing policy stay separate reasons to change.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class PublishOutcomeRecorder {

    private final DeliveryRetryCoordinator coordinator;

    PublishOutcomeRecorder(DeliveryRetryCoordinator coordinator) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator must not be null");
    }

    /**
     * Records the classified outcome by delegating to the coordinator.
     *
     * @param attempt the publish attempt
     * @param outcome the classified dispatch outcome
     */
    void record(PublishAttempt attempt, PublishOutcome outcome) {
        switch (outcome) {
            case PublishOutcome.Success success -> coordinator.onSuccess(attempt);
            case PublishOutcome.PartialFailure partial -> coordinator.onPartial(attempt, partial.details());
            case PublishOutcome.AllFailure all ->
                    coordinator.onAllFailure(attempt, new FailureDetails(null, all.summary()));
            case PublishOutcome.Exceptional exceptional ->
                    coordinator.onAllFailure(attempt, exceptional.failure());
            case PublishOutcome.NullResult nullResult ->
                    coordinator.onAllFailure(attempt, new FailureDetails(null, "null result"));
        }
    }
}