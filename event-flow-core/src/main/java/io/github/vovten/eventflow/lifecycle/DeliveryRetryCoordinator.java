package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * The single owner of publish-outcome routing. It reads {@link RetryRouting} and
 * decides, for each classified {@link PublishOutcome}, whether the result is
 * recorded directly in the {@link StatusWriter} or handed to the durable
 * {@code LifecycleRepository} (accepted / publish-failed retry / abandoned
 * delivery retry). There are no {@code if (durable)} or
 * {@code if (requireAcceptedAck)} branches outside this class.
 * <p>
 * The {@code onSuccess} branches are exclusive — an event is either marked
 * published or accepted, never both. For a partial delivery the abandoned retry
 * is cleared before the {@code FAILED} transition is recorded.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class DeliveryRetryCoordinator {

    private static final Logger log = LoggerFactory.getLogger(DeliveryRetryCoordinator.class);

    private final RetryRouting routing;
    private final StatusWriter writer;
    private final String service;

    DeliveryRetryCoordinator(RetryRouting routing, StatusWriter writer, String service) {
        this.routing = Objects.requireNonNull(routing, "routing must not be null");
        this.writer = Objects.requireNonNull(writer, "writer must not be null");
        this.service = service;
    }

    /**
     * Routes a successful publish: durable retry without a required accepted ack
     * accepts through the repository; otherwise the event is marked published.
     *
     * @param attempt the publish attempt
     */
    void onSuccess(PublishAttempt attempt) {
        UUID eventId = attempt.identity().eventId();
        if (routing instanceof RetryRouting.Durable durable && !durable.options().requireAcceptedAck()) {
            durable.repository().onAccepted(eventId, attempt.attempt());
            log.debug("Event {} treated as ACCEPTED after successful publish", eventId);
            return;
        }
        writer.markPublished(eventId, attempt.identity().eventType(), attempt.attempt());
    }

    /**
     * Routes a failed publish: a durable, scheduler-independent failure schedules
     * a delivery retry; otherwise the event is marked failed directly.
     *
     * @param attempt the publish attempt
     * @param failure the bounded failure description
     */
    void onAllFailure(PublishAttempt attempt, FailureDetails failure) {
        UUID eventId = attempt.identity().eventId();
        if (routing instanceof RetryRouting.Durable durable && !attempt.retryContextPresent()) {
            Instant nextAttemptAt = Instant.now().plus(durable.options().deliveryRetryDelay());
            durable.repository().onPublishFailed(eventId, service, RetryReason.PUBLISH_FAILED,
                    nextAttemptAt, failure.type(), failure.message());
            log.warn("Event publication failed: {} — {} (delivery retry scheduled)",
                    eventId, failure.message());
            return;
        }
        if (writer.markFailed(eventId, failure.message())) {
            log.warn("Event publication failed: {} — {}", eventId, failure.message());
        } else {
            log.debug("Ignoring late publish failure for event {}: "
                    + "status is already newer or terminal", eventId);
        }
    }

    /**
     * Routes a partial delivery: an active delivery retry is abandoned (a retry
     * would duplicate delivery to the destinations that already received the
     * event), then the event is marked failed with the partial details.
     *
     * @param attempt the publish attempt
     * @param details the partial-failure description
     */
    void onPartial(PublishAttempt attempt, String details) {
        UUID eventId = attempt.identity().eventId();
        if (routing instanceof RetryRouting.Durable durable) {
            durable.repository().onDeliveryAbandoned(eventId);
        }
        if (writer.markFailed(eventId, details)) {
            log.error("Event delivered partially: {} — {} (no automatic retry; "
                    + "a manual retry may duplicate delivery)", eventId, details);
        } else {
            log.debug("Ignoring late partial publish result for event {}: "
                    + "status is already newer or terminal", eventId);
        }
    }
}