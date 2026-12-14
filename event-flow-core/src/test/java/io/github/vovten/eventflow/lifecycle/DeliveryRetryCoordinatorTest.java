package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link DeliveryRetryCoordinator}: the exclusive success routing,
 * the durable vs direct failure routing and the partial-delivery abandon ordering.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("DeliveryRetryCoordinator Tests")
class DeliveryRetryCoordinatorTest {

    private static final String SERVICE = "svc";

    private final InMemoryEventStore store = new InMemoryEventStore();
    private final LifecycleRepository repository = mock(LifecycleRepository.class);
    private final StatusWriter writer = StatusWriter.create(store, null);

    private void seed(UUID eventId, EventStatus status) {
        store.save(StoredEvent.newEvent(eventId, "TestEvent", SERVICE, "{}", null, status));
    }

    private EventStatus statusOf(UUID eventId) {
        return store.findById(eventId).orElseThrow().status();
    }

    private PublishAttempt attempt(UUID eventId, int attempt, boolean retryContext) {
        return new PublishAttempt(new EventIdentity(eventId, "TestEvent"), attempt, retryContext);
    }

    private DeliveryRetryCoordinator durable(boolean requireAcceptedAck) {
        return new DeliveryRetryCoordinator(
                new RetryRouting.Durable(repository,
                        new EventLifecyclePublisherOptions(requireAcceptedAck, Duration.ofSeconds(5))),
                writer, SERVICE);
    }

    private DeliveryRetryCoordinator none() {
        return new DeliveryRetryCoordinator(new RetryRouting.None(), writer, SERVICE);
    }

    @Test
    @DisplayName("onSuccess with None routing marks the event published")
    void successNoneMarksPublished() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        none().onSuccess(attempt(eventId, 0, false));

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.PUBLISHED);
        verify(repository, never()).onAccepted(any(), anyInt());
    }

    @Test
    @DisplayName("onSuccess with durable routing and required ack marks published (not accepted)")
    void successDurableRequireAckMarksPublished() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        durable(true).onSuccess(attempt(eventId, 0, false));

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.PUBLISHED);
        verify(repository, never()).onAccepted(any(), anyInt());
    }

    @Test
    @DisplayName("onSuccess with durable routing and no required ack accepts via the repository")
    void successDurableNoAckAccepts() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        durable(false).onSuccess(attempt(eventId, 3, false));

        verify(repository).onAccepted(eventId, 3);
        assertThat(statusOf(eventId))
                .as("accepted path must not also mark published (exclusive branches)")
                .isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("onAllFailure with durable routing schedules a delivery retry")
    void allFailureDurableSchedulesRetry() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);
        FailureDetails failure = new FailureDetails("IOException", "timeout");

        durable(false).onAllFailure(attempt(eventId, 0, false), failure);

        verify(repository).onPublishFailed(eq(eventId), eq(SERVICE), eq(RetryReason.PUBLISH_FAILED),
                any(Instant.class), eq("IOException"), eq("timeout"));
        assertThat(statusOf(eventId))
                .as("durable retry path leaves the store transition to the repository")
                .isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("onAllFailure with None routing marks the event failed directly")
    void allFailureNoneMarksFailed() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        none().onAllFailure(attempt(eventId, 0, false), new FailureDetails(null, "boom"));

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
        verify(repository, never()).onPublishFailed(any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("onAllFailure with a scheduler-initiated attempt does not schedule a retry")
    void allFailureSchedulerInitiatedMarksFailed() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        durable(false).onAllFailure(attempt(eventId, 2, true), new FailureDetails(null, "boom"));

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
        verify(repository, never()).onPublishFailed(any(), any(), any(), any(), any(), any());
    }

    @Test
    @DisplayName("onPartial with durable routing abandons the retry then marks failed")
    void partialDurableAbandonsThenMarksFailed() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        durable(false).onPartial(attempt(eventId, 0, false), "partial delivery: 1/2 succeeded");

        verify(repository).onDeliveryAbandoned(eventId);
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
        assertThat(store.findById(eventId).orElseThrow().errorDetails())
                .isEqualTo("partial delivery: 1/2 succeeded");
    }

    @Test
    @DisplayName("onPartial with None routing marks failed without touching a repository")
    void partialNoneMarksFailed() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        none().onPartial(attempt(eventId, 0, false), "partial delivery: 1/2 succeeded");

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
        verify(repository, never()).onDeliveryAbandoned(any());
    }
}