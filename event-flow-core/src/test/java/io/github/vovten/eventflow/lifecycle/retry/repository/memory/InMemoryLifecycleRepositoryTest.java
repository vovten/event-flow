package io.github.vovten.eventflow.lifecycle.retry.repository.memory;

import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.retry.store.InMemoryEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("InMemoryLifecycleRepository Tests")
class InMemoryLifecycleRepositoryTest {

    private static final String SERVICE = "test-service";

    private InMemoryEventStore eventStore;
    private InMemoryEventRetryStore retryStore;
    private InMemoryLifecycleRepository repository;
    private UUID eventId;

    @BeforeEach
    void setUp() {
        eventStore = new InMemoryEventStore();
        retryStore = new InMemoryEventRetryStore();
        repository = new InMemoryLifecycleRepository(eventStore, retryStore);
        eventId = UUID.randomUUID();
        eventStore.save(StoredEvent.newEvent(
                eventId, "test.TestEvent", SERVICE, "{}", null));
    }

    @Test
    @DisplayName("Should record a publish failure and schedule delivery retry")
    void shouldRecordPublishFailure() {
        repository.onPublishFailed(eventId, SERVICE, RetryReason.PUBLISH_FAILED,
                Instant.now().plusSeconds(5), "Type", "error");

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
        RetryTask task = retryStore.find(eventId, RetryKind.DELIVERY).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.reason()).isEqualTo(RetryReason.PUBLISH_FAILED);
    }

    @Test
    @DisplayName("Should record acceptance and clear delivery retry")
    void shouldRecordAcceptance() {
        repository.onPublishFailed(eventId, SERVICE, RetryReason.PUBLISH_FAILED,
                Instant.now().plusSeconds(5), null, null);
        eventStore.transitionStatus(eventId, java.util.Set.of(EventStatus.FAILED),
                EventStatus.PUBLISHED, null);

        repository.onAccepted(eventId, 1);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.ACCEPTED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
    }

    @Test
    @DisplayName("Should reject acceptance from a future delivery attempt")
    void shouldRejectFutureDeliveryAttempt() {
        retryStore.schedule(RetryTask.pending(
                eventId, SERVICE, RetryKind.DELIVERY, 2,
                RetryReason.PUBLISH_FAILED, Instant.now().minusSeconds(1), null));

        boolean applied = repository.tryOnAccepted(eventId, 99);

        assertThat(applied).isFalse();
        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.NEW);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY).orElseThrow().attempt())
                .isEqualTo(2);
    }

    @Test
    @DisplayName("Should keep FAILED when acceptance arrives late")
    void shouldKeepFailedOnLateAcceptance() {
        eventStore.transitionStatus(eventId, java.util.Set.of(EventStatus.NEW),
                EventStatus.FAILED, "error");

        repository.onAccepted(eventId, 1);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
    }

    @Test
    @DisplayName("Should clear the delivery retry without changing the status when delivery is abandoned")
    void shouldAbandonDeliveryRetry() {
        repository.onPublishFailed(eventId, SERVICE, RetryReason.PUBLISH_FAILED,
                Instant.now().plusSeconds(5), null, null);

        repository.onDeliveryAbandoned(eventId);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
    }

    @Test
    @DisplayName("Should record retryable processing failure")
    void shouldRecordRetryableProcessingFailure() {
        repository.onProcessingFailed(eventId, SERVICE, 2, true,
                Instant.now().plusSeconds(10), "payment", "Type", "error");

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.attempt()).isEqualTo(2);
        assertThat(task.policyName()).isEqualTo("payment");
    }

    @Test
    @DisplayName("Should record permanent processing failure as dead")
    void shouldRecordPermanentProcessingFailure() {
        repository.onProcessingFailed(eventId, SERVICE, 1, false,
                Instant.now(), null, "Type", "error");

        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.DEAD);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.DEAD);
    }

    @Test
    @DisplayName("Should not create retry rows for a healthy lifecycle")
    void shouldNotCreateRetryRowsForHealthyEvent() {
        repository.onAccepted(eventId, 1);
        repository.onHandled(eventId, 1);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should record successful handling and clear retries")
    void shouldRecordHandled() {
        repository.onProcessingFailed(eventId, SERVICE, 1, true,
                Instant.now().plusSeconds(10), null, null, "error");

        repository.onHandled(eventId, 2);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
    }

    @Test
    @DisplayName("Should resurrect a dead event for manual retry")
    void shouldResurrectDeadEvent() {
        repository.onProcessingFailed(eventId, SERVICE, 1, false,
                Instant.now(), "payment", "Type", "error");
        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.DEAD);

        repository.markForRetry(eventId, SERVICE);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.attempt()).isEqualTo(1);
        assertThat(task.policyName()).isEqualTo("payment");
    }

    @Test
    @DisplayName("Should record a disabled-processing failure without creating a processing row")
    void shouldRecordProcessingDisabled() {
        retryStore.schedule(RetryTask.pending(eventId, SERVICE, RetryKind.DELIVERY, 1,
                RetryReason.PUBLISH_FAILED, Instant.now(), null));

        repository.onProcessingDisabled(eventId, "Type", "error");

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isEmpty();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should record no-handler as dead")
    void shouldRecordNoHandler() {
        repository.onNoHandler(eventId, SERVICE, 1, "Type", "no handler");

        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.DEAD);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.DEAD);
        assertThat(task.reason()).isEqualTo(RetryReason.NO_HANDLER);
    }

    @Test
    @DisplayName("Should report whether manual retry was applied")
    void shouldReportManualRetryApplied() {
        repository.onProcessingFailed(eventId, SERVICE, 1, false,
                Instant.now(), "payment", "Type", "error");
        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.DEAD);
        int retryCount = eventStore.findById(eventId).orElseThrow().retryCount();

        assertThat(repository.tryMarkForRetry(eventId, SERVICE)).isTrue();
        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);
        assertThat(eventStore.findById(eventId).orElseThrow().retryCount()).isEqualTo(retryCount);
        assertThat(repository.tryMarkForRetry(eventId, SERVICE))
                .as("manual retry must not be applied twice while the event is NEW")
                .isFalse();
        assertThat(repository.tryMarkForRetry(UUID.randomUUID(), SERVICE))
                .as("manual retry must report an unknown event")
                .isFalse();
    }

    @Test
    @DisplayName("Should bridge a manual retry flag into a pending retry row")
    void shouldBridgeManualRetryFlag() {
        eventStore.transitionStatus(eventId, java.util.Set.of(EventStatus.NEW),
                EventStatus.FAILED, "error");
        eventStore.markForRetry(eventId);
        int retryCount = eventStore.findById(eventId).orElseThrow().retryCount();

        boolean bridged = repository.ensureManualRetryFromFlag(
                eventId, SERVICE, RetryKind.PROCESSING);

        assertThat(bridged).isTrue();
        StoredEvent event = eventStore.findById(eventId).orElseThrow();
        assertThat(event.status()).isEqualTo(EventStatus.NEW);
        assertThat(event.retryCount()).isEqualTo(retryCount);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.attempt()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should not touch an in-progress retry row when bridging a manual flag")
    void shouldNotTouchInProgressRowWhenBridging() {
        Instant deadline = Instant.now().plusSeconds(60);
        retryStore.schedule(RetryTask.pending(eventId, SERVICE, RetryKind.PROCESSING, 4,
                RetryReason.HANDLER_FAILED, Instant.now(), null));
        assertThat(retryStore.claim(eventId, RetryKind.PROCESSING, "worker", deadline)).isTrue();
        eventStore.updateStatus(eventId, EventStatus.FAILED, "error");
        eventStore.markForRetry(eventId);

        boolean bridged = repository.ensureManualRetryFromFlag(
                eventId, SERVICE, RetryKind.PROCESSING);

        assertThat(bridged).isFalse();
        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .as("the event transition must survive the in-progress guard")
                .isEqualTo(EventStatus.NEW);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.IN_PROGRESS);
        assertThat(task.attempt()).isEqualTo(4);
        assertThat(task.claimedBy()).isEqualTo("worker");
    }

    @Test
    @DisplayName("Should keep an existing retry domain when bridging a manual flag")
    void shouldKeepExistingRetryDomainWhenBridging() {
        retryStore.schedule(RetryTask.pending(eventId, SERVICE, RetryKind.DELIVERY, 2,
                RetryReason.PUBLISH_FAILED, Instant.now(), "delivery"));
        eventStore.updateStatus(eventId, EventStatus.FAILED, "error");
        eventStore.markForRetry(eventId);

        assertThat(repository.ensureManualRetryFromFlag(
                eventId, SERVICE, RetryKind.PROCESSING)).isTrue();

        RetryTask task = retryStore.find(eventId, RetryKind.DELIVERY).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.attempt()).isEqualTo(1);
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should not bridge an event whose flag was already cleared")
    void shouldNotBridgeWithoutFlag() {
        eventStore.transitionStatus(eventId, java.util.Set.of(EventStatus.NEW),
                EventStatus.FAILED, "error");

        assertThat(repository.ensureManualRetryFromFlag(
                eventId, SERVICE, RetryKind.PROCESSING)).isFalse();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should dead-letter an explicit retry kind")
    void shouldDeadLetterExplicitKind() {
        repository.onDeadLetter(eventId, SERVICE, RetryKind.DELIVERY,
                RetryReason.ACK_TIMEOUT, "Type", "timeout");

        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.DEAD);
        RetryTask task = retryStore.find(eventId, RetryKind.DELIVERY).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.DEAD);
        assertThat(task.reason()).isEqualTo(RetryReason.ACK_TIMEOUT);
    }

    @Test
    @DisplayName("Should reset an event for manual retry")
    void shouldMarkForRetry() {
        repository.onProcessingFailed(eventId, SERVICE, 1, false,
                Instant.now(), "payment", "Type", "error");

        repository.markForRetry(eventId, SERVICE);

        assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.attempt()).isEqualTo(1);
        assertThat(task.policyName()).isEqualTo("payment");
    }
}
