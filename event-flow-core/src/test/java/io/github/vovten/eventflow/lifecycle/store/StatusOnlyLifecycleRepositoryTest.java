package io.github.vovten.eventflow.lifecycle.store;

import io.github.vovten.eventflow.lifecycle.AckHandler;
import io.github.vovten.eventflow.lifecycle.AckHandlerOptions;
import io.github.vovten.eventflow.lifecycle.SuccessAck;
import io.github.vovten.eventflow.lifecycle.retry.RetryReason;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("StatusOnlyLifecycleRepository Tests")
class StatusOnlyLifecycleRepositoryTest {

    private InMemoryEventStore eventStore;
    private StatusOnlyLifecycleRepository repository;

    @BeforeEach
    void setUp() {
        eventStore = new InMemoryEventStore();
        repository = new StatusOnlyLifecycleRepository(eventStore);
    }

    @Test
    @DisplayName("Should move an event from NEW to ACCEPTED and then HANDLED")
    void shouldAcceptThenHandle() {
        UUID eventId = newEvent(EventStatus.NEW);

        assertThat(repository.tryOnAccepted(eventId, 1)).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.ACCEPTED);

        assertThat(repository.tryOnHandled(eventId, 1)).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should record a retryable processing failure as FAILED")
    void shouldRecordRetryableFailureAsFailed() {
        UUID eventId = newEvent(EventStatus.ACCEPTED);

        boolean applied = repository.tryOnProcessingFailed(eventId, "svc", 1, true,
                Instant.now(), null, "RuntimeException", "boom");

        assertThat(applied).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
        assertThat(eventStore.findById(eventId).orElseThrow().errorDetails()).contains("boom");
    }

    @Test
    @DisplayName("Should record a terminal processing failure as DEAD")
    void shouldRecordTerminalFailureAsDead() {
        UUID eventId = newEvent(EventStatus.ACCEPTED);

        boolean applied = repository.tryOnProcessingFailed(eventId, "svc", 1, false,
                Instant.now(), null, "RuntimeException", "boom");

        assertThat(applied).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.DEAD);
    }

    @Test
    @DisplayName("Should record processing-disabled failure as FAILED")
    void shouldRecordProcessingDisabledAsFailed() {
        UUID eventId = newEvent(EventStatus.ACCEPTED);

        assertThat(repository.tryOnProcessingDisabled(eventId, "RuntimeException", "boom")).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
    }

    @Test
    @DisplayName("Should record no-handler and dead-letter outcomes as DEAD")
    void shouldRecordDeadOutcomes() {
        UUID noHandlerId = newEvent(EventStatus.ACCEPTED);
        UUID deadLetterId = newEvent(EventStatus.ACCEPTED);

        assertThat(repository.tryOnNoHandler(noHandlerId, "svc", 1,
                "NoHandler", "missing")).isTrue();
        assertThat(statusOf(noHandlerId)).isEqualTo(EventStatus.DEAD);

        assertThat(repository.tryOnDeadLetter(deadLetterId, "svc", RetryKind.PROCESSING,
                RetryReason.HANDLER_FAILED, "RuntimeException", "boom")).isTrue();
        assertThat(statusOf(deadLetterId)).isEqualTo(EventStatus.DEAD);
    }

    @Test
    @DisplayName("Should reset an event for manual retry")
    void shouldResetForManualRetry() {
        UUID eventId = newEvent(EventStatus.FAILED);

        assertThat(repository.tryMarkForRetry(eventId, "svc")).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("Should report unknown events as not processed")
    void shouldRejectUnknownEvents() {
        UUID unknown = UUID.randomUUID();

        assertThat(repository.tryOnAccepted(unknown, 1)).isFalse();
        assertThat(repository.tryOnHandled(unknown, 1)).isFalse();
        assertThat(repository.tryOnProcessingFailed(unknown, "svc", 1, true,
                Instant.now(), null, null, null)).isFalse();
        assertThat(repository.tryOnNoHandler(unknown, "svc", 1, null, null)).isFalse();
        assertThat(repository.tryOnDeadLetter(unknown, "svc", RetryKind.PROCESSING,
                RetryReason.HANDLER_FAILED, null, null)).isFalse();
        assertThat(repository.tryMarkForRetry(unknown, "svc")).isFalse();
    }

    @Test
    @DisplayName("Should not roll back HANDLED on a late AcceptedAck")
    void shouldNotRollBackHandledOnLateAccepted() {
        UUID eventId = newEvent(EventStatus.NEW);
        assertThat(repository.tryOnHandled(eventId, 1)).isTrue();

        assertThat(repository.tryOnAccepted(eventId, 1)).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.HANDLED);

        assertThat(repository.tryOnHandled(eventId, 1)).isFalse();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should transition publish failure to FAILED and leave delivery abandon status unchanged")
    void shouldRecordPublishFailure() {
        UUID eventId = newEvent(EventStatus.NEW);

        repository.onPublishFailed(eventId, "svc", RetryReason.PUBLISH_FAILED,
                Instant.now(), "RuntimeException", "boom");

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);

        UUID acceptedId = newEvent(EventStatus.ACCEPTED);
        repository.onDeliveryAbandoned(acceptedId);
        assertThat(statusOf(acceptedId)).isEqualTo(EventStatus.ACCEPTED);
    }

    @Test
    @DisplayName("Should process a SuccessAck through the status-only AckHandler")
    void shouldProcessSuccessAckWithoutRetryStore() {
        UUID eventId = newEvent(EventStatus.PUBLISHED);
        AckHandler handler = new AckHandler(repository, "test-service",
                new AckHandlerOptions(false, Duration.ofMillis(100), Duration.ofSeconds(5),
                        Duration.ofSeconds(5), 0));
        SuccessAck ack = new SuccessAck(UUID.randomUUID(), eventId, "TestEvent",
                "test-service", List.of(), null, Instant.now(), RetryKind.PROCESSING, 1);

        handler.onEvent(ack);

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should allow different events to transition concurrently without a global lock")
    void shouldAllowDifferentEventsConcurrently() throws Exception {
        BlockingEventStore blockingStore = new BlockingEventStore();
        UUID blockedId = UUID.randomUUID();
        UUID freeId = UUID.randomUUID();
        blockingStore.save(StoredEvent.newEvent(blockedId, "TestEvent", "svc", "{}", null,
                EventStatus.ACCEPTED));
        blockingStore.save(StoredEvent.newEvent(freeId, "TestEvent", "svc", "{}", null,
                EventStatus.ACCEPTED));
        StatusOnlyLifecycleRepository concurrentRepository =
                new StatusOnlyLifecycleRepository(blockingStore);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> blocked = executor.submit(
                    () -> concurrentRepository.tryOnHandled(blockedId, 1));
            assertThat(blockingStore.awaitBlocked()).isTrue();

            Future<Boolean> free = executor.submit(
                    () -> concurrentRepository.tryOnHandled(freeId, 1));
            assertThat(free.get(2, TimeUnit.SECONDS)).isTrue();
            assertThat(blockingStore.findById(freeId).orElseThrow().status())
                    .isEqualTo(EventStatus.HANDLED);

            blockingStore.releaseBlocked();
            assertThat(blocked.get(2, TimeUnit.SECONDS)).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("Should keep the final HANDLED status when AcceptedAck and SuccessAck race")
    void shouldKeepHandledWhenAcksRace() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 50; i++) {
                UUID eventId = newEvent(EventStatus.PUBLISHED);
                CyclicBarrier barrier = new CyclicBarrier(2);

                Future<Boolean> accepted = executor.submit(() -> {
                    barrier.await(2, TimeUnit.SECONDS);
                    return repository.tryOnAccepted(eventId, 1);
                });
                Future<Boolean> handled = executor.submit(() -> {
                    barrier.await(2, TimeUnit.SECONDS);
                    return repository.tryOnHandled(eventId, 1);
                });

                accepted.get(2, TimeUnit.SECONDS);
                handled.get(2, TimeUnit.SECONDS);
                assertThat(statusOf(eventId)).isEqualTo(EventStatus.HANDLED);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    private UUID newEvent(EventStatus status) {
        UUID eventId = UUID.randomUUID();
        eventStore.save(StoredEvent.newEvent(eventId, "TestEvent", "test-service",
                "{}", null, status));
        return eventId;
    }

    private EventStatus statusOf(UUID eventId) {
        return eventStore.findById(eventId).orElseThrow().status();
    }

    private static final class BlockingEventStore extends InMemoryEventStore {

        private final CountDownLatch blocked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        @Override
        public boolean transitionStatus(UUID eventId, Set<EventStatus> allowedSources,
                                        EventStatus target, String errorDetails) {
            if (blocked.getCount() > 0) {
                blocked.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            return super.transitionStatus(eventId, allowedSources, target, errorDetails);
        }

        boolean awaitBlocked() throws InterruptedException {
            return blocked.await(2, TimeUnit.SECONDS);
        }

        void releaseBlocked() {
            release.countDown();
        }
    }
}
