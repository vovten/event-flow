package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.repository.memory.InMemoryLifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.InMemoryEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@DisplayName("AckHandler Batching Tests")
class AckHandlerBatchingTest {

    private static final String SERVICE = "test-service";

    private final InMemoryEventStore eventStore = new InMemoryEventStore();
    private final InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();

    @Test
    @DisplayName("Should persist synchronously when no batcher is configured")
    void shouldPersistSynchronouslyWithoutBatcher() {
        UUID eventId = saveEvent();
        AckHandler handler = new AckHandler(
                new InMemoryLifecycleRepository(eventStore, retryStore),
                retryStore, SERVICE, options());

        handler.onEvent(successAck(eventId, SERVICE, 1));

        assertThat(status(eventId)).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should submit a HandledWrite to the batcher for a SuccessAck")
    void shouldSubmitHandledWrite() {
        LifecycleRepository repository = mock(LifecycleRepository.class);
        try (AckWriteBatcher batcher = batcher(repository)) {
            AckHandler handler = new AckHandler(repository, retryStore, SERVICE, options(), batcher);
            UUID eventId = saveEvent();

            handler.onEvent(successAck(eventId, SERVICE, 1));

            await().atMost(2, TimeUnit.SECONDS)
                    .untilAsserted(() -> verify(repository).applyAckBatch(anyList()));
            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<AckWrite>> captor = ArgumentCaptor.forClass(List.class);
            verify(repository).applyAckBatch(captor.capture());
            assertThat(captor.getValue()).hasSize(1)
                    .first()
                    .isInstanceOfSatisfying(HandledWrite.class,
                            write -> assertThat(write.eventId()).isEqualTo(eventId));
        }
    }

    @Test
    @DisplayName("Should submit an AcceptedWrite to the batcher for an AcceptedAck")
    void shouldSubmitAcceptedWrite() {
        LifecycleRepository repository = mock(LifecycleRepository.class);
        try (AckWriteBatcher batcher = batcher(repository)) {
            AckHandler handler = new AckHandler(repository, retryStore, SERVICE, options(), batcher);
            UUID eventId = saveEvent();

            handler.onEvent(acceptedAck(eventId, SERVICE));

            await().atMost(2, TimeUnit.SECONDS)
                    .untilAsserted(() -> verify(repository).applyAckBatch(anyList()));
            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<AckWrite>> captor = ArgumentCaptor.forClass(List.class);
            verify(repository).applyAckBatch(captor.capture());
            assertThat(captor.getValue()).hasSize(1)
                    .first()
                    .isInstanceOfSatisfying(AcceptedWrite.class,
                            write -> assertThat(write.eventId()).isEqualTo(eventId));
        }
    }

    @Test
    @DisplayName("Should not submit an ack for a foreign service")
    void shouldSkipForeignServiceAck() {
        LifecycleRepository repository = mock(LifecycleRepository.class);
        try (AckWriteBatcher batcher = batcher(repository)) {
            AckHandler handler = new AckHandler(repository, retryStore, SERVICE, options(), batcher);
            UUID eventId = saveEvent();

            handler.onEvent(successAck(eventId, "another-service", 1));

            verify(repository, never()).applyAckBatch(anyList());
            verify(repository, never()).tryOnHandled(any(), anyInt());
        }
    }

    @Test
    @DisplayName("Should apply a late success ack on the synchronous path")
    void shouldApplyLateSuccessWithoutBatcher() {
        LifecycleRepository repository = mock(LifecycleRepository.class);
        AckHandler handler = new AckHandler(repository, retryStore, SERVICE, options());
        UUID eventId = saveEvent();
        retryStore.schedule(RetryTask.pending(eventId, SERVICE, RetryKind.PROCESSING, 5,
                RetryReason.HANDLER_FAILED, Instant.now().plusSeconds(60), null));

        handler.onEvent(successAck(eventId, SERVICE, 1));

        // success is terminal and monotone: attempt 1 below the row's attempt 5
        // must not be discarded
        verify(repository).tryOnHandled(eventId, 1);
    }

    @Test
    @DisplayName("Should submit a late success ack to the batcher without local filtering")
    void shouldDelegateLateSuccessToBatcher() {
        LifecycleRepository repository = mock(LifecycleRepository.class);
        try (AckWriteBatcher batcher = batcher(repository)) {
            AckHandler handler = new AckHandler(repository, retryStore, SERVICE, options(), batcher);
            UUID eventId = saveEvent();
            retryStore.schedule(RetryTask.pending(eventId, SERVICE, RetryKind.PROCESSING, 5,
                    RetryReason.HANDLER_FAILED, Instant.now().plusSeconds(60), null));

            handler.onEvent(successAck(eventId, SERVICE, 1));

            await().atMost(2, TimeUnit.SECONDS)
                    .untilAsserted(() -> verify(repository).applyAckBatch(anyList()));
        }
    }

    @Test
    @DisplayName("Should apply queued publish and acceptance writes before a synchronous failure")
    void shouldDrainQueuedWritesBeforeFailure() {
        UUID eventId = saveEvent();
        LifecycleRepository repository = new InMemoryLifecycleRepository(eventStore, retryStore);
        try (AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofMillis(30_000), 100, 1))) {
            AckHandler handler = new AckHandler(repository, retryStore, SERVICE, options(), batcher);

            // A queued publish result accepts FAILED as a source status, so a
            // late flush would move the event back to PUBLISHED and the queued
            // acceptance would then finish on ACCEPTED.
            batcher.submit(new PublishedWrite(eventId, "test.TestEvent", 1));
            handler.onEvent(acceptedAck(eventId, SERVICE));
            handler.onEvent(failureAck(eventId, SERVICE, true));

            assertThat(status(eventId)).isEqualTo(EventStatus.FAILED);
        }
        assertThat(status(eventId)).isEqualTo(EventStatus.FAILED);
    }

    private AckWriteBatcher batcher(LifecycleRepository repository) {
        return new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofMillis(10), 100, 1));
    }

    private UUID saveEvent() {
        UUID eventId = UUID.randomUUID();
        eventStore.save(StoredEvent.newEvent(
                eventId, "test.TestEvent", SERVICE, "{}", null, EventStatus.PUBLISHED));
        return eventId;
    }

    private EventStatus status(UUID eventId) {
        return eventStore.findById(eventId).orElseThrow().status();
    }

    private static AckHandlerOptions options() {
        return new AckHandlerOptions(true, Duration.ofSeconds(30), Duration.ofMinutes(10),
                Duration.ofMinutes(5), 3);
    }

    private static SuccessAck successAck(UUID eventId, String service, int attempt) {
        return new SuccessAck(UUID.randomUUID(), eventId, "test.TestEvent", service,
                List.of(), null, Instant.now(), RetryKind.PROCESSING, attempt);
    }

    private static AcceptedAck acceptedAck(UUID eventId, String service) {
        return new AcceptedAck(UUID.randomUUID(), eventId, "test.TestEvent", service,
                1, 0L, List.of(), Instant.now());
    }

    private static FailureAck failureAck(UUID eventId, String service, boolean retryable) {
        return new FailureAck(UUID.randomUUID(), eventId, "test.TestEvent", service,
                "boom", List.of(), null, Instant.now(), RetryKind.PROCESSING, 1,
                retryable, List.of("listener"), IllegalStateException.class.getName(), 0L, null);
    }
}
