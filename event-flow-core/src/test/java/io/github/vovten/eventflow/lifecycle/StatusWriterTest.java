package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.ack.AckWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.ack.CompletedWrite;
import io.github.vovten.eventflow.lifecycle.ack.PublishedWrite;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Unit tests for {@link StatusWriter}: the batched vs direct published-write
 * strategies, the guarded failed transition and the persisted-retry completion.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("StatusWriter Tests")
class StatusWriterTest {

    private final InMemoryEventStore store = new InMemoryEventStore();

    private void seed(UUID eventId, EventStatus status) {
        store.save(StoredEvent.newEvent(eventId, "TestEvent", "svc", "{}", null, status));
    }

    private EventStatus statusOf(UUID eventId) {
        return store.findById(eventId).orElseThrow().status();
    }

    @Test
    @DisplayName("Batched strategy queues a PublishedWrite and performs no direct transition")
    void batchedStrategyQueuesPublishedWrite() {
        AckWriteBatcher batcher = mock(AckWriteBatcher.class);
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        StatusWriter.create(store, batcher).markPublished(eventId, "TestEvent", 2);

        ArgumentCaptor<AckWrite> captor = ArgumentCaptor.forClass(AckWrite.class);
        verify(batcher).submit(captor.capture());
        PublishedWrite write = (PublishedWrite) captor.getValue();
        assertThat(write.eventId()).isEqualTo(eventId);
        assertThat(write.eventType()).isEqualTo("TestEvent");
        assertThat(write.attempt()).isEqualTo(2);
        assertThat(statusOf(eventId))
                .as("batched mode must not write PUBLISHED directly")
                .isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("Direct strategy transitions a NEW row to PUBLISHED")
    void directStrategyMarksPublished() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        StatusWriter.create(store, null).markPublished(eventId, "TestEvent", 0);

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("A late publish success does not overwrite a terminal status")
    void latePublishSuccessIsIgnored() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.HANDLED);

        StatusWriter.create(store, null).markPublished(eventId, "TestEvent", 0);

        assertThat(statusOf(eventId))
                .as("HANDLED is terminal and not in PUBLISH_RESULT_SOURCES")
                .isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("markFailed transitions NEW to FAILED and reports applied")
    void markFailedTransitionsToFailed() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        boolean applied = StatusWriter.create(store, null).markFailed(eventId, "boom");

        assertThat(applied).isTrue();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.FAILED);
        assertThat(store.findById(eventId).orElseThrow().errorDetails()).isEqualTo("boom");
    }

    @Test
    @DisplayName("markFailed on a terminal status is rejected and reports not applied")
    void markFailedOnTerminalIsRejected() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.HANDLED);

        boolean applied = StatusWriter.create(store, null).markFailed(eventId, "boom");

        assertThat(applied).isFalse();
        assertThat(statusOf(eventId)).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("completePersistedRetry keeps the event UNDEFINED")
    void completePersistedRetryStaysUndefined() {
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        StatusWriter.create(store, null).completePersistedRetry(eventId, "TestEvent");

        assertThat(statusOf(eventId)).isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("Batched strategy queues a CompletedWrite and performs no direct write")
    void batchedStrategyQueuesCompletedWrite() {
        AckWriteBatcher batcher = mock(AckWriteBatcher.class);
        UUID eventId = UUID.randomUUID();
        seed(eventId, EventStatus.NEW);

        StatusWriter.create(store, batcher).completePersistedRetry(eventId, "TestEvent");

        ArgumentCaptor<AckWrite> captor = ArgumentCaptor.forClass(AckWrite.class);
        verify(batcher).submit(captor.capture());
        CompletedWrite write = (CompletedWrite) captor.getValue();
        assertThat(write.eventId()).isEqualTo(eventId);
        assertThat(write.eventType()).isEqualTo("TestEvent");
        assertThat(statusOf(eventId))
                .as("batched mode must not write UNDEFINED directly")
                .isEqualTo(EventStatus.NEW);
    }
}