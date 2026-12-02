package io.github.vovten.eventflow.lifecycle.retry;

import io.github.vovten.eventflow.lifecycle.retry.store.InMemoryEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.retry.repository.memory.InMemoryLifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("ManualRetryFlagBridge Tests")
class ManualRetryFlagBridgeTest {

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
    @DisplayName("Should bridge a flagged event into a pending processing retry")
    void shouldBridgeFlaggedEvent() {
        eventStore.updateStatus(eventId, EventStatus.FAILED, "error");
        eventStore.markForRetry(eventId);
        ManualRetryFlagBridge bridge = bridge(false, true);

        bridge.bridgeCycle();

        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.NEW);
        RetryTask task = retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow();
        assertThat(task.state()).isEqualTo(RetryState.PENDING);
        assertThat(task.attempt()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should use delivery for a published event when both domains are enabled")
    void shouldUseDeliveryForPublishedEvent() {
        eventStore.updateStatus(eventId, EventStatus.PUBLISHED, null);
        eventStore.markForRetry(eventId);
        ManualRetryFlagBridge bridge = bridge(true, true);

        bridge.bridgeCycle();

        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isPresent();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should use delivery when processing retries are disabled")
    void shouldUseDeliveryWhenProcessingDisabled() {
        eventStore.updateStatus(eventId, EventStatus.FAILED, "error");
        eventStore.markForRetry(eventId);
        ManualRetryFlagBridge bridge = bridge(true, false);

        bridge.bridgeCycle();

        assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isPresent();
        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
    }

    @Test
    @DisplayName("Should ignore events without the manual retry flag")
    void shouldIgnoreUnflaggedEvent() {
        ManualRetryFlagBridge bridge = bridge(false, true);

        bridge.bridgeCycle();

        assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
        assertThat(eventStore.findById(eventId).orElseThrow().status())
                .isEqualTo(EventStatus.NEW);
    }

    private ManualRetryFlagBridge bridge(boolean deliveryEnabled, boolean processingEnabled) {
        return new ManualRetryFlagBridge(eventStore, repository,
                new ManualRetryFlagOptions(SERVICE, Duration.ofHours(1), 10,
                        deliveryEnabled, processingEnabled));
    }
}
