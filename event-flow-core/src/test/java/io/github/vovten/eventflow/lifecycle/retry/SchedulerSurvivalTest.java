package io.github.vovten.eventflow.lifecycle.retry;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Scheduler survival after a failed cycle")
class SchedulerSurvivalTest {

    private static final String SERVICE = "test-service";
    private static final Duration INTERVAL = Duration.ofMillis(10);

    @Test
    @DisplayName("ManualRetryFlagBridge should continue after a failed cycle")
    void manualRetryFlagBridgeContinuesAfterFailure() {
        EventStore eventStore = mock(EventStore.class);
        when(eventStore.findManualRetryFlagged(anyString(), anyInt()))
                .thenThrow(new IllegalStateException("boom"))
                .thenReturn(List.of());
        ManualRetryFlagBridge bridge = new ManualRetryFlagBridge(
                eventStore, mock(LifecycleRepository.class),
                new ManualRetryFlagOptions(SERVICE, INTERVAL, 10, true, true));

        try {
            bridge.start();
            verify(eventStore, timeout(2000).atLeast(2))
                    .findManualRetryFlagged(eq(SERVICE), anyInt());
        } finally {
            bridge.stop();
        }
    }

    @Test
    @DisplayName("DeliveryRetryScheduler should continue after a failed cycle")
    void deliveryRetrySchedulerContinuesAfterFailure() {
        EventRetryStore retryStore = mock(EventRetryStore.class);
        when(retryStore.findDue(eq(RetryKind.DELIVERY), anyString(), any(), anyInt()))
                .thenThrow(new IllegalStateException("boom"))
                .thenReturn(List.of());
        DeliveryRetryScheduler scheduler = new DeliveryRetryScheduler(
                retryStore, mock(EventStore.class), mock(LifecycleRepository.class),
                mock(EventPublisher.class),
                new DeliveryRetryOptions(SERVICE, INTERVAL, Duration.ofSeconds(30),
                        Duration.ofSeconds(5), 2.0, 0.0, Duration.ofSeconds(30), 3, 100));

        try {
            scheduler.start();
            verify(retryStore, timeout(2000).atLeast(2))
                    .findDue(eq(RetryKind.DELIVERY), eq(SERVICE), any(), anyInt());
        } finally {
            scheduler.stop();
        }
    }

    @Test
    @DisplayName("ProcessingRetryScheduler should continue after a failed cycle")
    void processingRetrySchedulerContinuesAfterFailure() {
        EventRetryStore retryStore = mock(EventRetryStore.class);
        when(retryStore.findDue(eq(RetryKind.PROCESSING), anyString(), any(), anyInt()))
                .thenThrow(new IllegalStateException("boom"))
                .thenReturn(List.of());
        ProcessingRetryScheduler scheduler = new ProcessingRetryScheduler(
                retryStore, mock(EventStore.class), mock(LifecycleRepository.class),
                mock(EventPublisher.class),
                new ProcessingRetryOptions(SERVICE, INTERVAL, Duration.ofSeconds(30),
                        Duration.ofSeconds(5), 2.0, 0.0, Duration.ofSeconds(30), 3, 100));

        try {
            scheduler.start();
            verify(retryStore, timeout(2000).atLeast(2))
                    .findDue(eq(RetryKind.PROCESSING), eq(SERVICE), any(), anyInt());
        } finally {
            scheduler.stop();
        }
    }

    @Test
    @DisplayName("RetryWatchdog should continue after a failed cycle")
    void retryWatchdogContinuesAfterFailure() {
        EventStore eventStore = mock(EventStore.class);
        when(eventStore.findByStatusesAndService(anyList(), any(), anyInt(), anyString()))
                .thenThrow(new IllegalStateException("boom"))
                .thenReturn(List.of());
        RetryWatchdog watchdog = new RetryWatchdog(
                eventStore, mock(EventRetryStore.class),
                new RetryWatchdogOptions(SERVICE, INTERVAL, Duration.ofSeconds(30),
                        Duration.ofSeconds(30), Duration.ofSeconds(30), 100, true, true));

        try {
            watchdog.start();
            verify(eventStore, timeout(2000).atLeast(2))
                    .findByStatusesAndService(anyList(), any(), anyInt(), anyString());
        } finally {
            watchdog.stop();
        }
    }
}
