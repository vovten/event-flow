package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.retry.store.InMemoryEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("EventCleanupScheduler Tests")
class EventCleanupSchedulerTest {

    private InMemoryEventStore eventStore;
    private Instant oldTimestamp;
    private Instant recentTimestamp;

    @BeforeEach
    void setUp() {
        eventStore = new InMemoryEventStore();
        oldTimestamp = Instant.now().minusSeconds(3600); // 1 hour ago
        recentTimestamp = Instant.now();
    }

    private EventCleanupScheduler scheduler(Duration maxAge, int batchSize) {
        return new EventCleanupScheduler(
                eventStore,
                Duration.ofMinutes(1),
                maxAge,
                batchSize,
                Duration.ZERO
        );
    }

    private UUID createEvent(EventStatus status, Instant updatedAt) {
        return createEvent(status, updatedAt, null);
    }

    private UUID createEvent(EventStatus status, Instant updatedAt, String errorDetails) {
        UUID id = UUID.randomUUID();
        StoredEvent stored = new StoredEvent(
                id, "test.TestEvent", null, "{\"data\":\"test\"}", null, null,
                status, 0, false, updatedAt, updatedAt, errorDetails
        );
        eventStore.save(stored);
        return id;
    }

    private UUID saveEvent(InMemoryEventStore store, EventStatus status, Instant updatedAt) {
        UUID id = UUID.randomUUID();
        store.save(new StoredEvent(
                id, "test.TestEvent", null, "{\"data\":\"test\"}", null, null,
                status, 0, false, updatedAt, updatedAt, null));
        return id;
    }

    private EventCleanupScheduler schedulerWithRetries(InMemoryEventRetryStore retryStore,
                                                      Duration deadLetterMaxAge) {
        return schedulerWithRetries(retryStore, deadLetterMaxAge, 100);
    }

    private EventCleanupScheduler schedulerWithRetries(InMemoryEventRetryStore retryStore,
                                                      Duration deadLetterMaxAge, int batchSize) {
        return new EventCleanupScheduler(
                eventStore,
                Duration.ofMinutes(1),
                Duration.ofMinutes(30),
                batchSize,
                Duration.ZERO,
                retryStore,
                deadLetterMaxAge
        );
    }

    @Nested
    @DisplayName("retry-aware cleanup")
    class RetryAwareCleanup {

        @Test
        @DisplayName("does not delete a terminal event with a pending retry row")
        void keepsTerminalEventWithPendingRetry() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            UUID eventId = createEvent(EventStatus.HANDLED, oldTimestamp);
            retryStore.schedule(RetryTask.pending(eventId, "test-service", RetryKind.DELIVERY,
                    1, RetryReason.PUBLISH_FAILED, Instant.now(), null));

            schedulerWithRetries(retryStore, Duration.ofDays(30)).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isPresent();
            assertThat(retryStore.find(eventId, RetryKind.DELIVERY)).isPresent();
        }

        @Test
        @DisplayName("deletes a terminal event together with its dead retry row")
        void deletesTerminalEventWithDeadRetryRow() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            UUID eventId = createEvent(EventStatus.HANDLED, oldTimestamp);
            retryStore.schedule(RetryTask.pending(eventId, "test-service", RetryKind.PROCESSING,
                            1, RetryReason.HANDLER_FAILED, oldTimestamp, "payment")
                    .withDead(RetryReason.HANDLER_FAILED, "Type", "error"));

            schedulerWithRetries(retryStore, Duration.ofDays(30)).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isEmpty();
            assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
        }

        @Test
        @DisplayName("deletes a dead-lettered event after dead-letter retention")
        void deletesDeadLetterAfterRetention() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            UUID eventId = createEvent(EventStatus.DEAD, oldTimestamp);
            retryStore.schedule(RetryTask.pending(eventId, "test-service", RetryKind.PROCESSING,
                            1, RetryReason.HANDLER_FAILED, oldTimestamp, "payment")
                    .withDead(RetryReason.CAP_EXCEEDED, "Type", "error"));

            schedulerWithRetries(retryStore, Duration.ofMinutes(31)).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isEmpty();
            assertThat(retryStore.find(eventId, RetryKind.PROCESSING)).isEmpty();
        }

        @Test
        @DisplayName("keeps a dead-lettered event inside dead-letter retention")
        void keepsDeadLetterInsideRetention() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            UUID eventId = createEvent(EventStatus.DEAD, oldTimestamp);
            retryStore.schedule(RetryTask.pending(eventId, "test-service", RetryKind.PROCESSING,
                            1, RetryReason.HANDLER_FAILED, oldTimestamp, "payment")
                    .withDead(RetryReason.CAP_EXCEEDED, "Type", "error"));

            schedulerWithRetries(retryStore, Duration.ofHours(2)).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isPresent();
        }

        @Test
        @DisplayName("keeps a dead-lettered event with a non-terminal retry row")
        void keepsDeadLetterWithPendingRetry() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            UUID eventId = createEvent(EventStatus.DEAD, oldTimestamp);
            retryStore.schedule(RetryTask.pending(eventId, "test-service", RetryKind.PROCESSING,
                    2, RetryReason.HANDLER_FAILED, Instant.now(), "payment"));

            schedulerWithRetries(retryStore, Duration.ofMinutes(31)).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isPresent();
            assertThat(retryStore.find(eventId, RetryKind.PROCESSING).orElseThrow().state())
                    .isEqualTo(RetryState.PENDING);
        }

        @Test
        @DisplayName("DEF-31: a fully blocked oldest batch does not starve deletable events behind it")
        void blockedOldestBatchDoesNotStarveLaterTerminalEvents() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            Instant base = Instant.now().minusSeconds(3600);
            UUID blocker1 = createEvent(EventStatus.HANDLED, base);
            UUID blocker2 = createEvent(EventStatus.HANDLED, base.plusSeconds(10));
            retryStore.schedule(RetryTask.pending(blocker1, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            retryStore.schedule(RetryTask.pending(blocker2, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            UUID[] clean = new UUID[3];
            for (int i = 0; i < 3; i++) {
                clean[i] = createEvent(EventStatus.HANDLED, base.plusSeconds(100L + i));
            }

            // batchSize=2: the first batch (the two oldest events) is fully blocked
            schedulerWithRetries(retryStore, Duration.ofDays(30), 2).cleanupCycle();

            for (UUID id : clean) {
                assertThat(eventStore.findById(id)).isEmpty();
            }
            assertThat(eventStore.findById(blocker1)).isPresent();
            assertThat(eventStore.findById(blocker2)).isPresent();
            assertThat(retryStore.find(blocker1, RetryKind.PROCESSING)).isPresent();
            assertThat(retryStore.find(blocker2, RetryKind.PROCESSING)).isPresent();
        }

        @Test
        @DisplayName("DEF-31: blocked dead letters do not starve deletable dead letters behind them")
        void blockedDeadLettersDoNotStarveLaterDeadLetters() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            Instant base = Instant.now().minusSeconds(3600);
            UUID blocker1 = createEvent(EventStatus.DEAD, base);
            UUID blocker2 = createEvent(EventStatus.DEAD, base.plusSeconds(10));
            retryStore.schedule(RetryTask.pending(blocker1, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            retryStore.schedule(RetryTask.pending(blocker2, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            UUID[] deletable = new UUID[3];
            for (int i = 0; i < 3; i++) {
                UUID id = createEvent(EventStatus.DEAD, base.plusSeconds(100L + i));
                retryStore.schedule(RetryTask.pending(id, "test-service", RetryKind.PROCESSING,
                                2, RetryReason.HANDLER_FAILED, base, "payment")
                        .withDead(RetryReason.CAP_EXCEEDED, "Type", "error"));
                deletable[i] = id;
            }

            schedulerWithRetries(retryStore, Duration.ofMinutes(31), 2).cleanupCycle();

            for (UUID id : deletable) {
                assertThat(eventStore.findById(id)).isEmpty();
                assertThat(retryStore.find(id, RetryKind.PROCESSING)).isEmpty();
            }
            assertThat(eventStore.findById(blocker1)).isPresent();
            assertThat(eventStore.findById(blocker2)).isPresent();
        }

        @Test
        @DisplayName("P4: the scan limit bounds a cycle and the next cycle picks up the remainder")
        void scanLimitBoundsCycleAndRemainderIsNotLost() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            Instant base = Instant.now().minusSeconds(3600);
            UUID blocker1 = createEvent(EventStatus.HANDLED, base);
            UUID blocker2 = createEvent(EventStatus.HANDLED, base.plusSeconds(10));
            retryStore.schedule(RetryTask.pending(blocker1, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            retryStore.schedule(RetryTask.pending(blocker2, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            UUID[] clean = new UUID[3];
            for (int i = 0; i < 3; i++) {
                clean[i] = createEvent(EventStatus.HANDLED, base.plusSeconds(100L + i));
            }

            // scan limit 3 with batchSize 2: cycle 1 scans the two blocked events
            // plus one batch of clean events, then stops before the remainder
            EventCleanupScheduler scheduler = new EventCleanupScheduler(
                    eventStore, Duration.ofMinutes(1), Duration.ofMinutes(30), 2, Duration.ZERO,
                    retryStore, Duration.ofDays(30), 3);

            scheduler.cleanupCycle();

            assertThat(eventStore.findById(clean[0])).isEmpty();
            assertThat(eventStore.findById(clean[1])).isEmpty();
            assertThat(eventStore.findById(clean[2])).isPresent();
            assertThat(eventStore.findById(blocker1)).isPresent();
            assertThat(eventStore.findById(blocker2)).isPresent();

            // the next cycle resumes the scan and picks up the remainder
            scheduler.cleanupCycle();

            assertThat(eventStore.findById(clean[2])).isEmpty();
            assertThat(eventStore.findById(blocker1)).isPresent();
            assertThat(eventStore.findById(blocker2)).isPresent();
            assertThat(retryStore.find(blocker1, RetryKind.PROCESSING)).isPresent();
            assertThat(retryStore.find(blocker2, RetryKind.PROCESSING)).isPresent();
        }

        @Test
        @DisplayName("P3: a store repeating the same page stops the cycle via the cursor guard")
        void repeatedPageStopsCycleViaCursorGuard() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            UUID eventId = createEvent(EventStatus.HANDLED, oldTimestamp);
            StoredEvent stuck = eventStore.findById(eventId).orElseThrow();

            EventStore repeatingStore = mock(EventStore.class);
            when(repeatingStore.findByStatusesAfterCursor(anyList(), any(), any(), any(), anyInt()))
                    .thenReturn(List.of(stuck));

            EventCleanupScheduler scheduler = new EventCleanupScheduler(
                    repeatingStore, Duration.ofMinutes(1), Duration.ofMinutes(30), 1, Duration.ZERO,
                    retryStore, Duration.ofDays(30));

            // batchSize 1 == page size: without the cursor guard the cycle would
            // spin on the repeated page until the scan/delete budgets run out
            assertTimeoutPreemptively(Duration.ofSeconds(10), scheduler::cleanupCycle);

            // two status branches (terminal + dead letters), two fetches each:
            // the second fetch of every branch hits the cursor guard and stops
            verify(repeatingStore, times(4))
                    .findByStatusesAfterCursor(anyList(), any(), any(), any(), anyInt());
        }

        @Test
        @DisplayName("SPI: a store without cursor pagination falls back to the legacy scan")
        void customStoreWithoutCursorPaginationFallsBackToLegacyScan() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            InMemoryEventStore legacyOnlyStore = spy(new InMemoryEventStore());
            doThrow(new UnsupportedOperationException("cursor pagination not supported"))
                    .when(legacyOnlyStore).findByStatusesAfterCursor(anyList(), any(), any(), any(), anyInt());

            UUID deletable = saveEvent(legacyOnlyStore, EventStatus.HANDLED, oldTimestamp);
            UUID blocked = saveEvent(legacyOnlyStore, EventStatus.HANDLED, oldTimestamp.plusSeconds(10));
            retryStore.schedule(RetryTask.pending(blocked, "test-service", RetryKind.PROCESSING,
                    1, RetryReason.HANDLER_FAILED, Instant.now(), null));
            UUID deadLetter = saveEvent(legacyOnlyStore, EventStatus.DEAD, oldTimestamp);
            retryStore.schedule(RetryTask.pending(deadLetter, "test-service", RetryKind.PROCESSING,
                            2, RetryReason.HANDLER_FAILED, oldTimestamp, "payment")
                    .withDead(RetryReason.CAP_EXCEEDED, "Type", "error"));

            EventCleanupScheduler scheduler = new EventCleanupScheduler(
                    legacyOnlyStore, Duration.ofMinutes(1), Duration.ofMinutes(30), 2, Duration.ZERO,
                    retryStore, Duration.ofMinutes(31));

            scheduler.cleanupCycle();

            // the legacy scan deletes eligible events and keeps the blocked one
            assertThat(legacyOnlyStore.findById(deletable)).isEmpty();
            assertThat(legacyOnlyStore.findById(deadLetter)).isEmpty();
            assertThat(retryStore.find(deadLetter, RetryKind.PROCESSING)).isEmpty();
            assertThat(legacyOnlyStore.findById(blocked)).isPresent();
            verify(legacyOnlyStore, atLeastOnce()).findByStatuses(anyList(), any(), anyInt());
        }
    }

    @Nested
    @DisplayName("cleanupCycle")
    class CleanupCycle {

        @Test
        @DisplayName("deletes HANDLED events older than maxAge")
        void deletesOldHandledEvents() {
            UUID eventId = createEvent(EventStatus.HANDLED, oldTimestamp);

            // maxAge = 30 minutes → event (1 hour old) is eligible
            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isEmpty();
        }

        @Test
        @DisplayName("deletes UNDEFINED events older than maxAge")
        void deletesOldUndefinedEvents() {
            UUID eventId = createEvent(EventStatus.UNDEFINED, oldTimestamp);

            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isEmpty();
        }

        @Test
        @DisplayName("does not delete FAILED events")
        void doesNotDeleteFailedEvents() {
            UUID eventId = createEvent(EventStatus.FAILED, oldTimestamp, "test error");

            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isPresent();
            assertThat(eventStore.findById(eventId).orElseThrow().status())
                    .isEqualTo(EventStatus.FAILED);
        }

        @Test
        @DisplayName("does not delete events newer than maxAge")
        void doesNotDeleteRecentEvents() {
            UUID eventId = createEvent(EventStatus.HANDLED, recentTimestamp);

            // maxAge = 1 hour → event (just created) is NOT eligible
            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();

            assertThat(eventStore.findById(eventId)).isPresent();
        }

        @Test
        @DisplayName("deletes both HANDLED and UNDEFINED events")
        void deletesBothHandledAndUndefined() {
            UUID id1 = createEvent(EventStatus.HANDLED, oldTimestamp);
            UUID id2 = createEvent(EventStatus.UNDEFINED, oldTimestamp);

            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();

            assertThat(eventStore.findById(id1)).isEmpty();
            assertThat(eventStore.findById(id2)).isEmpty();
        }

        @Test
        @DisplayName("does nothing when there are no terminal events")
        void noEventsToClean() {
            UUID id1 = createEvent(EventStatus.PUBLISHED, oldTimestamp);
            UUID id2 = createEvent(EventStatus.FAILED, oldTimestamp, "err");
            UUID id3 = createEvent(EventStatus.NEW, oldTimestamp);

            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();

            assertThat(eventStore.findById(id1)).isPresent();
            assertThat(eventStore.findById(id2)).isPresent();
            assertThat(eventStore.findById(id3)).isPresent();
        }

        @Test
        @DisplayName("handles empty store without errors")
        void emptyStore() {
            // Should not throw
            scheduler(Duration.ofMinutes(30), 100).cleanupCycle();
        }

        @Test
        @DisplayName("deletes in batches when batch size is exceeded")
        void deletesInBatches() {
            UUID[] ids = new UUID[5];
            for (int i = 0; i < 5; i++) {
                ids[i] = createEvent(EventStatus.HANDLED, oldTimestamp);
            }

            // batchSize = 2, should delete all 5 in 3 rounds
            scheduler(Duration.ofMinutes(30), 2).cleanupCycle();

            for (UUID id : ids) {
                assertThat(eventStore.findById(id)).isEmpty();
            }
        }

        @Test
        @DisplayName("handles pause between batches without errors")
        void handlesPauseBetweenBatches() {
            // Create enough events to trigger batching
            UUID[] ids = new UUID[3];
            for (int i = 0; i < 3; i++) {
                ids[i] = createEvent(EventStatus.HANDLED, oldTimestamp);
            }

            // Use a scheduler with a real pause
            EventCleanupScheduler cleanupScheduler = new EventCleanupScheduler(
                    eventStore,
                    Duration.ofMinutes(1),
                    Duration.ofMinutes(30),
                    2,
                    Duration.ofMillis(10)
            );

            // Should not throw despite the pause
            cleanupScheduler.cleanupCycle();

            for (UUID id : ids) {
                assertThat(eventStore.findById(id)).isEmpty();
            }
        }
    }

    @Nested
    @DisplayName("validation")
    class Validation {

        @Test
        @DisplayName("rejects a zero maxAge")
        void rejectsZeroMaxAge() {
            assertThatThrownBy(() -> new EventCleanupScheduler(
                    eventStore, Duration.ofMinutes(1), Duration.ZERO, 100, Duration.ZERO))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("maxAge");
        }

        @Test
        @DisplayName("rejects deadLetterMaxAge not greater than maxAge")
        void rejectsDeadLetterRetentionNotGreaterThanMaxAge() {
            InMemoryEventRetryStore retryStore = new InMemoryEventRetryStore();
            assertThatThrownBy(() -> new EventCleanupScheduler(
                    eventStore, Duration.ofMinutes(1), Duration.ofMinutes(30), 100,
                    Duration.ZERO, retryStore, Duration.ofMinutes(30)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("deadLetterMaxAge");
        }
    }

    @Nested
    @DisplayName("lifecycle")
    class Lifecycle {

        @Test
        @DisplayName("start and stop without errors")
        void startAndStop() {
            try (var cleanupScheduler = new EventCleanupScheduler(
                    eventStore,
                    Duration.ofMinutes(1),
                    Duration.ofMinutes(30),
                    100,
                    Duration.ZERO
            )) {
                cleanupScheduler.start();
                cleanupScheduler.stop();
            }
        }

        @Test
        @DisplayName("close calls stop without errors")
        void close() {
            EventCleanupScheduler cleanupScheduler = new EventCleanupScheduler(
                    eventStore,
                    Duration.ofMinutes(1),
                    Duration.ofMinutes(30),
                    100,
                    Duration.ZERO
            );
            cleanupScheduler.start();
            cleanupScheduler.close();
        }
    }
}
