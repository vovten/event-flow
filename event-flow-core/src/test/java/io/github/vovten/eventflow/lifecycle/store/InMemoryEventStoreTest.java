package io.github.vovten.eventflow.lifecycle.store;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("InMemoryEventStore Tests")
class InMemoryEventStoreTest {

    private static final String SERVICE = "test-service";

    private InMemoryEventStore store;
    private StoredEvent event;
    private UUID eventId;

    @BeforeEach
    void setUp() {
        store = new InMemoryEventStore();
        eventId = UUID.randomUUID();
        event = StoredEvent.newEvent(eventId, "test.TestEvent", SERVICE, "{\"data\":\"test\"}", null);
    }

    @Test
    @DisplayName("Should save and find event by ID")
    void shouldSaveAndFindById() {
        store.save(event);
        Optional<StoredEvent> found = store.findById(eventId);
        assertThat(found).isPresent();
        assertThat(found.get().eventId()).isEqualTo(eventId);
        assertThat(found.get().status()).isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("Should return empty when event not found")
    void shouldReturnEmptyWhenNotFound() {
        Optional<StoredEvent> found = store.findById(UUID.randomUUID());
        assertThat(found).isEmpty();
    }

    @Test
    @DisplayName("Should throw when saving duplicate event ID")
    void shouldThrowOnDuplicateSave() {
        store.save(event);
        assertThatThrownBy(() -> store.save(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(eventId.toString());
    }

    @Test
    @DisplayName("Should update status to PUBLISHED")
    void shouldUpdateStatusToPublished() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.PUBLISHED, null);
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.PUBLISHED);
        assertThat(updated.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should update status to FAILED with error details")
    void shouldUpdateStatusToFailedWithError() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "connection timeout");
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.FAILED);
        assertThat(updated.errorDetails()).isEqualTo("connection timeout");
        assertThat(updated.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should increment retry count on NEW status update")
    void shouldIncrementRetryOnNewStatus() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "error");
        store.updateStatus(eventId, EventStatus.NEW, null);
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retryCount()).isEqualTo(1);
        assertThat(updated.errorDetails()).isNull();
    }

    @Test
    @DisplayName("Should not increment retry count on NEW status update for manual retry")
    void shouldNotIncrementRetryOnManualRetry() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "error");
        store.markForRetry(eventId);
        store.updateStatus(eventId, EventStatus.NEW, null);

        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retry()).isTrue();
        assertThat(updated.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should throw when updating non-existent event")
    void shouldThrowWhenUpdatingNonExistent() {
        assertThatThrownBy(() ->
                store.updateStatus(UUID.randomUUID(), EventStatus.PUBLISHED, null)
        ).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    @DisplayName("Should mark event for retry: set retry flag, clear error, preserve status and retryCount")
    void shouldMarkForRetry() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "original error");
        store.markForRetry(eventId);

        StoredEvent marked = store.findById(eventId).orElseThrow();
        assertThat(marked.status()).isEqualTo(EventStatus.FAILED);
        assertThat(marked.retry()).isTrue();
        assertThat(marked.retryCount()).isZero();
        assertThat(marked.errorDetails()).isNull();
    }

    @Test
    @DisplayName("Should throw when marking non-existent event for retry")
    void shouldThrowWhenMarkingNonExistentForRetry() {
        assertThatThrownBy(() ->
                store.markForRetry(UUID.randomUUID())
        ).isInstanceOf(NoSuchElementException.class);
    }

    @Test
    @DisplayName("Should find events eligible for retry by retry flag")
    void shouldFindEligibleForRetryByFlag() {
        store.save(event);
        store.markForRetry(eventId);

        Instant deadline = Instant.now().plusSeconds(10);
        List<StoredEvent> results = store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, SERVICE);
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().eventId()).isEqualTo(eventId);
        assertThat(results.getFirst().retry()).isTrue();
    }

    @Test
    @DisplayName("Should find events eligible for retry by status")
    void shouldFindEligibleForRetryByStatus() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plusSeconds(10);
        List<StoredEvent> results = store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, SERVICE);
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().status()).isEqualTo(EventStatus.FAILED);
    }

    @Test
    @DisplayName("Should return retry-flagged event even when its updatedAt is after the deadline")
    void shouldFindRetryFlaggedEventAfterDeadline() {
        Instant future = Instant.now().plusSeconds(60);
        StoredEvent retryEvent = new StoredEvent(
                UUID.randomUUID(), "test.A", SERVICE, "{}", null, null,
                EventStatus.FAILED, 3, true, Instant.now(), future, null);
        store.save(retryEvent);

        // An ordinary FAILED event with the same fresh updatedAt is not eligible yet
        StoredEvent plainEvent = new StoredEvent(
                UUID.randomUUID(), "test.B", SERVICE, "{}", null, null,
                EventStatus.FAILED, 0, false, Instant.now(), future, null);
        store.save(plainEvent);

        Instant deadline = Instant.now();
        List<StoredEvent> results = store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, SERVICE);

        // Manual retry bypasses the backoff cutoff, the ordinary event does not
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().retry()).isTrue();
    }

    @Test
    @DisplayName("Should limit results in findRetryableEvents")
    void shouldLimitFindEligibleForRetry() {
        for (int i = 0; i < 3; i++) {
            UUID id = UUID.randomUUID();
            store.save(StoredEvent.newEvent(id, "test.A", SERVICE, "{}", null));
            store.markForRetry(id);
        }
        Instant deadline = Instant.now().plusSeconds(10);
        assertThat(store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 2, SERVICE)).hasSize(2);
    }

    @Test
    @DisplayName("Should filter retryable events by service when service is provided")
    void shouldFilterRetryableEventsByService() {
        UUID ownId = UUID.randomUUID();
        UUID foreignId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(ownId, "test.A", "svc-a", "{}", null));
        store.save(StoredEvent.newEvent(foreignId, "test.B", "svc-b", "{}", null));
        store.updateStatus(ownId, EventStatus.FAILED, "err");
        store.updateStatus(foreignId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plusSeconds(10);
        List<StoredEvent> results = store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, "svc-a");

        assertThat(results).hasSize(1);
        assertThat(results.getFirst().eventId()).isEqualTo(ownId);
    }

    @Test
    @DisplayName("Should throw NullPointerException when service is null")
    void shouldRejectNullService() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plusSeconds(10);
        assertThatThrownBy(() -> store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service must not be null");
    }

    @Test
    @DisplayName("Should return no events when service does not match")
    void shouldReturnEmptyWhenServiceDoesNotMatch() {
        UUID ownId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(ownId, "test.A", "svc-a", "{}", null));
        store.updateStatus(ownId, EventStatus.FAILED, "err");

        Instant deadline = Instant.now().plusSeconds(10);
        assertThat(store.findRetryableEvents(
                List.of(EventStatus.FAILED), deadline, 10, "  ")).isEmpty();
    }

    @Test
    @DisplayName("Should limit results in findByStatuses with limit parameter")
    void shouldLimitFindByStatuses() {
        Instant now = Instant.now();
        UUID[] ids = new UUID[5];
        for (int i = 0; i < 5; i++) {
            ids[i] = UUID.randomUUID();
            store.save(StoredEvent.newEvent(ids[i], "test.T", null, "{}", null));
            store.updateStatus(ids[i], EventStatus.FAILED, "err");
        }

        Instant deadline = now.plusSeconds(1);
        List<StoredEvent> limited = store.findByStatuses(
                List.of(EventStatus.FAILED), deadline, 2);

        assertThat(limited).hasSize(2);
    }

    @Test
    @DisplayName("Should paginate findByStatusesAfterCursor strictly past the keyset cursor")
    void shouldPaginateFindByStatusesAfterCursor() {
        Instant base = Instant.now().minusSeconds(600);
        UUID[] ids = new UUID[5];
        for (int i = 0; i < 5; i++) {
            ids[i] = UUID.randomUUID();
            store.save(new StoredEvent(ids[i], "test.T", null, "{}", null, null,
                    EventStatus.HANDLED, 0, false, base.plusSeconds(i), base.plusSeconds(i), null));
        }
        Instant deadline = Instant.now();

        List<StoredEvent> firstPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, null, null, 2);
        assertThat(firstPage).hasSize(2);
        assertThat(firstPage.get(0).eventId()).isEqualTo(ids[0]);
        assertThat(firstPage.get(1).eventId()).isEqualTo(ids[1]);

        StoredEvent last = firstPage.get(1);
        List<StoredEvent> secondPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, last.updatedAt(), last.eventId(), 2);
        assertThat(secondPage).hasSize(2);
        assertThat(secondPage.get(0).eventId()).isEqualTo(ids[2]);

        StoredEvent last2 = secondPage.get(1);
        List<StoredEvent> thirdPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, last2.updatedAt(), last2.eventId(), 2);
        assertThat(thirdPage).hasSize(1);
        assertThat(thirdPage.get(0).eventId()).isEqualTo(ids[4]);

        StoredEvent last3 = thirdPage.get(0);
        List<StoredEvent> emptyPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), deadline, last3.updatedAt(), last3.eventId(), 2);
        assertThat(emptyPage).isEmpty();
    }

    @Test
    @DisplayName("Should order events with equal updatedAt by eventId in findByStatusesAfterCursor")
    void shouldOrderTiedTimestampsByEventId() {
        Instant ts = Instant.now().minusSeconds(60);
        UUID smaller = new UUID(1L, 1L);
        UUID larger = new UUID(1L, 2L);
        store.save(new StoredEvent(smaller, "test.T", null, "{}", null, null,
                EventStatus.HANDLED, 0, false, ts, ts, null));
        store.save(new StoredEvent(larger, "test.T", null, "{}", null, null,
                EventStatus.HANDLED, 0, false, ts, ts, null));

        List<StoredEvent> page = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), Instant.now(), null, null, 1);
        assertThat(page).hasSize(1);
        assertThat(page.get(0).eventId()).isEqualTo(smaller);

        List<StoredEvent> nextPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), Instant.now(), ts, smaller, 1);
        assertThat(nextPage).hasSize(1);
        assertThat(nextPage.get(0).eventId()).isEqualTo(larger);
    }

    @Test
    @DisplayName("Should order tied timestamps by unsigned eventId order matching database byte order")
    void shouldOrderTiedTimestampsByUnsignedEventId() {
        Instant ts = Instant.now().minusSeconds(60);
        UUID positiveMostSigBits = new UUID(1L, 2L);
        UUID highBitSet = new UUID(-1L, -1L);
        store.save(new StoredEvent(positiveMostSigBits, "test.T", null, "{}", null, null,
                EventStatus.HANDLED, 0, false, ts, ts, null));
        store.save(new StoredEvent(highBitSet, "test.T", null, "{}", null, null,
                EventStatus.HANDLED, 0, false, ts, ts, null));

        // unsigned byte order: mostSigBits 1 sorts before 0xFFFF_FFFF_FFFF_FFFF,
        // while the signed UUID.compareTo would put the high-bit UUID first
        List<StoredEvent> firstPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), Instant.now(), null, null, 1);
        assertThat(firstPage).hasSize(1);
        assertThat(firstPage.get(0).eventId()).isEqualTo(positiveMostSigBits);

        List<StoredEvent> secondPage = store.findByStatusesAfterCursor(
                List.of(EventStatus.HANDLED), Instant.now(), ts, positiveMostSigBits, 1);
        assertThat(secondPage).hasSize(1);
        assertThat(secondPage.get(0).eventId()).isEqualTo(highBitSet);
    }

    @Test
    @DisplayName("Should filter findByStatusesAndService by service and apply the limit")
    void shouldFilterFindByStatusesAndService() {
        Instant now = Instant.now();
        UUID ownId = UUID.randomUUID();
        UUID foreignId = UUID.randomUUID();
        store.save(StoredEvent.newEvent(ownId, "test.T", "own-service", "{}", null));
        store.save(StoredEvent.newEvent(foreignId, "test.T", "other-service", "{}", null));
        store.updateStatus(ownId, EventStatus.FAILED, "err");
        store.updateStatus(foreignId, EventStatus.FAILED, "err");

        List<StoredEvent> results = store.findByStatusesAndService(
                List.of(EventStatus.FAILED), now.plusSeconds(1), 1, "own-service");

        assertThat(results).hasSize(1);
        assertThat(results.get(0).eventId()).isEqualTo(ownId);
        assertThat(results.get(0).service()).isEqualTo("own-service");
    }

    @Test
    @DisplayName("Should require a service in findByStatusesAndService")
    void shouldRejectNullServiceInFindByStatusesAndService() {
        assertThatThrownBy(() -> store.findByStatusesAndService(
                List.of(EventStatus.FAILED), Instant.now(), 10, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service must not be null");
    }

    @Test
    @DisplayName("Should find events by status and age")
    void shouldFindByStatusAndAge() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "error");

        // Should not find events updated after the deadline
        Instant recentPast = Instant.now().minus(1, ChronoUnit.MILLIS);
        List<StoredEvent> results = store.findByStatus(EventStatus.FAILED, recentPast);
        assertThat(results).isEmpty();

        // Should find events updated before the deadline
        Instant farFuture = Instant.now().plus(1, ChronoUnit.DAYS);
        results = store.findByStatus(EventStatus.FAILED, farFuture);
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().eventId()).isEqualTo(eventId);
    }

    @Test
    @DisplayName("Should handle full lifecycle: NEW → FAILED → NEW → PUBLISHED → HANDLED")
    void shouldHandleFullLifecycle() {
        store.save(event);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);

        store.updateStatus(eventId, EventStatus.FAILED, "error");
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.FAILED);

        store.updateStatus(eventId, EventStatus.NEW, null);
        StoredEvent afterRetry = store.findById(eventId).orElseThrow();
        assertThat(afterRetry.status()).isEqualTo(EventStatus.NEW);
        assertThat(afterRetry.retryCount()).isEqualTo(1);

        store.updateStatus(eventId, EventStatus.PUBLISHED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.PUBLISHED);

        store.updateStatus(eventId, EventStatus.HANDLED, null);
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should track size correctly")
    void shouldTrackSize() {
        assertThat(store.size()).isZero();
        store.save(event);
        assertThat(store.size()).isEqualTo(1);
        store.save(StoredEvent.newEvent(UUID.randomUUID(), "test.Other", null, "{\"data\":\"other\"}", null));
        assertThat(store.size()).isEqualTo(2);
    }

    @Test
    @DisplayName("Should clear all events")
    void shouldClear() {
        store.save(event);
        assertThat(store.size()).isEqualTo(1);
        store.clear();
        assertThat(store.size()).isZero();
        assertThat(store.findById(eventId)).isEmpty();
    }

    @Test
    @DisplayName("Should delete events by statuses before deadline")
    void shouldDeleteByStatuses() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        UUID eventId2 = UUID.randomUUID();
        StoredEvent event2 = StoredEvent.newEvent(eventId2, "test.TestEvent", null, "{}", null);
        store.save(event2);
        store.updateStatus(eventId2, EventStatus.UNDEFINED, null);

        UUID eventId3 = UUID.randomUUID();
        StoredEvent event3 = StoredEvent.newEvent(eventId3, "test.TestEvent", null, "{}", null);
        store.save(event3);
        store.updateStatus(eventId3, EventStatus.FAILED, "error");

        Instant deadline = Instant.now().plusSeconds(1);
        int deleted = store.deleteByStatuses(
                List.of(EventStatus.HANDLED, EventStatus.UNDEFINED), deadline, 100);

        assertThat(deleted).isEqualTo(2);
        assertThat(store.findById(eventId)).isEmpty();
        assertThat(store.findById(eventId2)).isEmpty();
        assertThat(store.findById(eventId3)).isPresent();
        assertThat(store.findById(eventId3).orElseThrow().status()).isEqualTo(EventStatus.FAILED);
    }

    @Test
    @DisplayName("Should delete nothing when no events match statuses")
    void shouldDeleteNothingWhenNoMatch() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.PUBLISHED, null);

        Instant deadline = Instant.now().plusSeconds(1);
        int deleted = store.deleteByStatuses(
                List.of(EventStatus.HANDLED, EventStatus.UNDEFINED), deadline, 100);

        assertThat(deleted).isZero();
        assertThat(store.findById(eventId)).isPresent();
    }

    @Test
    @DisplayName("Should delete nothing when deadline is in the past")
    void shouldDeleteNothingWhenDeadlineInPast() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        Instant deadline = Instant.now().minusSeconds(1);
        // Event was just updated, not before the deadline
        int deleted = store.deleteByStatuses(
                List.of(EventStatus.HANDLED), deadline, 100);

        assertThat(deleted).isZero();
        assertThat(store.findById(eventId)).isPresent();
    }

    @Test
    @DisplayName("Should apply a transition from an allowed source status")
    void shouldApplyAllowedTransition() {
        store.save(event);

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);

        assertThat(applied).isTrue();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.PUBLISHED);
    }

    @Test
    @DisplayName("Should reject a transition from a non-allowed source status")
    void shouldRejectTransitionFromNonAllowedStatus() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);

        assertThat(applied).isFalse();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
    }

    @Test
    @DisplayName("Should reject a transition when the event is missing")
    void shouldRejectTransitionWhenEventMissing() {
        boolean applied = store.transitionStatus(
                UUID.randomUUID(), Set.of(EventStatus.NEW), EventStatus.PUBLISHED, null);

        assertThat(applied).isFalse();
    }

    @Test
    @DisplayName("Should reject a transition when allowed sources are empty")
    void shouldRejectTransitionWithEmptyAllowedSources() {
        store.save(event);

        boolean applied = store.transitionStatus(
                eventId, Set.of(), EventStatus.PUBLISHED, null);

        assertThat(applied).isFalse();
        assertThat(store.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);
    }

    @Test
    @DisplayName("Should increment retry count when transitioning to NEW")
    void shouldIncrementRetryCountWhenTransitioningToNew() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "error");

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.FAILED), EventStatus.NEW, null);

        assertThat(applied).isTrue();
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retryCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should not increment retry count for a manual retry transition to NEW")
    void shouldNotIncrementRetryCountForManualRetry() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.FAILED, "error");
        store.markForRetry(eventId);

        boolean applied = store.transitionStatus(
                eventId, Set.of(EventStatus.FAILED), EventStatus.NEW, null);

        assertThat(applied).isTrue();
        StoredEvent updated = store.findById(eventId).orElseThrow();
        assertThat(updated.status()).isEqualTo(EventStatus.NEW);
        assertThat(updated.retryCount()).isZero();
    }

    @Test
    @DisplayName("Should delete only events matching given statuses")
    void shouldDeleteOnlyMatchingStatuses() {
        store.save(event);
        store.updateStatus(eventId, EventStatus.HANDLED, null);

        UUID eventId2 = UUID.randomUUID();
        StoredEvent event2 = StoredEvent.newEvent(eventId2, "test.TestEvent", null, "{}", null);
        store.save(event2);
        store.updateStatus(eventId2, EventStatus.UNDEFINED, null);

        // Only delete HANDLED, not UNDEFINED
        Instant deadline = Instant.now().plusSeconds(1);
        int deleted = store.deleteByStatuses(List.of(EventStatus.HANDLED), deadline, 100);

        assertThat(deleted).isEqualTo(1);
        assertThat(store.findById(eventId)).isEmpty();
        assertThat(store.findById(eventId2)).isPresent();
    }

    @Test
    @DisplayName("Should find only flagged events of the given service")
    void shouldFindManualRetryFlaggedByService() {
        UUID ownFlagged = UUID.randomUUID();
        UUID ownNotFlagged = UUID.randomUUID();
        UUID foreignFlagged = UUID.randomUUID();
        store.save(StoredEvent.newEvent(ownFlagged, "test.T", SERVICE, "{}", null));
        store.save(StoredEvent.newEvent(ownNotFlagged, "test.T", SERVICE, "{}", null));
        store.save(StoredEvent.newEvent(foreignFlagged, "test.T", "other-service", "{}", null));
        store.markForRetry(ownFlagged);
        store.markForRetry(foreignFlagged);

        List<StoredEvent> results = store.findManualRetryFlagged(SERVICE, 10);

        assertThat(results).extracting(StoredEvent::eventId).containsExactly(ownFlagged);
    }

    @Test
    @DisplayName("Should limit manually flagged events")
    void shouldLimitManualRetryFlagged() {
        for (int i = 0; i < 3; i++) {
            UUID id = UUID.randomUUID();
            store.save(StoredEvent.newEvent(id, "test.T", SERVICE, "{}", null));
            store.markForRetry(id);
        }

        assertThat(store.findManualRetryFlagged(SERVICE, 2)).hasSize(2);
        assertThat(store.findManualRetryFlagged(SERVICE, 0)).isEmpty();
    }

    @Test
    @DisplayName("Should require a service when finding manually flagged events")
    void shouldRequireServiceWhenFindingManualRetryFlagged() {
        assertThatThrownBy(() -> store.findManualRetryFlagged(null, 10))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("service must not be null");
    }
}
