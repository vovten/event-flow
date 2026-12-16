package io.github.vovten.eventflow.store;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Persistence layer for events.
 * <p>
 * An implementation stores the serialized event together with the bookkeeping the
 * library needs to keep it: its current status, retry counters and timestamps.
 * <p>
 * This is the bottom of the stack. The package depends on no other library package:
 * callers reach down into the store, never the other way around. The {@code lifecycle}
 * layer happens to be the main caller today, which is why the stored data includes a
 * status field — but tracking a state machine is not what the store is for, and a
 * different caller could store events without ever using statuses.
 * <p>
 * The store is used on the <b>publisher side</b>:
 * <ul>
 *   <li>{@link #save(StoredEvent)} — when an event is first published</li>
 *   <li>{@link #updateStatus(UUID, EventStatus, String)} — when status changes</li>
 *   <li>{@link #findByStatus(EventStatus, Instant)} — for retry scheduling</li>
 * </ul>
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public interface EventStore {

    /**
     * Returns the type identifier for this store implementation.
     * <p>
     * Used to select the active store via the {@code store.type} configuration property.
     * Built-in types: {@code "db"} for {@link io.github.vovten.eventflow.store.db.JdbcEventStore}, {@code "in-memory"}
     * for {@link InMemoryEventStore}.
     *
     * @return the store type identifier (e.g., "db", "in-memory", or custom)
     */
    String getType();

    /**
     * Persists a new event in the store.
     *
     * @param event the event to save (must not be null)
     * @throws IllegalArgumentException if an event with the same ID already exists
     */
    void save(StoredEvent event);

    /**
     * Whether this store can insert an event only when its ID is not present yet,
     * in a single atomic statement (insert-or-ignore).
     * <p>
     * When supported, the lifecycle publisher can skip the preliminary
     * {@link #findById(UUID)} lookup on the fresh-insert path and instead detect a
     * duplicate from the affected-row count of {@link #saveOrIgnore(StoredEvent)}.
     * The default is {@code false} so custom stores keep the existing
     * find-first behavior without any changes.
     *
     * @return {@code true} when {@link #saveOrIgnore(StoredEvent)} is atomic
     * @since 2.0.0
     */
    default boolean supportsInsertOrIgnore() {
        return false;
    }

    /**
     * Persists the event only when no event with the same ID exists.
     * <p>
     * The default implementation delegates to {@link #save(StoredEvent)} and
     * reports a successful insert, preserving backward compatibility with custom
     * stores. Stores that report {@link #supportsInsertOrIgnore()} must override
     * this method with an atomic insert-or-ignore statement that does not abort
     * the surrounding transaction on a duplicate key.
     *
     * @param event the event to save (must not be null)
     * @return {@code true} if the event was inserted, {@code false} if a row with
     *         the same ID already exists
     * @since 2.0.0
     */
    default boolean saveOrIgnore(StoredEvent event) {
        save(event);
        return true;
    }

    /**
     * Updates the status of an existing event.
     * <p>
     * If the new status is {@link EventStatus#NEW}, the event is reset for retry
     * and the retry count is incremented — unless the event is flagged for a
     * manual retry ({@code retry = TRUE}), in which case the count is left
     * untouched so manual retries do not consume the automatic retry budget.
     *
     * @param eventId      the event to update
     * @param status       the new status
     * @param errorDetails optional error details (null if none)
     * @throws java.util.NoSuchElementException if the event is not found
     */
    void updateStatus(UUID eventId, EventStatus status, String errorDetails);

    /**
     * Conditionally updates the status of an existing event.
     * <p>
     * The update is applied only when the event's current status is one of
     * {@code allowedSources}. A rejected transition (current status not allowed,
     * or event not found) is logged and returned as {@code false}; it is not
     * thrown, so late or out-of-order acknowledgments cannot break the
     * dispatcher.
     * <p>
     * Built-in stores override this method with an atomic conditional update.
     * The default implementation delegates to {@link #updateStatus(UUID, EventStatus, String)}
     * and ignores {@code allowedSources}; it exists only for backward
     * compatibility with custom stores.
     *
     * @param eventId        the event to update
     * @param allowedSources current statuses from which the transition is allowed
     * @param target         the new status
     * @param errorDetails   optional error details (null if none)
     * @return {@code true} if the transition was applied, {@code false} if it was rejected
     * @since 1.4.0
     */
    default boolean transitionStatus(UUID eventId, Set<EventStatus> allowedSources,
                                     EventStatus target, String errorDetails) {
        updateStatus(eventId, target, errorDetails);
        return true;
    }

    /**
     * Finds all events with the given status that were last updated before
     * the given timestamp.
     * <p>
     * Used by the retry scheduler to find events eligible for retry.
     *
     * @param status the status to search for
     * @param before only return events updated before this time
     * @return list of matching events (never null)
     */
    List<StoredEvent> findByStatus(EventStatus status, Instant before);

    /**
     * Finds events with given statuses updated before {@code before},
     * limited to {@code batchSize} results.
     * <p>
     * Implementations should push the limit down to the underlying store
     * — loading all matching events and trimming in memory defeats the purpose.
     *
     * @param statuses  statuses to search for (must not be null or empty)
     * @param before    return events updated before this time
     * @param batchSize maximum number of events to return
     * @return matching events, at most {@code batchSize}
     * @since 1.2.0
     */
    List<StoredEvent> findByStatuses(List<EventStatus> statuses, Instant before, int batchSize);

    /**
     * Finds the next page of events with the given statuses updated before
     * {@code before}, ordered by {@code (updated_at, event_id)} ascending and
     * strictly after the cursor {@code (afterUpdated, afterEventId)}.
     * <p>
     * Paginated scans such as {@code EventCleanupScheduler} must be able to
     * continue past a page whose events are all skipped: without a cursor, a
     * fully-skipped oldest page repeats on every query and starves the
     * deletable events behind it (head-of-line blocking).
     * <p>
     * Pass {@code null} for both cursor components to fetch the first page.
     * Every page — the first one included — is ordered by
     * {@code (updated_at, event_id)} ascending, so events sharing the same
     * {@code updated_at} are never deferred across a page boundary. The
     * {@code event_id} tie-break must follow the database-native unsigned
     * byte order of UUID columns; in-memory stores must match it.
     * <p>
     * The default implementation throws {@link UnsupportedOperationException};
     * stores backing paginated scans must override it. {@code EventCleanupScheduler}
     * detects that case and falls back to the non-paginated scan, so custom
     * stores keep working with the pre-2.0.0 behavior (including head-of-line
     * blocking on fully blocked batches).
     *
     * @param statuses     statuses to search for (must not be null or empty)
     * @param before       return events updated before this time
     * @param afterUpdated cursor: {@code updated_at} of the last event of the
     *                     previous page, or {@code null} for the first page
     * @param afterEventId cursor: {@code event_id} of the last event of the
     *                     previous page, or {@code null} for the first page
     * @param batchSize    maximum number of events to return
     * @return matching events strictly after the cursor, at most
     *         {@code batchSize} (never null)
     * @throws UnsupportedOperationException if the store does not support
     *         cursor pagination
     * @since 2.0.0
     */
    default List<StoredEvent> findByStatusesAfterCursor(List<EventStatus> statuses, Instant before,
                                                        Instant afterUpdated, UUID afterEventId,
                                                        int batchSize) {
        throw new UnsupportedOperationException(
                "findByStatusesAfterCursor is not supported by " + getClass().getName());
    }

    /**
     * Finds events with given statuses, updated before {@code before}, that
     * belong to {@code service}, limited to {@code batchSize} results.
     * <p>
     * The service filter is applied <b>before</b> the limit. Implementations
     * that can express the filter in the underlying store should do so;
     * filtering a full batch in memory lets events from other services consume
     * the batch and starve the caller's own events.
     * <p>
     * The default implementation filters the result of
     * {@link #findByStatuses(List, Instant, int)} in memory. It is correct for
     * an exclusive store, but cannot guarantee that {@code batchSize} matching
     * events are returned when the store is shared: override it to push the
     * filter down.
     *
     * @param statuses  statuses to search for (must not be null or empty)
     * @param before    return events updated before this time
     * @param batchSize maximum number of events to return
     * @param service   the originating service to filter by (must not be null)
     * @return matching events, at most {@code batchSize} (never null)
     * @throws NullPointerException if service is null
     * @since 1.4.0
     */
    default List<StoredEvent> findByStatusesAndService(List<EventStatus> statuses, Instant before,
                                                       int batchSize, String service) {
        Objects.requireNonNull(service, "service must not be null");
        return findByStatuses(statuses, before, batchSize).stream()
                .filter(event -> service.equals(event.service()))
                .toList();
    }

    /**
     * Marks an event for manual retry.
     * <p>
     * Sets the {@code retry} flag to {@code true} and clears error details.
     * Does NOT change the event status or retry count — the existing
     * lifecycle status is preserved. The flag is a durable trigger:
     * {@code ManualRetryFlagBridge} transfers it into an {@code event_retry}
     * row, which the active durable schedulers then process.
     * <p>
     * Manual retries do not increment the retry count: the counter reflects
     * only automatic retry attempts and is left untouched when the event is
     * re-published via the manual flag.
     *
     * @param eventId the event to mark for retry
     * @throws java.util.NoSuchElementException if the event is not found
     */
    void markForRetry(UUID eventId);

    /**
     * Finds events eligible for retry that belong to the given service:
     * those matching any of the given statuses <b>or</b> having the manual
     * retry flag set ({@code retry = TRUE}), limited by updated-at cutoff
     * and batch size.
     * <p>
     * When the store is shared between multiple services, retry schedulers
     * must only re-publish events they originally published themselves.
     * The {@code service} filter is therefore mandatory and is pushed down
     * to the underlying store — implementations must not fetch all matching
     * events and filter in memory.
     * <p>
     * The caller can distinguish retry-flagged events by checking
     * {@link StoredEvent#retry()} — those bypass maxRetries/backoff checks.
     *
     * @param statuses  statuses to include in the query
     * @param before    only return events updated before this time
     * @param batchSize maximum number of events to return
     * @param service   the originating service to filter by (must not be null)
     * @return matching events, at most {@code batchSize} (never null)
     * @throws NullPointerException if service is null
     * @since 1.2.0
     */
    List<StoredEvent> findRetryableEvents(List<EventStatus> statuses, Instant before, int batchSize, String service);

    /**
     * Moves a manually flagged event to {@code NEW} without incrementing its
     * retry counter.
     * <p>
     * The transition is applied only when the event still has
     * {@code retry = TRUE} and its current status is in {@code allowedSources}.
     * This guard prevents a bridge cycle from overwriting a concurrent
     * lifecycle transition that already consumed the flag.
     * <p>
     * The default implementation checks the flag, then delegates to
     * {@link #transitionStatus(UUID, Set, EventStatus, String)}. Stores with
     * atomic transitions should override it.
     *
     * @param eventId        event identifier
     * @param allowedSources statuses from which the transition is allowed
     * @return {@code true} if the event was transitioned
     * @since 1.4.0
     */
    default boolean transitionFromManualRetryFlag(UUID eventId, Set<EventStatus> allowedSources) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(allowedSources, "allowedSources must not be null");
        boolean flagged = findById(eventId)
                .filter(StoredEvent::retry)
                .filter(event -> allowedSources.contains(event.status()))
                .isPresent();
        if (!flagged) {
            return false;
        }
        return transitionStatus(eventId, allowedSources, EventStatus.NEW, null);
    }

    /**
     * Finds events of the given service whose legacy manual retry flag is set
     * ({@code retry = TRUE}), limited to {@code batchSize} results.
     * <p>
     * The trigger is independent of the lifecycle status and of the updated-at
     * cutoff: an operator may flag any event, including a terminal one. The
     * {@code service} filter is mandatory so a shared store cannot leak foreign
     * events into the batch.
     * <p>
     * {@code ManualRetryFlagBridge} uses this query to transfer the flag into an
     * {@code event_retry} row. The flag itself is not cleared here; it is
     * cleared by the first lifecycle transition to a non-{@code NEW} status.
     * <p>
     * The default implementation filters the result of
     * {@link #findRetryableEvents(List, Instant, int, String)} by
     * {@link StoredEvent#retry()} for custom stores. Override it to push the
     * flag filter and limit down to the underlying store.
     *
     * @param service   the originating service to filter by (must not be null)
     * @param batchSize maximum number of events to return
     * @return matching events, at most {@code batchSize} (never null)
     * @throws NullPointerException if service is null
     * @since 1.4.0
     */
    default List<StoredEvent> findManualRetryFlagged(String service, int batchSize) {
        Objects.requireNonNull(service, "service must not be null");
        if (batchSize <= 0) {
            return List.of();
        }
        return findRetryableEvents(List.of(EventStatus.values()), Instant.now(), batchSize, service).stream()
                .filter(StoredEvent::retry)
                .toList();
    }

    /**
     * Deletes events by their identifiers.
     * <p>
     * Used by the cleanup scheduler to skip events that still have pending
     * retry rows. The default implementation rejects the call so that custom
     * stores keep their previous cleanup behaviour.
     *
     * @param eventIds event identifiers
     * @return number of deleted events
     * @throws UnsupportedOperationException if the store does not support deletion by ID
     * @since 1.4.0
     */
    default int deleteByIds(Collection<UUID> eventIds) {
        throw new UnsupportedOperationException(
                "deleteByIds is not supported by " + getClass().getName());
    }

    /**
     * Finds an event by its unique identifier.
     *
     * @param eventId the event ID
     * @return the event, or empty if not found
     */
    Optional<StoredEvent> findById(UUID eventId);

    /**
     * Deletes events matching any of the given statuses that were last
     * updated before the given timestamp.
     * <p>
     * Implementations should delete in batches of up to {@code batchSize}
     * rows per batch to minimise lock contention and transaction size.
     * The method returns the total number of deleted events.
     * <p>
     * Used by the cleanup scheduler to remove old terminal events
     * (HANDLED, UNDEFINED) from the store.
     *
     * @param statuses  the statuses to delete (must not be null or empty)
     * @param before    only delete events updated before this time
     * @param batchSize maximum number of events to delete per batch
     * @return the total number of deleted events
     * @since 1.2.0
     */
    int deleteByStatuses(List<EventStatus> statuses, Instant before, int batchSize);
}
