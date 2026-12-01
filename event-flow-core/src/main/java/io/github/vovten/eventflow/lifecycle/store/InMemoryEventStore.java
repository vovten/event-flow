package io.github.vovten.eventflow.lifecycle.store;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.stream.Collectors.toList;

/**
 * In-memory implementation of {@link EventStore} backed by a {@link ConcurrentHashMap}.
 * <p>
 * Suitable for testing and single-JVM scenarios where persistence across restarts
 * is not required.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public class InMemoryEventStore implements EventStore {

    private static final Logger log = LoggerFactory.getLogger(InMemoryEventStore.class);

    private final Map<UUID, StoredEvent> store = new ConcurrentHashMap<>();

    @Override
    public String getType() {
        return "in-memory";
    }

    @Override
    public void save(StoredEvent event) {
        StoredEvent previous = store.putIfAbsent(event.eventId(), event);
        if (previous != null) {
            throw new IllegalArgumentException(
                    "Event with ID " + event.eventId() + " already exists");
        }
    }

    @Override
    public void updateStatus(UUID eventId, EventStatus status, String errorDetails) {
        StoredEvent existing = store.computeIfPresent(eventId, (id, event) -> {
            if (status == EventStatus.NEW) {
                if (event.retry()) {
                    return event.withStatus(EventStatus.NEW, errorDetails);
                }
                return event.withRetry().withStatus(EventStatus.NEW, errorDetails);
            }
            return event.withStatus(status, errorDetails).withRetryFlag(false);
        });
        if (existing == null) {
            throw new NoSuchElementException("Event not found: " + eventId);
        }
    }

    @Override
    public void recordRetryFailure(UUID eventId, String errorDetails) {
        StoredEvent existing = store.computeIfPresent(eventId, (id, event) -> new StoredEvent(
                event.eventId(), event.eventType(), event.service(), event.payload(),
                event.channels(), event.processId(), event.status(),
                event.retry() ? event.retryCount() : event.retryCount() + 1,
                false, event.createdAt(), Instant.now(), errorDetails));
        if (existing == null) {
            throw new NoSuchElementException("Event not found: " + eventId);
        }
    }

    @Override
    public boolean transitionStatus(UUID eventId, Set<EventStatus> allowedSources,
                                    EventStatus target, String errorDetails) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(allowedSources, "allowedSources must not be null");
        Objects.requireNonNull(target, "target must not be null");
        if (allowedSources.isEmpty()) {
            log.debug("Rejected status transition for event {}: allowedSources is empty", eventId);
            return false;
        }
        AtomicBoolean applied = new AtomicBoolean(false);
        StoredEvent result = store.computeIfPresent(eventId, (id, event) -> {
            if (!allowedSources.contains(event.status())) {
                log.debug("Rejected status transition for event {}: current status {} is not in {}",
                        eventId, event.status(), allowedSources);
                return event;
            }
            applied.set(true);
            if (target == EventStatus.NEW) {
                return event.retry()
                        ? event.withStatus(EventStatus.NEW, errorDetails)
                        : event.withRetry().withStatus(EventStatus.NEW, errorDetails);
            }
            return event.withStatus(target, errorDetails).withRetryFlag(false);
        });
        if (result == null) {
            log.debug("Rejected status transition for event {}: event not found", eventId);
        }
        return applied.get();
    }

    /**
     * Moves a manually flagged event to {@code NEW} without incrementing the
     * retry counter.
     * <p>
     * The transition is rejected unless the event is both flagged and in one of
     * the allowed source statuses, mirroring the conditional JDBC update.
     *
     * @param eventId        event identifier
     * @param allowedSources statuses from which the transition is allowed
     * @return {@code true} if the event was transitioned
     */
    @Override
    public boolean transitionFromManualRetryFlag(UUID eventId, Set<EventStatus> allowedSources) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(allowedSources, "allowedSources must not be null");
        if (allowedSources.isEmpty()) {
            return false;
        }
        AtomicBoolean applied = new AtomicBoolean(false);
        store.computeIfPresent(eventId, (id, event) -> {
            if (!event.retry() || !allowedSources.contains(event.status())) {
                return event;
            }
            applied.set(true);
            return event.withStatus(EventStatus.NEW, null);
        });
        return applied.get();
    }

    @Override
    public List<StoredEvent> findByStatus(EventStatus status, Instant before) {
        return store.values().stream()
                .filter(e -> e.status() == status)
                .filter(e -> e.updatedAt().isBefore(before))
                .collect(toList());
    }

    @Override
    public List<StoredEvent> findByStatuses(List<EventStatus> statuses, Instant before, int batchSize) {
        if (statuses.isEmpty() || batchSize <= 0) {
            return List.of();
        }
        Set<EventStatus> statusSet = EnumSet.copyOf(statuses);
        return store.values().stream()
                .filter(e -> statusSet.contains(e.status()))
                .filter(e -> e.updatedAt().isBefore(before))
                .limit(batchSize)
                .collect(toList());
    }

    @Override
    public List<StoredEvent> findByStatusesAndService(List<EventStatus> statuses, Instant before,
                                                       int batchSize, String service) {
        Objects.requireNonNull(service, "service must not be null");
        if (statuses.isEmpty() || batchSize <= 0) {
            return List.of();
        }
        Set<EventStatus> statusSet = EnumSet.copyOf(statuses);
        return store.values().stream()
                .filter(e -> statusSet.contains(e.status()))
                .filter(e -> e.updatedAt().isBefore(before))
                .filter(e -> service.equals(e.service()))
                .limit(batchSize)
                .collect(toList());
    }

    @Override
    public void markForRetry(UUID eventId) {
        StoredEvent existing = store.computeIfPresent(eventId, (id, event) ->
                event.withRetryFlag(true).withStatus(event.status(), null)
        );
        if (existing == null) {
            throw new NoSuchElementException("Event not found: " + eventId);
        }
    }

    @Override
    public List<StoredEvent> findRetryableEvents(List<EventStatus> statuses, Instant before, int batchSize, String service) {
        if (statuses.isEmpty() || batchSize <= 0) {
            return List.of();
        }
        Objects.requireNonNull(service, "service must not be null");
        Set<EventStatus> statusSet = EnumSet.copyOf(statuses);
        return store.values().stream()
                .filter(e -> (statusSet.contains(e.status()) && e.updatedAt().isBefore(before)) || e.retry())
                .filter(e -> service.equals(e.service()))
                .limit(batchSize)
                .collect(toList());
    }

    @Override
    public List<StoredEvent> findManualRetryFlagged(String service, int batchSize) {
        Objects.requireNonNull(service, "service must not be null");
        if (batchSize <= 0) {
            return List.of();
        }
        return store.values().stream()
                .filter(e -> e.retry() && service.equals(e.service()))
                .sorted(Comparator.comparing(StoredEvent::updatedAt))
                .limit(batchSize)
                .collect(toList());
    }

    @Override
    public Optional<StoredEvent> findById(UUID eventId) {
        return Optional.ofNullable(store.get(eventId));
    }

    @Override
    public int deleteByStatuses(List<EventStatus> statuses, Instant before, int batchSize) {
        Set<EventStatus> statusSet = EnumSet.copyOf(statuses);
        int[] deletedCount = {0};
        store.values().removeIf(event -> {
            if (statusSet.contains(event.status()) && event.updatedAt().isBefore(before)) {
                deletedCount[0]++;
                return true;
            }
            return false;
        });
        return deletedCount[0];
    }

    @Override
    public int deleteByIds(Collection<UUID> eventIds) {
        if (eventIds == null || eventIds.isEmpty()) {
            return 0;
        }
        Set<UUID> ids = Set.copyOf(eventIds);
        int before = store.size();
        store.keySet().removeIf(ids::contains);
        return before - store.size();
    }

    /**
     * Returns the total number of stored events (for testing).
     *
     * @return number of stored events
     */
    int size() {
        return store.size();
    }

    /**
     * Removes all events from the store (for testing).
     */
    void clear() {
        store.clear();
    }
}
