package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Persists {@link PreparedEvent}s into the {@link EventStore} under the configured
 * insert strategy: fresh insert versus reset of an existing row, honouring the
 * policies of source statuses allowed for retry reset and manual retry.
 * <p>
 * Single responsibility — the persistence strategy. Recording the publish result
 * (status transitions) and durable-retry routing are deliberately not mixed in here;
 * both methods return a {@link RegistrationOutcome} so the facade maps it to a
 * dispatch decision in one place.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class EventRegistrar {

    private static final Logger log = LoggerFactory.getLogger(EventRegistrar.class);

    /**
     * Statuses from which a retry publish may reset the event to {@code NEW}.
     * Terminal statuses are intentionally excluded.
     */
    private static final Set<EventStatus> RETRY_RESET_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.FAILED);

    /**
     * A manual retry is an explicit operator override and may resurrect any
     * status, including {@code UNDEFINED}, {@code HANDLED} and {@code DEAD}.
     */
    private static final Set<EventStatus> MANUAL_RETRY_SOURCES =
            Set.of(EventStatus.values());

    private final EventStore eventStore;
    private final EventLifecyclePublisher.InsertStrategy insertStrategy;
    private final String service;

    EventRegistrar(EventStore eventStore,
                   EventLifecyclePublisher.InsertStrategy insertStrategy,
                   String service) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.insertStrategy = Objects.requireNonNull(insertStrategy, "insertStrategy must not be null");
        this.service = service;
    }

    /**
     * Persists a {@code PERSISTED}-lifecycle event as {@code UNDEFINED} without
     * tracking its publish status; an existing row is left untouched.
     *
     * @param prepared the prepared event (must not be null)
     * @return {@link RegistrationOutcome#REGISTERED} when a new row was inserted,
     *         {@link RegistrationOutcome#ALREADY_PRESENT} when the row already existed
     */
    RegistrationOutcome persistNewOnly(PreparedEvent prepared) {
        UUID eventId = prepared.identity().eventId();
        String eventType = prepared.identity().eventType();
        if (shouldUseInsertOrIgnore()) {
            if (eventStore.saveOrIgnore(prepared.toStoredEvent(service, EventStatus.UNDEFINED))) {
                log.debug("Saved new event with UNDEFINED status: {} ({})", eventId, eventType);
                return RegistrationOutcome.REGISTERED;
            }
            log.trace("Event already persisted, skipping: {} ({})", eventId, eventType);
            return RegistrationOutcome.ALREADY_PRESENT;
        }
        Optional<StoredEvent> existing = eventStore.findById(eventId);
        if (existing.isPresent()) {
            log.trace("Event already persisted, skipping: {} ({})", eventId, eventType);
            return RegistrationOutcome.ALREADY_PRESENT;
        }
        eventStore.save(prepared.toStoredEvent(service, EventStatus.UNDEFINED));
        log.debug("Saved new event with UNDEFINED status: {} ({})", eventId, eventType);
        return RegistrationOutcome.REGISTERED;
    }

    /**
     * Persists a {@code MANAGED}-lifecycle event as {@code NEW}, resetting an
     * existing retry-eligible row to {@code NEW}.
     *
     * @param prepared the prepared event (must not be null)
     * @return the registration outcome; {@link RegistrationOutcome#NOT_ELIGIBLE}
     *         means the existing row could not be reset and dispatch must be skipped
     */
    RegistrationOutcome persistOrReset(PreparedEvent prepared) {
        UUID eventId = prepared.identity().eventId();
        String eventType = prepared.identity().eventType();
        if (shouldUseInsertOrIgnore()) {
            if (eventStore.saveOrIgnore(prepared.toStoredEvent(service, EventStatus.NEW))) {
                log.debug("Saved new event to store: {} ({})", eventId, eventType);
                return RegistrationOutcome.REGISTERED;
            }
            log.trace("Existing event detected via insert-or-ignore: {} ({})", eventId, eventType);
            return resetExisting(eventId, eventType);
        }
        Optional<StoredEvent> existing = eventStore.findById(eventId);
        if (existing.isPresent()) {
            return resetExisting(eventId, existing.get(), eventType);
        }
        eventStore.save(prepared.toStoredEvent(service, EventStatus.NEW));
        log.debug("Saved new event to store: {} ({})", eventId, eventType);
        return RegistrationOutcome.REGISTERED;
    }

    /**
     * Applies the existing-row policy after an insert-or-ignore conflict.
     * <p>
     * The conflicting row must still be present; if it disappeared in the
     * meantime (for example, a concurrent cleanup), the reset is rejected so the
     * caller does not dispatch an event that has no durable row.
     *
     * @param eventId   event identifier
     * @param eventType event type for diagnostics
     * @return {@link RegistrationOutcome#ALREADY_PRESENT} if the row was reset to
     *         {@code NEW}, {@link RegistrationOutcome#NOT_ELIGIBLE} otherwise
     */
    private RegistrationOutcome resetExisting(UUID eventId, String eventType) {
        Optional<StoredEvent> existing = eventStore.findById(eventId);
        if (existing.isEmpty()) {
            log.warn("Insert-or-ignore reported a conflict but event {} is no longer present", eventId);
            return RegistrationOutcome.NOT_ELIGIBLE;
        }
        return resetExisting(eventId, existing.get(), eventType);
    }

    private RegistrationOutcome resetExisting(UUID eventId, StoredEvent existing, String eventType) {
        Set<EventStatus> allowedSources = existing.retry()
                ? MANUAL_RETRY_SOURCES
                : RETRY_RESET_SOURCES;
        boolean reset = eventStore.transitionStatus(
                eventId, allowedSources, EventStatus.NEW, null);
        if (!reset) {
            log.debug("Cannot reset event for retry: {} ({})", eventId, eventType);
            return RegistrationOutcome.NOT_ELIGIBLE;
        }
        return RegistrationOutcome.ALREADY_PRESENT;
    }

    private boolean shouldUseInsertOrIgnore() {
        return insertStrategy == EventLifecyclePublisher.InsertStrategy.AUTO
                && eventStore.supportsInsertOrIgnore();
    }
}