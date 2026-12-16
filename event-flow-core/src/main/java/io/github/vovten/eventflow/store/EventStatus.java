package io.github.vovten.eventflow.store;

import java.util.Arrays;

/**
 * Status of a stored event under lifecycle tracking.
 * <p>
 * A status is only meaningful when the event is tracked — see
 * {@link #UNDEFINED} for the untracked case. The store treats it as an opaque
 * field; the transitions below are driven by the {@code lifecycle} layer.
 * <pre>
 * PERSISTED:                         UNDEFINED (terminal, no tracking)
 *
 * MANAGED (full lifecycle):
 *   NEW ──publish──► PUBLISHED ──AcceptedAck──► ACCEPTED ──SuccessAck──► HANDLED
 *    │                   │                          │
 *    │                   │                          └──FailureAck──► FAILED
 *    │                   │                                                │
 *    └──publish fail─────┴────────────────────────────────────────────────┤
 *                                                                         │
 *                                             permanent failure / cap ────┴──► DEAD
 * </pre>
 * <p>
 * Each status has a single-character code used for efficient storage in the database.
 * The codes are mnemonic first letters of the status names for readability in DB dumps.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public enum EventStatus {

    /**
     * Event was persisted but is not lifecycle-tracked (PERSISTED lifecycle).
     */
    UNDEFINED('U'),

    /**
     * Event saved and lifecycle-tracked (MANAGED lifecycle), not yet published successfully.
     */
    NEW('N'),

    /**
     * Event was successfully published to all target transports.
     */
    PUBLISHED('P'),

    /**
     * Event was received by a consumer-side dispatcher. Delivery is confirmed;
     * the processing outcome is still pending.
     */
    ACCEPTED('A'),

    /**
     * Event was successfully handled by all registered handlers. Set via ack from dispatcher.
     */
    HANDLED('H'),

    /**
     * Event publication or handling failed. Manual retry is possible.
     * <p>
     * A publish that reached only some destinations also lands here: it is not
     * retried automatically because that would duplicate delivery to the
     * destinations that already received the event. Check
     * {@link StoredEvent#errorDetails()} for the specific cause.
     */
    FAILED('F'),

    /**
     * Terminal dead-letter state. No automatic retry remains; only manual
     * {@code markForRetry(eventId)} can resurrect the event.
     */
    DEAD('D');

    private final char code;

    EventStatus(char code) {
        this.code = code;
    }

    /**
     * Returns the character code for this status.
     *
     * @return status code character
     */
    public char getCode() {
        return code;
    }

    /**
     * Resolves a status from its character code.
     *
     * @param code the character code (e.g., 'U', 'N', 'P', 'A', 'H', 'F', 'D')
     * @return the corresponding status
     * @throws IllegalArgumentException if no status matches the code
     */
    public static EventStatus fromCode(char code) {
        return Arrays.stream(values())
                .filter(s -> s.code == code)
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown status code: " + code));
    }
}
