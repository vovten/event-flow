package io.github.vovten.eventflow.lifecycle;

/**
 * Outcome of registering a {@link PreparedEvent} in the {@link EventStore}:
 * whether a new row was inserted, an existing row was found (and, for the
 * managed path, successfully reset to {@code NEW}), or the existing row could
 * not be reset — in which case dispatch must be skipped.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
enum RegistrationOutcome {
    /**
     * A new row was inserted.
     */
    REGISTERED,
    /**
     * An existing row was found; for the managed path it was reset to {@code NEW}.
     */
    ALREADY_PRESENT,
    /**
     * The existing row could not be reset (terminal status or vanished); skip dispatch.
     */
    NOT_ELIGIBLE
}