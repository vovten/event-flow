package io.github.vovten.eventflow.lifecycle.retry.store;

import io.github.vovten.eventflow.retry.RetryKind;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence SPI for the durable retry queue.
 * <p>
 * One row exists per {@code (eventId, retryKind)}. The row is the source of
 * truth for pending retry work; the event payload remains in the event store.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public interface EventRetryStore {

    /**
     * Inserts or replaces a retry row.
     *
     * @param task the retry task
     */
    void schedule(RetryTask task);

    /**
     * Creates or revives a retry row for an explicit manual retry.
     * <p>
     * A missing row is inserted. An existing row is reset to
     * {@link RetryState#PENDING} with {@code attempt = 1} and a fresh
     * {@code nextAttemptAt}, preserving its policy name. An
     * {@link RetryState#IN_PROGRESS} row is left untouched so a manual retry
     * cannot duplicate work already claimed by a scheduler.
     * <p>
     * The default implementation reads the row and delegates to
     * {@link #schedule(RetryTask)}. Built-in stores override it with an atomic
     * conditional update to stay safe under concurrent bridge cycles.
     *
     * @param eventId       event identifier
     * @param service       owning service
     * @param retryKind     delivery or processing
     * @param nextAttemptAt earliest eligible time
     * @return {@code true} if a row was created or revived,
     *         {@code false} if it is currently {@code IN_PROGRESS}
     * @since 1.4.0
     */
    default boolean ensureManualRetry(UUID eventId, String service, RetryKind retryKind,
                                      Instant nextAttemptAt) {
        Optional<RetryTask> existing = find(eventId, retryKind);
        if (existing.isPresent() && existing.get().state() == RetryState.IN_PROGRESS) {
            return false;
        }
        RetryTask task = existing
                .map(row -> row.withNextAttempt(1, RetryReason.HANDLER_FAILED, nextAttemptAt, null, null))
                .orElseGet(() -> RetryTask.pending(
                        eventId, service, retryKind, 1, RetryReason.HANDLER_FAILED, nextAttemptAt, null));
        schedule(task);
        return true;
    }

    /**
     * Finds retry rows that are due for the given kind and service.
     * <p>
     * Implementations should include pending rows whose {@code nextAttemptAt}
     * is not after {@code now} and may include in-progress rows whose lease has
     * expired. Results are ordered by {@code nextAttemptAt} and limited to
     * {@code batchSize}.
     *
     * @param retryKind delivery or processing
     * @param service   owning service
     * @param now       current time
     * @param batchSize maximum number of rows
     * @return due retry rows (never null)
     */
    List<RetryTask> findDue(RetryKind retryKind, String service, Instant now, int batchSize);

    /**
     * Atomically claims a retry row.
     *
     * @param eventId      event identifier
     * @param retryKind    delivery or processing
     * @param owner        scheduler instance identifier
     * @param claimedUntil lease expiration
     * @return true if the row was claimed, false if it was already claimed or not due
     */
    boolean claim(UUID eventId, RetryKind retryKind, String owner, Instant claimedUntil);

    /**
     * Atomically claims the next attempt of a due row.
     * <p>
     * The claim succeeds only when the row still exists with
     * {@code expectedAttempt} and is either pending and due or in progress with
     * an expired lease. Implementations must perform this as a single
     * conditional update so a row completed by a concurrent ack is never
     * resurrected.
     *
     * @param eventId         event identifier
     * @param retryKind       delivery or processing
     * @param expectedAttempt attempt number observed when the row was read
     * @param nextAttempt     new 1-based attempt number
     * @param owner           scheduler instance identifier
     * @param now             current time
     * @param claimedUntil    lease expiration
     * @return true if the row was claimed and advanced
     */
    boolean claimNextAttempt(UUID eventId, RetryKind retryKind, int expectedAttempt,
                             int nextAttempt, String owner, Instant now, Instant claimedUntil);

    /**
     * Extends the claim lease of an in-progress row owned by this scheduler.
     * <p>
     * Called after a successful re-publish to switch the lease from the publish
     * budget to the acknowledgment timeout. The update must not resurrect a
     * completed or dead row and must only apply to the given attempt and owner.
     * <p>
     * The default implementation returns {@code false} so custom stores keep
     * working; built-in stores renew the lease atomically. When renewal is not
     * supported, the original publish-budget lease remains in effect.
     *
     * @param eventId      event identifier
     * @param retryKind    delivery or processing
     * @param owner        scheduler instance identifier
     * @param attempt      attempt number that was just published
     * @param claimedUntil new lease expiration
     * @return {@code true} if the lease was renewed
     * @since 2.0.0
     */
    default boolean renewClaim(UUID eventId, RetryKind retryKind, String owner, int attempt,
                               Instant claimedUntil) {
        return false;
    }

    /**
     * Reschedules a claimed row for another attempt.
     *
     * @param eventId       event identifier
     * @param retryKind     delivery or processing
     * @param attempt       new 1-based attempt number
     * @param nextAttemptAt next eligible time
     * @param errorType     error class name, may be null
     * @param error         error message, may be null
     */
    void reschedule(UUID eventId, RetryKind retryKind, int attempt, Instant nextAttemptAt,
                    String errorType, String error);

    /**
     * Updates an existing retry row without creating one.
     * <p>
     * Returns {@code false} when the row is absent or terminal, so a scheduler
     * cannot resurrect a row completed by a concurrent ack.
     *
     * @param task the updated row
     * @return true if an existing row was updated
     */
    boolean tryReschedule(RetryTask task);

    /**
     * Deletes a retry row after a successful outcome.
     *
     * @param eventId   event identifier
     * @param retryKind delivery or processing
     */
    void complete(UUID eventId, RetryKind retryKind);

    /**
     * Marks a retry row as terminally dead.
     *
     * @param eventId   event identifier
     * @param retryKind delivery or processing
     * @param reason    terminal reason
     * @param errorType error class name, may be null
     * @param error     error message, may be null
     */
    void dead(UUID eventId, RetryKind retryKind, RetryReason reason, String errorType, String error);

    /**
     * Finds a retry row.
     *
     * @param eventId   event identifier
     * @param retryKind delivery or processing
     * @return the row, or empty when absent
     */
    Optional<RetryTask> find(UUID eventId, RetryKind retryKind);

    /**
     * Deletes all retry rows for the given event identifiers.
     *
     * @param eventIds event identifiers
     * @return number of deleted rows
     */
    int deleteByEventIds(Collection<UUID> eventIds);
}
