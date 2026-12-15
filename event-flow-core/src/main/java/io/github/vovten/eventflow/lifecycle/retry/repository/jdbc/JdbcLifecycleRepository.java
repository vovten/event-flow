package io.github.vovten.eventflow.lifecycle.retry.repository.jdbc;

import io.github.vovten.eventflow.lifecycle.ack.AcceptedWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckWrite;
import io.github.vovten.eventflow.lifecycle.ack.HandledWrite;
import io.github.vovten.eventflow.lifecycle.ack.CompletedWrite;
import io.github.vovten.eventflow.lifecycle.ack.PublishedWrite;
import io.github.vovten.eventflow.lifecycle.store.db.JdbcEventStore;
import io.github.vovten.eventflow.lifecycle.store.db.StatusTransition;
import io.github.vovten.eventflow.lifecycle.retry.store.jdbc.JdbcEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryKey;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.retry.RetryKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * JDBC implementation of {@link LifecycleRepository}.
 * <p>
 * Each transition updates {@code event_store} and {@code event_retry} on one
 * connection inside a single transaction. A failure on either side rolls back
 * both.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class JdbcLifecycleRepository implements LifecycleRepository {

    private static final Logger log = LoggerFactory.getLogger(JdbcLifecycleRepository.class);

    private static final Set<EventStatus> PUBLISH_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.FAILED);

    private static final Set<EventStatus> ACCEPTANCE_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED);

    private static final Set<EventStatus> PROCESSING_SOURCES =
            Set.of(EventStatus.NEW, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.FAILED);

    /**
     * Manual retry may resurrect any terminal or failed status, but never
     * an event that is already {@code NEW}: a second manual retry while the
     * retry is already scheduled must not increment {@code retry_count} again.
     */
    private static final Set<EventStatus> MANUAL_RETRY_SOURCES = Set.of(
            EventStatus.UNDEFINED, EventStatus.PUBLISHED, EventStatus.ACCEPTED,
            EventStatus.HANDLED, EventStatus.FAILED, EventStatus.DEAD);

    private final DataSource dataSource;
    private final JdbcEventStore eventStore;
    private final JdbcEventRetryStore retryStore;

    /**
     * Creates a repository.
     *
     * @param dataSource the DataSource used for transactions
     * @param eventStore the JDBC event store
     * @param retryStore the JDBC retry store
     */
    public JdbcLifecycleRepository(DataSource dataSource,
                                   JdbcEventStore eventStore,
                                   JdbcEventRetryStore retryStore) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.retryStore = Objects.requireNonNull(retryStore, "retryStore must not be null");
    }

    @Override
    public void onPublishFailed(UUID eventId, String service, RetryReason reason,
                                Instant nextAttemptAt, String errorType, String error) {
        inTransaction(conn -> {
            boolean applied = eventStore.transitionStatus(
                    conn, eventId, PUBLISH_SOURCES, EventStatus.FAILED, error);
            if (applied) {
                schedule(conn, eventId, service, RetryKind.DELIVERY, 1,
                        reason, nextAttemptAt, null, errorType, error);
            }
        });
    }

    @Override
    public boolean tryOnPublished(UUID eventId) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> applied.set(eventStore.transitionStatus(
                conn, eventId, PUBLISH_SOURCES, EventStatus.PUBLISHED, null)));
        return applied.get();
    }

    @Override
    public void onAccepted(UUID eventId, int deliveryAttempt) {
        tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public boolean tryOnAccepted(UUID eventId, int deliveryAttempt) {
        return tryOnAccepted(eventId, deliveryAttempt, null, null);
    }

    @Override
    public boolean tryOnAccepted(UUID eventId, int deliveryAttempt, String service,
                                 Instant processingDeadline) {
        AtomicBoolean processed = new AtomicBoolean(false);
        inTransaction(conn -> {
            boolean applied = eventStore.transitionStatus(
                    conn, eventId, ACCEPTANCE_SOURCES, EventStatus.ACCEPTED, null);
            Optional<StoredEvent> current = eventStore.findById(conn, eventId);
            // A delivery confirmation for a terminal event preserves the status
            // but must still clear the DELIVERY row. Only an unknown event makes
            // the ack unprocessable.
            if (applied || current.isPresent()) {
                retryStore.complete(conn, eventId, RetryKind.DELIVERY);
                if (applied && processingDeadline != null
                        && retryStore.find(conn, eventId, RetryKind.PROCESSING).isEmpty()) {
                    String owner = service != null ? service
                            : current.map(StoredEvent::service).orElse(null);
                    if (owner != null && !owner.isBlank()) {
                        schedule(conn, eventId, owner, RetryKind.PROCESSING, 1,
                                RetryReason.PROCESSING_TIMEOUT, processingDeadline,
                                null, null, null);
                    }
                }
                processed.set(true);
            }
        });
        return processed.get();
    }

    @Override
    public void onDeliveryAbandoned(UUID eventId) {
        inTransaction(conn -> retryStore.complete(conn, eventId, RetryKind.DELIVERY));
    }

    @Override
    public void onProcessingFailed(UUID eventId, String service, int attempt,
                                   boolean retryable, Instant nextAttemptAt,
                                   String policyName, String errorType, String error) {
        tryOnProcessingFailed(eventId, service, attempt, retryable, nextAttemptAt,
                policyName, errorType, error);
    }

    @Override
    public boolean tryOnProcessingFailed(UUID eventId, String service, int attempt,
                                         boolean retryable, Instant nextAttemptAt,
                                         String policyName, String errorType, String error) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> {
            EventStatus target = retryable ? EventStatus.FAILED : EventStatus.DEAD;
            boolean updated = eventStore.transitionStatus(
                    conn, eventId, PROCESSING_SOURCES, target, error);
            applied.set(updated);
            if (!updated) {
                return;
            }
            retryStore.complete(conn, eventId, RetryKind.DELIVERY);
            if (retryable) {
                schedule(conn, eventId, service, RetryKind.PROCESSING, attempt,
                        RetryReason.HANDLER_FAILED, nextAttemptAt, policyName, errorType, error);
            } else {
                deadOrSchedule(conn, eventId, service, RetryKind.PROCESSING,
                        RetryReason.HANDLER_FAILED, policyName, errorType, error);
            }
        });
        return applied.get();
    }

    @Override
    public void onProcessingDisabled(UUID eventId, String errorType, String error) {
        tryOnProcessingDisabled(eventId, errorType, error);
    }

    @Override
    public boolean tryOnProcessingDisabled(UUID eventId, String errorType, String error) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> {
            boolean updated = eventStore.transitionStatus(
                    conn, eventId, PROCESSING_SOURCES, EventStatus.FAILED, error);
            applied.set(updated);
            if (updated) {
                retryStore.complete(conn, eventId, RetryKind.DELIVERY);
            }
        });
        return applied.get();
    }

    @Override
    public void onHandled(UUID eventId, int attempt) {
        tryOnHandled(eventId, attempt);
    }

    @Override
    public boolean tryOnHandled(UUID eventId, int attempt) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> {
            boolean updated = eventStore.transitionStatus(
                    conn, eventId, PROCESSING_SOURCES, EventStatus.HANDLED, null);
            applied.set(updated);
            if (updated) {
                retryStore.complete(conn, eventId, RetryKind.DELIVERY);
                retryStore.complete(conn, eventId, RetryKind.PROCESSING);
            }
        });
        return applied.get();
    }

    /**
     * Returns whether this repository can rely on per-statement update counts
     * from {@link java.sql.PreparedStatement#executeBatch()}.
     * <p>
     * Delegates to the event store dialect capability. Ack DB batching must not
     * be enabled when this returns {@code false}.
     *
     * @return {@code true} when JDBC batch update counts are reliable
     * @since 2.0.0
     */
    public boolean supportsBatchUpdateCounts() {
        return eventStore.supportsBatchUpdateCounts();
    }

    /**
     * Applies acknowledgment and publish-result writes in one transaction with
     * JDBC batches.
     * <p>
     * Stale acknowledgment writes are filtered inside the transaction: the retry
     * row attempts for the whole batch are prefetched with one query per retry
     * kind, and a write is dropped when
     * {@code write.attempt() < retryRow.attempt()}. Filtered writes do not
     * change status, complete retry rows or seed a watchdog. A
     * {@link PublishedWrite} is never stale-filtered: its conditional
     * {@code NEW/FAILED -> PUBLISHED} transition already rejects late results.
     * A {@link HandledWrite} is never stale-filtered either: success is terminal
     * and monotone, the transition only accepts non-terminal source statuses and
     * the attempt number of a success ack is not used, so a redelivered original
     * that carries {@code attempt = 1} while the retry row already advanced must
     * still be applied instead of dead-lettering a handled event.
     * <p>
     * Writes are grouped by type. {@code PublishedWrite}, {@code HandledWrite}
     * and {@code AcceptedWrite} converge regardless of their relative order for
     * the same event: a final {@code HANDLED} transition clears any processing
     * watchdog row seeded by an accepted write.
     * <p>
     * On any SQL error the transaction is rolled back and the exception is
     * propagated. The caller ({@code AckWriteBatcher}) retries the batch
     * per-item by calling this method with a single write after the transaction
     * has been closed, isolating a poisoned row while repeating the stale check.
     *
     * @param batch lifecycle writes in arrival order
     * @return the number of writes that were applied
     * @since 2.0.0
     */
    @Override
    public int applyAckBatch(List<AckWrite> batch) {
        if (batch == null || batch.isEmpty()) {
            return 0;
        }
        AtomicInteger applied = new AtomicInteger();
        inTransaction(conn -> {
            FilteredWrites filtered = filterStaleWrites(conn, batch);
            List<PublishedWrite> published = new ArrayList<>();
            List<CompletedWrite> completed = new ArrayList<>();
            List<HandledWrite> handled = new ArrayList<>();
            List<AcceptedWrite> accepted = new ArrayList<>();
            for (AckWrite write : filtered.writes()) {
                switch (write) {
                    case PublishedWrite publishedWrite -> published.add(publishedWrite);
                    case CompletedWrite completedWrite -> completed.add(completedWrite);
                    case HandledWrite handledWrite -> handled.add(handledWrite);
                    case AcceptedWrite acceptedWrite -> accepted.add(acceptedWrite);
                }
            }
            // Handled before Accepted: a final HANDLED transition already
            // clears both retry rows, and the accepted branch skips the
            // watchdog when its transition was rejected, avoiding a pointless
            // watchdog INSERT followed by DELETE.
            applied.set(applyPublishedWrites(conn, published)
                    + applyPersistedCompletions(conn, completed)
                    + applyHandledWrites(conn, handled)
                    + applyAcceptedWrites(conn, accepted, filtered.processingAttempts()));
        });
        return applied.get();
    }

    private FilteredWrites filterStaleWrites(Connection conn, List<AckWrite> batch)
            throws SQLException {
        Map<RetryKind, Set<UUID>> eventIdsByKind = new EnumMap<>(RetryKind.class);
        for (AckWrite write : batch) {
            if (write instanceof HandledWrite) {
                // A success write is never stale-filtered (see below), so its
                // retry attempts are needed neither for filtering nor for
                // watchdog suppression.
                continue;
            }
            RetryKind kind = retryKindOf(write);
            if (kind == null) {
                continue;
            }
            eventIdsByKind.computeIfAbsent(kind, ignored -> new HashSet<>())
                    .add(write.eventId());
            if (write instanceof AcceptedWrite accepted && accepted.processingDeadline() != null) {
                eventIdsByKind.computeIfAbsent(RetryKind.PROCESSING, ignored -> new HashSet<>())
                        .add(accepted.eventId());
            }
        }
        Map<RetryKind, Map<UUID, Integer>> attemptsByKind = new EnumMap<>(RetryKind.class);
        for (Map.Entry<RetryKind, Set<UUID>> entry : eventIdsByKind.entrySet()) {
            attemptsByKind.put(entry.getKey(),
                    retryStore.findAttempts(conn, entry.getValue(), entry.getKey()));
        }
        List<AckWrite> fresh = new ArrayList<>(batch.size());
        int stale = 0;
        for (AckWrite write : batch) {
            if (write instanceof HandledWrite) {
                // A success ack is never stale: HANDLED is terminal and monotone,
                // and applyHandledWrites ignores the attempt number, so a success
                // reported for an earlier attempt (a redelivered original after a
                // crash carries attempt 1 while the row already advanced) must
                // still be applied. Filtering it here dead-lettered events that
                // had actually been handled.
                fresh.add(write);
                continue;
            }
            RetryKind kind = retryKindOf(write);
            if (kind == null) {
                fresh.add(write);
                continue;
            }
            Integer currentAttempt = attemptsByKind.getOrDefault(kind, Map.of())
                    .get(write.eventId());
            if (currentAttempt != null && write.attempt() < currentAttempt) {
                stale++;
                log.debug("Ignoring stale {} ack for event {}: attempt {} < {}",
                        kind, write.eventId(), write.attempt(), currentAttempt);
                continue;
            }
            fresh.add(write);
        }
        if (stale > 0) {
            log.debug("Filtered {} stale ack write(s) from a batch of {}", stale, batch.size());
        }
        Map<UUID, Integer> processingAttempts = attemptsByKind.getOrDefault(
                RetryKind.PROCESSING, Map.of());
        return new FilteredWrites(fresh, processingAttempts);
    }

    private static RetryKind retryKindOf(AckWrite write) {
        return switch (write) {
            case HandledWrite handled -> handled.retryKind();
            case AcceptedWrite ignored -> RetryKind.DELIVERY;
            case PublishedWrite ignored -> null;
            case CompletedWrite ignored -> null;
        };
    }

    /**
     * Applies batched persisted-retry completions.
     * <p>
     * Each completion refreshes {@code status}, {@code error_details},
     * {@code updated_at} and clears {@code retry}, matched by {@code event_id}
     * only, which is exactly what the former per-event direct
     * {@code updateStatus(eventId, UNDEFINED, null)} did. Batching it into the
     * surrounding acknowledgment transaction removes one commit and one WAL
     * fsync per event.
     * <p>
     * Missing rows are tolerated node-for-node with the previous behaviour:
     * the direct call raised {@code NoSuchElementException}, which the store
     * update executor absorbed after logging. Here a zero update count is
     * counted as not applied and the batch continues.
     *
     * @param conn   active transaction connection
     * @param writes completions to apply, in arrival order
     * @return the number of rows refreshed
     * @throws SQLException on JDBC error
     */
    private int applyPersistedCompletions(Connection conn, List<CompletedWrite> writes)
            throws SQLException {
        if (writes.isEmpty()) {
            return 0;
        }
        List<UUID> eventIds = writes.stream()
                .map(CompletedWrite::eventId)
                .toList();
        int[] counts = eventStore.updateStatusBatch(conn, eventIds, EventStatus.UNDEFINED);
        int applied = 0;
        for (int count : counts) {
            if (count > 0) {
                applied++;
            }
        }
        return applied;
    }

    /**
     * Refreshes one persisted-retry completion outside a batch.
     * <p>
     * Used by the per-item fallback of the batcher, which retries writes one by
     * one after a failed batch. Missing rows raise the same exception as the
     * former direct call.
     *
     * @param eventId the event whose completion marker is refreshed
     * @return always {@code true}; a missing row raises instead
     * @since 2.0.0
     */
    @Override
    public boolean tryOnPersistedCompleted(UUID eventId) {
        eventStore.updateStatus(eventId, EventStatus.UNDEFINED, null);
        return true;
    }

    private int applyPublishedWrites(Connection conn, List<PublishedWrite> writes)
            throws SQLException {
        if (writes.isEmpty()) {
            return 0;
        }
        List<StatusTransition> transitions = writes.stream()
                .map(write -> new StatusTransition(write.eventId(), PUBLISH_SOURCES,
                        EventStatus.PUBLISHED, null))
                .toList();
        int[] counts = eventStore.transitionStatusBatch(conn, transitions);
        List<UUID> unknown = new ArrayList<>();
        int applied = 0;
        for (int i = 0; i < counts.length; i++) {
            if (counts[i] > 0) {
                applied++;
            } else {
                unknown.add(writes.get(i).eventId());
                log.debug("Ignoring late publish success for event {}: "
                                + "status is already newer or terminal",
                        writes.get(i).eventId());
            }
        }
        logUnknownAcks(conn, unknown);
        return applied;
    }

    private int applyHandledWrites(Connection conn, List<HandledWrite> writes)
            throws SQLException {
        if (writes.isEmpty()) {
            return 0;
        }
        List<StatusTransition> transitions = writes.stream()
                .map(write -> new StatusTransition(write.eventId(), PROCESSING_SOURCES,
                        EventStatus.HANDLED, null))
                .toList();
        int[] counts = eventStore.transitionStatusBatch(conn, transitions);
        List<RetryKey> completed = new ArrayList<>(writes.size() * 2);
        List<UUID> unknown = new ArrayList<>();
        int applied = 0;
        for (int i = 0; i < writes.size(); i++) {
            if (counts[i] > 0) {
                applied++;
                UUID eventId = writes.get(i).eventId();
                completed.add(new RetryKey(eventId, RetryKind.DELIVERY));
                completed.add(new RetryKey(eventId, RetryKind.PROCESSING));
            } else {
                unknown.add(writes.get(i).eventId());
            }
        }
        retryStore.completeBatch(conn, completed);
        logUnknownAcks(conn, unknown);
        return applied;
    }

    /**
     * Reports ack writes that could not be applied because the event does not
     * exist at all, mirroring the log message of the non-batched ack paths.
     * <p>
     * A rejected transition alone is not enough to call the ack unknown: the
     * event may simply be in a newer or terminal status. Only the absence of
     * the row is reported, so the lookup is limited to the rejected ids and
     * the happy path issues no extra query.
     *
     * @param conn        active transaction connection
     * @param rejectedIds event ids whose transition matched no row
     * @throws SQLException on JDBC error
     */
    private void logUnknownAcks(Connection conn, List<UUID> rejectedIds) throws SQLException {
        if (rejectedIds.isEmpty()) {
            return;
        }
        Set<UUID> known = eventStore.findServicesByIds(conn, rejectedIds).keySet();
        for (UUID eventId : rejectedIds) {
            if (!known.contains(eventId)) {
                log.info("Ignoring ack for unknown event: {}", eventId);
            }
        }
    }

    private int applyAcceptedWrites(Connection conn, List<AcceptedWrite> writes,
                                    Map<UUID, Integer> processingAttempts) throws SQLException {
        if (writes.isEmpty()) {
            return 0;
        }
        List<UUID> eventIds = writes.stream().map(AcceptedWrite::eventId).distinct().toList();
        Map<UUID, String> currentServices = eventStore.findServicesByIds(conn, eventIds);
        List<StatusTransition> transitions = writes.stream()
                .map(write -> new StatusTransition(write.eventId(), ACCEPTANCE_SOURCES,
                        EventStatus.ACCEPTED, null))
                .toList();
        int[] counts = eventStore.transitionStatusBatch(conn, transitions);
        List<RetryKey> completed = new ArrayList<>(writes.size());
        int processed = 0;
        for (int i = 0; i < writes.size(); i++) {
            UUID eventId = writes.get(i).eventId();
            // A delivery confirmation for a terminal event preserves the status
            // but must still clear the DELIVERY row. Only an unknown event makes
            // the ack unprocessable.
            if (counts[i] > 0 || currentServices.containsKey(eventId)) {
                processed++;
                completed.add(new RetryKey(eventId, RetryKind.DELIVERY));
            } else {
                log.info("Ignoring ack for unknown event: {}", eventId);
            }
        }
        retryStore.completeBatch(conn, completed);
        seedProcessingWatchdogs(conn, writes, counts, currentServices, processingAttempts.keySet());
        return processed;
    }

    private void seedProcessingWatchdogs(Connection conn, List<AcceptedWrite> writes,
                                         int[] counts, Map<UUID, String> currentServices,
                                         Set<UUID> processingRows) throws SQLException {
        for (int i = 0; i < writes.size(); i++) {
            AcceptedWrite write = writes.get(i);
            if (counts[i] <= 0 || write.processingDeadline() == null
                    || processingRows.contains(write.eventId())) {
                continue;
            }
            String owner = write.service() != null
                    ? write.service()
                    : currentServices.get(write.eventId());
            if (owner != null && !owner.isBlank()) {
                schedule(conn, write.eventId(), owner, RetryKind.PROCESSING, 1,
                        RetryReason.PROCESSING_TIMEOUT, write.processingDeadline(),
                        null, null, null);
            }
        }
    }

    @Override
    public void onNoHandler(UUID eventId, String service, int attempt,
                            String errorType, String error) {
        tryOnNoHandler(eventId, service, attempt, errorType, error);
    }

    @Override
    public boolean tryOnNoHandler(UUID eventId, String service, int attempt,
                                  String errorType, String error) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> {
            boolean updated = eventStore.transitionStatus(
                    conn, eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
            applied.set(updated);
            if (updated) {
                retryStore.complete(conn, eventId, RetryKind.DELIVERY);
                deadOrSchedule(conn, eventId, service, RetryKind.PROCESSING,
                        RetryReason.NO_HANDLER, null, errorType, error);
            }
        });
        return applied.get();
    }

    @Override
    public void onDeadLetter(UUID eventId, String service, RetryKind kind,
                             RetryReason reason, String errorType, String error) {
        tryOnDeadLetter(eventId, service, kind, reason, errorType, error);
    }

    @Override
    public boolean tryOnDeadLetter(UUID eventId, String service, RetryKind kind,
                                   RetryReason reason, String errorType, String error) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> {
            boolean updated = eventStore.transitionStatus(
                    conn, eventId, PROCESSING_SOURCES, EventStatus.DEAD, error);
            applied.set(updated);
            if (updated) {
                deadOrSchedule(conn, eventId, service, kind, reason, null, errorType, error);
            }
        });
        return applied.get();
    }

    @Override
    public void markForRetry(UUID eventId, String service) {
        tryMarkForRetry(eventId, service);
    }

    @Override
    public boolean tryMarkForRetry(UUID eventId, String service) {
        AtomicBoolean applied = new AtomicBoolean(false);
        inTransaction(conn -> {
            Optional<StoredEvent> current = eventStore.findById(conn, eventId);
            if (current.isEmpty()
                    || !MANUAL_RETRY_SOURCES.contains(current.get().status())) {
                return;
            }
            eventStore.markForRetry(conn, eventId);
            if (!eventStore.transitionStatus(
                    conn, eventId, MANUAL_RETRY_SOURCES, EventStatus.NEW, null)) {
                return;
            }
            applied.set(true);
            RetryKind kind = resolveKind(conn, eventId);
            Optional<RetryTask> existing = retryStore.find(conn, eventId, kind);
            String policyName = existing.map(RetryTask::policyName).orElse(null);
            schedule(conn, eventId, service, kind, 1,
                    RetryReason.HANDLER_FAILED, Instant.now(), policyName, null, null);
        });
        return applied.get();
    }

    @Override
    public boolean ensureManualRetryFromFlag(UUID eventId, String service, RetryKind retryKind) {
        AtomicBoolean bridged = new AtomicBoolean(false);
        inTransaction(conn -> {
            if (!eventStore.transitionFromManualRetryFlag(
                    conn, eventId, MANUAL_RETRY_SOURCES, null)) {
                return;
            }
            bridged.set(retryStore.ensureManualRetry(
                    conn, eventId, service, resolveKind(conn, eventId, retryKind), Instant.now()));
        });
        return bridged.get();
    }

    private void schedule(Connection conn, UUID eventId, String service, RetryKind kind,
                          int attempt, RetryReason reason, Instant nextAttemptAt,
                          String policyName, String errorType, String error) throws SQLException {
        RetryTask task = RetryTask.pending(
                        eventId, service, kind, attempt, reason, nextAttemptAt, policyName)
                .withNextAttempt(attempt, reason, nextAttemptAt, errorType, error);
        retryStore.schedule(conn, task);
    }

    private void deadOrSchedule(Connection conn, UUID eventId, String service, RetryKind kind,
                                RetryReason reason, String policyName,
                                String errorType, String error) throws SQLException {
        if (retryStore.find(conn, eventId, kind).isPresent()) {
            retryStore.dead(conn, eventId, kind, reason, errorType, error);
            return;
        }
        RetryTask dead = RetryTask.pending(
                        eventId, service, kind, 1, reason, Instant.now(), policyName)
                .withDead(reason, errorType, error);
        retryStore.schedule(conn, dead);
    }

    private RetryKind resolveKind(Connection conn, UUID eventId) throws SQLException {
        return resolveKind(conn, eventId, RetryKind.PROCESSING);
    }

    private RetryKind resolveKind(Connection conn, UUID eventId, RetryKind fallback)
            throws SQLException {
        if (retryStore.find(conn, eventId, RetryKind.PROCESSING).isPresent()) {
            return RetryKind.PROCESSING;
        }
        if (retryStore.find(conn, eventId, RetryKind.DELIVERY).isPresent()) {
            return RetryKind.DELIVERY;
        }
        return fallback;
    }

    private void inTransaction(TransactionWork work) {
        try (Connection conn = dataSource.getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                work.run(conn);
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                rollback(conn, e);
                throw e;
            } finally {
                restoreAutoCommit(conn, autoCommit);
            }
        } catch (SQLException e) {
            throw new RuntimeException("Lifecycle transaction failed", e);
        }
    }

    private void rollback(Connection conn, Exception cause) {
        try {
            conn.rollback();
        } catch (SQLException rollbackError) {
            cause.addSuppressed(rollbackError);
            log.warn("Failed to rollback lifecycle transaction", rollbackError);
        }
    }

    private void restoreAutoCommit(Connection conn, boolean autoCommit) {
        try {
            conn.setAutoCommit(autoCommit);
        } catch (SQLException e) {
            log.warn("Failed to restore auto-commit state", e);
        }
    }

    @FunctionalInterface
    private interface TransactionWork {
        void run(Connection conn) throws SQLException;
    }

    private record FilteredWrites(List<AckWrite> writes,
                                  Map<UUID, Integer> processingAttempts) {
    }
}
