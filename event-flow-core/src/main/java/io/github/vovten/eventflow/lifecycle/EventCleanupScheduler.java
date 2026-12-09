package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.retry.RetryKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Scheduled cleanup of old terminal events from the {@link EventStore}.
 * <p>
 * Periodically deletes events with terminal statuses ({@link EventStatus#HANDLED},
 * {@link EventStatus#UNDEFINED}) that are older than a configured maximum age.
 * Deletion is performed in batches with a configurable pause between batches
 * to reduce database load and avoid long-running transactions.
 * <p>
 * {@link EventStatus#UNDEFINED} is included because it is the terminal status for
 * events published with {@code PERSISTED} lifecycle — they are saved once and never
 * transition to another status, making them safe to clean up after they age out.
 * <p>
 * {@link EventStatus#FAILED} events are never cleaned up automatically —
 * they are preserved for manual inspection and potential retry.
 * <p>
 * Implements {@link AutoCloseable} for resource management.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public final class EventCleanupScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(EventCleanupScheduler.class);

    /**
     * Maximum events to delete in a single cleanup cycle.
     * Beyond this, leftover events are picked up by the next cycle.
     * Prevents a single cycle from running indefinitely on a backlog
     * of millions of events.
     */
    private static final int MAX_DELETE_PER_CYCLE = 100_000;

    /**
     * Maximum candidate events scanned in a single cleanup cycle.
     * {@link #MAX_DELETE_PER_CYCLE} alone limits deletions, but a cycle whose
     * candidates never become deletable (active retry rows) could still
     * traverse an unbounded tail. The remainder is picked up by the next cycle.
     */
    private static final int MAX_SCANNED_PER_CYCLE = MAX_DELETE_PER_CYCLE * 10;

    /**
     * Terminal statuses safe for automatic cleanup.
     * HANDLED = successfully processed,
     * UNDEFINED = PERSISTED-lifecycle events that never transition further.
     */
    private static final List<EventStatus> TERMINAL_STATUSES = List.of(EventStatus.HANDLED, EventStatus.UNDEFINED);

    private final EventStore eventStore;
    private final Duration interval;
    private final Duration maxAge;
    private final int batchSize;
    private final Duration pauseBetweenBatches;
    private final EventRetryStore retryStore;
    private final Duration deadLetterMaxAge;
    private final int maxScannedPerCycle;
    private final ScheduledExecutorService scheduler;

    /**
     * Creates a new EventCleanupScheduler.
     *
     * @param eventStore          the event store to clean up
     * @param interval            delay between cleanup cycles
     * @param maxAge              events older than this are eligible for deletion
     * @param batchSize           maximum number of events to delete per batch
     * @param pauseBetweenBatches pause between consecutive delete batches
     */
    public EventCleanupScheduler(EventStore eventStore,
                                  Duration interval,
                                  Duration maxAge,
                                  int batchSize,
                                  Duration pauseBetweenBatches) {
        this(eventStore, interval, maxAge, batchSize, pauseBetweenBatches, null, null);
    }

    /**
     * Creates a cleanup scheduler that also respects durable retry rows and
     * dead-letter retention.
     *
     * @param eventStore          the event store to clean up
     * @param interval            delay between cleanup cycles
     * @param maxAge              terminal events older than this are eligible for deletion
     * @param batchSize           maximum number of events to delete per batch
     * @param pauseBetweenBatches pause between consecutive delete batches
     * @param retryStore          durable retry store, or null to disable dead-letter handling
     * @param deadLetterMaxAge    retention of dead-lettered events, or null to disable dead-letter handling
     */
    public EventCleanupScheduler(EventStore eventStore,
                                  Duration interval,
                                  Duration maxAge,
                                  int batchSize,
                                  Duration pauseBetweenBatches,
                                  EventRetryStore retryStore,
                                  Duration deadLetterMaxAge) {
        this(eventStore, interval, maxAge, batchSize, pauseBetweenBatches,
                retryStore, deadLetterMaxAge, MAX_SCANNED_PER_CYCLE);
    }

    /**
     * Creates a cleanup scheduler with an explicit per-cycle scan limit.
     * Package-private for testing the scan bound; production code uses the
     * public constructor with {@link #MAX_SCANNED_PER_CYCLE}.
     *
     * @param eventStore          the event store to clean up
     * @param interval            delay between cleanup cycles
     * @param maxAge              terminal events older than this are eligible for deletion
     * @param batchSize           maximum number of events to delete per batch
     * @param pauseBetweenBatches pause between consecutive delete batches
     * @param retryStore          durable retry store, or null to disable dead-letter handling
     * @param deadLetterMaxAge    retention of dead-lettered events, or null to disable dead-letter handling
     * @param maxScannedPerCycle  maximum candidate events scanned per cycle
     */
    EventCleanupScheduler(EventStore eventStore,
                          Duration interval,
                          Duration maxAge,
                          int batchSize,
                          Duration pauseBetweenBatches,
                          EventRetryStore retryStore,
                          Duration deadLetterMaxAge,
                          int maxScannedPerCycle) {
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.interval = Objects.requireNonNull(interval, "interval must not be null");
        this.maxAge = Objects.requireNonNull(maxAge, "maxAge must not be null");
        if (maxAge.isZero() || maxAge.isNegative()) {
            throw new IllegalArgumentException("maxAge must be positive");
        }
        this.batchSize = batchSize;
        this.pauseBetweenBatches = Objects.requireNonNull(pauseBetweenBatches,
                "pauseBetweenBatches must not be null");
        if ((retryStore == null) != (deadLetterMaxAge == null)) {
            throw new IllegalArgumentException(
                    "retryStore and deadLetterMaxAge must be either both set or both null");
        }
        if (deadLetterMaxAge != null
                && (deadLetterMaxAge.isZero() || deadLetterMaxAge.isNegative())) {
            throw new IllegalArgumentException("deadLetterMaxAge must be positive");
        }
        if (deadLetterMaxAge != null && deadLetterMaxAge.compareTo(maxAge) <= 0) {
            throw new IllegalArgumentException("deadLetterMaxAge must be greater than maxAge");
        }
        this.retryStore = retryStore;
        this.deadLetterMaxAge = deadLetterMaxAge;
        if (maxScannedPerCycle < 1) {
            throw new IllegalArgumentException("maxScannedPerCycle must be >= 1");
        }
        this.maxScannedPerCycle = maxScannedPerCycle;
        if (!pauseBetweenBatches.isZero() && pauseBetweenBatches.compareTo(interval) >= 0) {
            log.warn("pauseBetweenBatches ({}) is >= cleanup interval ({}). "
                    + "The next cycle may be delayed while the previous batch pause is still active.",
                    pauseBetweenBatches, interval);
        }
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "event-cleanup-scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Starts the cleanup scheduler. It will begin cleaning up old events
     * after the configured interval with jitter to avoid thundering herd
     * when multiple instances start simultaneously.
     */
    public void start() {
        long period = interval.toMillis();
        long initialDelay = period < 2 ? period : ThreadLocalRandom.current().nextLong(period);
        scheduler.scheduleWithFixedDelay(
                this::cleanupCycle,
                initialDelay,
                period,
                TimeUnit.MILLISECONDS
        );
        log.info("Event cleanup scheduler started: interval={}, maxAge={}, batchSize={}, pause={}",
                interval, maxAge, batchSize, pauseBetweenBatches);
    }

    /**
     * Stops the cleanup scheduler gracefully.
     */
    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Event cleanup scheduler stopped");
    }

    /**
     * Performs a single cleanup cycle: deletes old terminal events in batches
     * with pauses between batches.
     * <p>
     * Each batch runs in its own JDBC connection, so the pause genuinely reduces
     * database load. A single cycle deletes at most
     * {@value #MAX_DELETE_PER_CYCLE} events; the rest are picked up
     * by the next cycle.
     */
    public void cleanupCycle() {
        try {
            if (retryStore != null) {
                int totalDeleted = deleteTerminalSkippingRetries() + deleteDeadLetters();
                logResult(totalDeleted);
                return;
            }
            Instant deadline = Instant.now().minus(maxAge);
            int totalDeleted = deleteInBatches(deadline);
            logResult(totalDeleted);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.info("Cleanup cycle interrupted");
        } catch (Exception e) {
            log.error("Cleanup cycle failed", e);
        }
    }

    private int deleteTerminalSkippingRetries() throws InterruptedException {
        return deleteTerminalSkippingRetriesFor(TERMINAL_STATUSES, maxAge);
    }

    private int deleteDeadLetters() throws InterruptedException {
        return deleteTerminalSkippingRetriesFor(List.of(EventStatus.DEAD), deadLetterMaxAge);
    }

    /**
     * Deletes events with the given statuses older than {@code age}, skipping
     * events whose durable retry row is still active.
     * <p>
     * The primary path advances by the {@code (updated_at, event_id)} keyset
     * cursor ({@link EventStore#findByStatusesAfterCursor}): a batch whose
     * events are all skipped (active retry row) must not end the cycle,
     * otherwise the skipped events — which are always the oldest — keep
     * occupying the first batch and starve the deletable events behind them
     * (head-of-line blocking). Candidates blocked at one cycle are re-scanned
     * from the start of the next cycle; the per-cycle scan limit bounds that
     * repeated work.
     * <p>
     * Stores that do not override {@link EventStore#findByStatusesAfterCursor}
     * (the default method throws {@link UnsupportedOperationException}) fall
     * back to the non-paginated legacy scan: cleanup keeps working with the
     * pre-2.0.0 behavior, including head-of-line blocking on fully blocked
     * batches.
     *
     * @param statuses statuses eligible for deletion
     * @param age      maximum age of deletable events
     * @return the number of deleted events
     * @throws InterruptedException if the batch pause is interrupted
     */
    private int deleteTerminalSkippingRetriesFor(List<EventStatus> statuses, Duration age) throws InterruptedException {
        try {
            return deleteWithKeysetPagination(statuses, age);
        } catch (UnsupportedOperationException e) {
            log.warn("Event store '{}' does not support cursor pagination; "
                            + "falling back to non-paginated cleanup for statuses {}",
                    eventStore.getType(), statuses);
            return deleteWithoutPagination(statuses, age);
        }
    }

    /**
     * Keyset-paginated scan: advances by the {@code (updated_at, event_id)}
     * cursor instead of re-querying the oldest events on every batch, so a
     * fully skipped batch does not end the cycle.
     *
     * @param statuses statuses eligible for deletion
     * @param age      maximum age of deletable events
     * @return the number of deleted events
     * @throws InterruptedException if the batch pause is interrupted
     */
    private int deleteWithKeysetPagination(List<EventStatus> statuses, Duration age) throws InterruptedException {
        Instant deadline = Instant.now().minus(age);
        int totalDeleted = 0;
        int scanned = 0;
        Instant cursorUpdated = null;
        UUID cursorEventId = null;
        while (totalDeleted < MAX_DELETE_PER_CYCLE) {
            if (scanned >= maxScannedPerCycle) {
                log.info("Cleanup scan reached the per-cycle limit of {} candidate event(s); "
                                + "deleted {} so far, the remainder is deferred to the next cycle",
                        maxScannedPerCycle, totalDeleted);
                break;
            }
            int batch = Math.min(batchSize, MAX_DELETE_PER_CYCLE - totalDeleted);
            List<StoredEvent> candidates = eventStore.findByStatusesAfterCursor(
                    statuses, deadline, cursorUpdated, cursorEventId, batch);
            if (candidates.isEmpty()) {
                break;
            }
            scanned += candidates.size();
            StoredEvent last = candidates.getLast();
            if (!advancesPast(cursorUpdated, cursorEventId, last)) {
                log.warn("Cleanup scan did not advance past cursor (updated_at={}, event_id={}); "
                                + "deferring the remaining {} event(s) to the next cycle",
                        cursorUpdated, cursorEventId, candidates.size());
                break;
            }
            cursorUpdated = last.updatedAt();
            cursorEventId = last.eventId();
            List<UUID> deletable = candidates.stream()
                    .map(StoredEvent::eventId)
                    .filter(this::retryIsTerminal)
                    .toList();
            if (!deletable.isEmpty()) {
                totalDeleted += deleteWithRetries(deletable);
            }
            pauseIfFullBatch(candidates.size(), batch);
            if (candidates.size() < batch) {
                break;
            }
        }
        return totalDeleted;
    }

    /**
     * Non-paginated legacy scan for stores without cursor pagination:
     * re-queries the oldest eligible batch every iteration and stops when a
     * batch contains no deletable events — the pre-2.0.0 behavior, including
     * head-of-line blocking on fully blocked batches.
     *
     * @param statuses statuses eligible for deletion
     * @param age      maximum age of deletable events
     * @return the number of deleted events
     * @throws InterruptedException if the batch pause is interrupted
     */
    private int deleteWithoutPagination(List<EventStatus> statuses, Duration age) throws InterruptedException {
        Instant deadline = Instant.now().minus(age);
        int totalDeleted = 0;
        while (totalDeleted < MAX_DELETE_PER_CYCLE) {
            int batch = Math.min(batchSize, MAX_DELETE_PER_CYCLE - totalDeleted);
            List<StoredEvent> candidates = eventStore.findByStatuses(statuses, deadline, batch);
            if (candidates.isEmpty()) {
                break;
            }
            List<UUID> deletable = candidates.stream()
                    .map(StoredEvent::eventId)
                    .filter(this::retryIsTerminal)
                    .toList();
            if (deletable.isEmpty()) {
                break;
            }
            totalDeleted += deleteWithRetries(deletable);
            pauseIfFullBatch(candidates.size(), batch);
            if (candidates.size() < batch) {
                break;
            }
        }
        return totalDeleted;
    }

    /**
     * Checks that the last event of a candidate batch moves the scan cursor.
     * <p>
     * This is a loop guard, not an ordering check: the store's cursor
     * pagination defines the scan order, and the cycle stops only when a
     * batch repeats the cursor position exactly — a store that cannot page
     * forward would otherwise spin on the same page forever.
     *
     * @param cursorUpdated current cursor {@code updated_at}, or {@code null}
     *                      for the first page
     * @param cursorEventId current cursor {@code event_id}, or {@code null}
     *                      for the first page
     * @param last          last event of the candidate batch
     * @return {@code true} when {@code last} differs from the current cursor,
     *         or the cursor is still empty (first page)
     */
    private boolean advancesPast(Instant cursorUpdated, UUID cursorEventId, StoredEvent last) {
        if (cursorUpdated == null) {
            return true;
        }
        return !last.updatedAt().equals(cursorUpdated) || !last.eventId().equals(cursorEventId);
    }

    private int deleteWithRetries(List<UUID> eventIds) {
        int deleted = eventStore.deleteByIds(eventIds);
        retryStore.deleteByEventIds(eventIds);
        return deleted;
    }

    private boolean retryIsTerminal(UUID eventId) {
        return retryStore.find(eventId, RetryKind.DELIVERY)
                        .map(row -> row.state() == RetryState.DEAD)
                        .orElse(true)
                && retryStore.find(eventId, RetryKind.PROCESSING)
                        .map(row -> row.state() == RetryState.DEAD)
                        .orElse(true);
    }

    private int deleteInBatches(Instant deadline) throws InterruptedException {
        int totalDeleted = 0;
        while (totalDeleted < MAX_DELETE_PER_CYCLE) {
            int remaining = MAX_DELETE_PER_CYCLE - totalDeleted;
            int currentBatchSize = Math.min(batchSize, remaining);
            int deleted = eventStore.deleteByStatuses(TERMINAL_STATUSES, deadline, currentBatchSize);
            if (deleted == 0) {
                break;
            }
            totalDeleted += deleted;
            pauseIfFullBatch(deleted, currentBatchSize);
            if (deleted < batchSize) {
                break;
            }
        }
        if (totalDeleted == MAX_DELETE_PER_CYCLE) {
            log.info("Cleanup cycle reached max per cycle ({}), deferring remaining events",
                    MAX_DELETE_PER_CYCLE);
        }
        return totalDeleted;
    }

    private void pauseIfFullBatch(int deleted, int batchSize) throws InterruptedException {
        if (deleted != batchSize || pauseBetweenBatches.isZero()) {
            return;
        }
        long pauseMs = Math.min(pauseBetweenBatches.toMillis(), interval.toMillis() / 2);
        if (pauseMs > 0) {
            Thread.sleep(pauseMs);
        }
    }

    private void logResult(int totalDeleted) {
        if (totalDeleted > 0) {
            log.info("Cleanup cycle: deleted {} events older than {}",
                    totalDeleted, formatDuration(maxAge));
        }
    }

    private String formatDuration(Duration d) {
        long days = d.toDays();
        long hours = d.toHours() % 24;
        long minutes = d.toMinutes() % 60;
        long seconds = d.toSeconds() % 60;
        StringBuilder sb = new StringBuilder();
        if (days > 0) sb.append(days).append("d ");
        if (hours > 0) sb.append(hours).append("h ");
        if (minutes > 0) sb.append(minutes).append("m ");
        if (seconds > 0) sb.append(seconds).append("s");
        if (!sb.isEmpty()) {
            return sb.toString().strip();
        }
        return d.toMillis() + " ms";
    }

    @Override
    public void close() {
        stop();
    }
}
