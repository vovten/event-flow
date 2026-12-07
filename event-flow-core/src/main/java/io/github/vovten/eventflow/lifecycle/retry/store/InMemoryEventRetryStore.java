package io.github.vovten.eventflow.lifecycle.retry.store;

import io.github.vovten.eventflow.retry.RetryKind;

import java.time.Instant;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory implementation of {@link EventRetryStore}.
 * <p>
 * Intended for tests and single-JVM scenarios. All mutating operations are
 * synchronized so claim/reschedule transitions are atomic.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class InMemoryEventRetryStore implements EventRetryStore {

    private final Map<RetryKey, RetryTask> tasks = new ConcurrentHashMap<>();

    @Override
    public synchronized void schedule(RetryTask task) {
        Objects.requireNonNull(task, "task must not be null");
        tasks.put(new RetryKey(task.eventId(), task.retryKind()), task);
    }

    @Override
    public synchronized boolean ensureManualRetry(UUID eventId, String service, RetryKind retryKind,
                                                  Instant nextAttemptAt) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(service, "service must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(nextAttemptAt, "nextAttemptAt must not be null");
        RetryKey key = new RetryKey(eventId, retryKind);
        RetryTask existing = tasks.get(key);
        if (existing == null) {
            tasks.put(key, RetryTask.pending(eventId, service, retryKind, 1,
                    RetryReason.HANDLER_FAILED, nextAttemptAt, null));
            return true;
        }
        if (existing.state() == RetryState.IN_PROGRESS) {
            return false;
        }
        tasks.put(key, existing.withNextAttempt(
                1, RetryReason.HANDLER_FAILED, nextAttemptAt, null, null));
        return true;
    }

    @Override
    public synchronized List<RetryTask> findDue(RetryKind retryKind, String service,
                                                Instant now, int batchSize) {
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(service, "service must not be null");
        Objects.requireNonNull(now, "now must not be null");
        if (batchSize <= 0) {
            return List.of();
        }
        return tasks.values().stream()
                .filter(task -> task.retryKind() == retryKind)
                .filter(task -> service.equals(task.service()))
                .filter(task -> task.isDue(now) || task.isClaimExpired(now))
                .sorted(Comparator.comparing(RetryTask::nextAttemptAt))
                .limit(batchSize)
                .toList();
    }

    @Override
    public synchronized boolean claim(UUID eventId, RetryKind retryKind,
                                      String owner, Instant claimedUntil) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(owner, "owner must not be null");
        Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
        Instant now = Instant.now();
        RetryKey key = new RetryKey(eventId, retryKind);
        RetryTask task = tasks.get(key);
        if (task == null || !(task.isDue(now) || task.isClaimExpired(now))) {
            return false;
        }
        tasks.put(key, task.withClaim(owner, claimedUntil));
        return true;
    }

    @Override
    public synchronized boolean claimNextAttempt(UUID eventId, RetryKind retryKind,
                                                 int expectedAttempt, int nextAttempt,
                                                 String owner, Instant now, Instant claimedUntil) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(owner, "owner must not be null");
        Objects.requireNonNull(now, "now must not be null");
        Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
        RetryKey key = new RetryKey(eventId, retryKind);
        RetryTask task = tasks.get(key);
        if (task == null || task.attempt() != expectedAttempt
                || !(task.isDue(now) || task.isClaimExpired(now))) {
            return false;
        }
        tasks.put(key, task.withClaim(nextAttempt, owner, claimedUntil));
        return true;
    }

    @Override
    public synchronized boolean renewClaim(UUID eventId, RetryKind retryKind, String owner,
                                           int attempt, Instant claimedUntil) {
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        Objects.requireNonNull(owner, "owner must not be null");
        Objects.requireNonNull(claimedUntil, "claimedUntil must not be null");
        RetryKey key = new RetryKey(eventId, retryKind);
        RetryTask task = tasks.get(key);
        if (task == null || task.state() != RetryState.IN_PROGRESS
                || task.attempt() != attempt || !owner.equals(task.claimedBy())) {
            return false;
        }
        tasks.put(key, task.withClaim(owner, claimedUntil));
        return true;
    }

    @Override
    public synchronized void reschedule(UUID eventId, RetryKind retryKind, int attempt,
                                        Instant nextAttemptAt, String errorType, String error) {
        RetryKey key = new RetryKey(eventId, retryKind);
        RetryTask task = tasks.get(key);
        if (task == null) {
            throw new NoSuchElementException("Retry task not found: " + eventId + "/" + retryKind);
        }
        tasks.put(key, task.withReschedule(attempt, nextAttemptAt, errorType, error));
    }

    @Override
    public synchronized boolean tryReschedule(RetryTask task) {
        Objects.requireNonNull(task, "task must not be null");
        RetryKey key = new RetryKey(task.eventId(), task.retryKind());
        RetryTask existing = tasks.get(key);
        if (existing == null || existing.state() == RetryState.DEAD) {
            return false;
        }
        tasks.put(key, task.withReschedule(
                task.attempt(), task.nextAttemptAt(), task.lastErrorType(), task.lastError()));
        return true;
    }

    @Override
    public synchronized void complete(UUID eventId, RetryKind retryKind) {
        tasks.remove(new RetryKey(eventId, retryKind));
    }

    @Override
    public synchronized void dead(UUID eventId, RetryKind retryKind, RetryReason reason,
                                  String errorType, String error) {
        RetryKey key = new RetryKey(eventId, retryKind);
        RetryTask task = tasks.get(key);
        if (task == null) {
            throw new NoSuchElementException("Retry task not found: " + eventId + "/" + retryKind);
        }
        tasks.put(key, task.withDead(reason, errorType, error));
    }

    @Override
    public synchronized Optional<RetryTask> find(UUID eventId, RetryKind retryKind) {
        return Optional.ofNullable(tasks.get(new RetryKey(eventId, retryKind)));
    }

    @Override
    public synchronized int deleteByEventIds(Collection<UUID> eventIds) {
        if (eventIds == null || eventIds.isEmpty()) {
            return 0;
        }
        Set<UUID> ids = Set.copyOf(eventIds);
        int before = tasks.size();
        tasks.keySet().removeIf(key -> ids.contains(key.eventId()));
        return before - tasks.size();
    }

    /**
     * Returns the number of stored rows (for tests).
     *
     * @return the row count
     */
    synchronized int size() {
        return tasks.size();
    }

    private record RetryKey(UUID eventId, RetryKind retryKind) {
    }
}
