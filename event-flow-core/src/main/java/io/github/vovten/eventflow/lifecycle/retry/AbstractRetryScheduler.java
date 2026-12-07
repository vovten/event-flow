package io.github.vovten.eventflow.lifecycle.retry;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.retry.payload.PayloadFailure;
import io.github.vovten.eventflow.lifecycle.retry.payload.RetryEventFactory;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryReason;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryState;
import io.github.vovten.eventflow.lifecycle.retry.store.RetryTask;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.transport.SendResults;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Template for the durable retry schedulers.
 * <p>
 * The base class owns the periodic cycle, the claim/lease flow and all
 * publish-result handling. Concrete schedulers only supply the retry domain,
 * the cross-domain deferral rule and the domain-specific wording.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
abstract class AbstractRetryScheduler implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AbstractRetryScheduler.class);

    private final RetrySchedulerSupport support;
    private final EventStore eventStore;
    private final EventPublisher publisher;
    private final RetrySchedulerOptions options;
    private final String schedulerThreadName;
    private final ScheduledExecutorService scheduler;

    protected AbstractRetryScheduler(RetrySchedulerSupport support,
                                     EventStore eventStore,
                                     EventPublisher publisher,
                                     RetrySchedulerOptions options,
                                     String schedulerThreadName) {
        this.support = Objects.requireNonNull(support, "support must not be null");
        this.eventStore = Objects.requireNonNull(eventStore, "eventStore must not be null");
        this.publisher = Objects.requireNonNull(publisher, "publisher must not be null");
        this.options = Objects.requireNonNull(options, "options must not be null");
        this.schedulerThreadName = Objects.requireNonNull(schedulerThreadName,
                "schedulerThreadName must not be null");
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, schedulerThreadName);
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * @return the retry domain handled by this scheduler
     */
    protected abstract RetryKind retryKind();

    /**
     * @return lower-case domain name used in log messages
     */
    protected abstract String domain();

    /**
     * @param task the retry row being processed
     * @return true when another domain currently owns the next attempt
     */
    protected abstract boolean shouldDefer(RetryTask task);

    /**
     * @return short explanation used when a retry is deferred
     */
    protected abstract String deferralDescription();

    /**
     * @return reason recorded when the ack lease expires
     */
    protected abstract RetryReason ackTimeoutReason();

    /**
     * @return description prefix for an ack timeout
     */
    protected abstract String ackTimeoutDescription();

    /**
     * @return suffix appended to the successful re-publish log line
     */
    protected abstract String successSuffix();

    /**
     * Starts periodic retry cycles.
     */
    public void start() {
        scheduler.scheduleWithFixedDelay(
                SchedulerGuard.guard(schedulerThreadName, this::retryCycle),
                options.interval().toMillis(),
                options.interval().toMillis(),
                TimeUnit.MILLISECONDS
        );
        log.info("{} retry scheduler started: interval={}, ackTimeout={}, publishTimeout={}, "
                        + "maxRetries={}, batchSize={}",
                capitalizedDomain(), options.interval(), options.ackTimeout(),
                options.publishTimeout(), options.maxRetries(), options.batchSize());
    }

    /**
     * Stops the scheduler gracefully.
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
        log.info("{} retry scheduler stopped", capitalizedDomain());
    }

    /**
     * Performs a single retry cycle.
     * <p>
     * Due pending rows are re-published. Expired in-progress rows are
     * rescheduled or dead-lettered. One failing event does not stop the cycle.
     */
    void retryCycle() {
        Instant now = Instant.now();
        List<RetryTask> due = support.findDue(retryKind(), options.service(), now, options.batchSize());
        if (due.isEmpty()) {
            log.trace("No {} retries are due", domain());
            return;
        }
        List<CompletableFuture<Void>> inFlight = new ArrayList<>(due.size());
        for (RetryTask task : due) {
            try {
                inFlight.add(process(task, now));
            } catch (RuntimeException e) {
                log.error("Failed to process {} retry for event {}", domain(), task.eventId(), e);
            }
        }
        // Publishes overlap; wait once for the batch so cycles do not pile up.
        // get() keeps the wait interruptible so stop() can still shut down.
        try {
            CompletableFuture.allOf(inFlight.toArray(CompletableFuture[]::new)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.debug("Interrupted while waiting for the {} retry batch", domain());
        } catch (ExecutionException e) {
            log.error("{} retry batch failed", capitalizedDomain(), e.getCause());
        }
    }

    /**
     * Provides the shared support object to subclass-specific deferral checks.
     *
     * @return the shared retry scheduler support
     */
    protected RetrySchedulerSupport support() {
        return support;
    }

    private CompletableFuture<Void> process(RetryTask task, Instant now) {
        if (task.state() == RetryState.IN_PROGRESS) {
            if (task.isClaimExpired(now)) {
                return handleExpiredClaim(task, now);
            }
            log.trace("{} retry for event {} is still in progress", capitalizedDomain(), task.eventId());
            return CompletableFuture.completedFuture(null);
        }
        if (task.state() == RetryState.PENDING && task.isDue(now)) {
            return deliver(task, now);
        }
        return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> deliver(RetryTask task, Instant now) {
        if (shouldDefer(task)) {
            log.debug("Deferring {} retry for event {}: {}",
                    domain(), task.eventId(), deferralDescription());
            return CompletableFuture.completedFuture(null);
        }
        int nextAttempt = task.attempt() + 1;
        if (isBudgetExhausted(nextAttempt)) {
            support.deadLetter(task, RetryReason.CAP_EXCEEDED, domain() + " retry budget exhausted");
            return CompletableFuture.completedFuture(null);
        }
        if (!support.claimNextAttempt(task, nextAttempt, now, options.publishTimeout())) {
            log.debug("{} retry for event {} was already claimed", capitalizedDomain(), task.eventId());
            return CompletableFuture.completedFuture(null);
        }
        Optional<StoredEvent> stored = eventStore.findById(task.eventId());
        if (stored.isEmpty()) {
            support.markDeadWithoutEvent(task, "stored event not found");
            return CompletableFuture.completedFuture(null);
        }
        return publish(task, stored.get(), nextAttempt);
    }

    private CompletableFuture<Void> publish(RetryTask task, StoredEvent stored, int attempt) {
        Optional<Event> event = createRetryEvent(task, stored, attempt);
        if (event.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return submit(task, event.get(), attempt);
    }

    private Optional<Event> createRetryEvent(RetryTask task, StoredEvent stored, int attempt) {
        try {
            return Optional.of(RetryEventFactory.forRetry(stored, retryKind(), attempt));
        } catch (RuntimeException | LinkageError e) {
            handleUnreadablePayload(task, attempt, e);
            return Optional.empty();
        }
    }

    private void handleUnreadablePayload(RetryTask task, int attempt, Throwable error) {
        String details = PayloadFailure.describe(error);
        if (PayloadFailure.isTransient(error)
                && attempt <= options.payloadRetryThreshold()
                && !isBudgetExhausted(attempt + 1)) {
            log.warn("Transient payload failure for {} retry of event {} (attempt {}); retrying: {}",
                    domain(), task.eventId(), attempt, details);
            scheduleNextAttempt(task, attempt, Instant.now(), RetryReason.PAYLOAD_UNREADABLE,
                    error.getClass().getName(), details);
            return;
        }
        log.error("Unreadable payload for {} retry of event {} (attempt {}); dead-lettering: {}",
                domain(), task.eventId(), attempt, details);
        support.deadLetter(task, RetryReason.PAYLOAD_UNREADABLE, details);
    }

    private CompletableFuture<Void> submit(RetryTask task, Event event, int attempt) {
        CompletableFuture<SendResults> published;
        try {
            published = publisher.publish(event);
        } catch (RuntimeException e) {
            handlePublishError(task, attempt, e);
            return CompletableFuture.completedFuture(null);
        }
        return published.handle((results, error) -> {
            if (error != null) {
                handlePublishError(task, attempt, unwrapCompletion(error));
            } else if (results == null || results.isAllFailure()) {
                handleFailedResults(task, attempt, results);
            } else {
                renewClaimForAckWait(task, attempt);
                log.info("Re-published {} retry for event {} (attempt {}/{}){}",
                        domain(), task.eventId(), attempt, maxAttempts(), successSuffix());
            }
            return null;
        });
    }

    /**
     * Switches the claim lease from the publish budget to the acknowledgment
     * timeout after a successful re-publish.
     *
     * @param task    the claimed row
     * @param attempt attempt number that was just published
     */
    private void renewClaimForAckWait(RetryTask task, int attempt) {
        if (!support.renewClaim(task, attempt, Instant.now(), options.ackTimeout())) {
            log.debug("Could not renew {} retry claim for event {}; "
                            + "the publish-budget lease remains in effect",
                    domain(), task.eventId());
        }
    }

    private void handlePublishError(RetryTask task, int attempt, Throwable error) {
        handlePublishFailure(task, attempt, error.getClass().getName(), errorDetails(error));
    }

    private void handleFailedResults(RetryTask task, int attempt, SendResults results) {
        String failure = results == null ? "null publish result" : results.getSummary();
        handlePublishFailure(task, attempt, null, failure);
    }

    private void handlePublishFailure(RetryTask task, int attempt, String errorType, String error) {
        log.warn("{} retry publish failed for event {} (attempt {}): {}",
                capitalizedDomain(), task.eventId(), attempt, error);
        scheduleNextAttempt(task, attempt, Instant.now(), RetryReason.PUBLISH_FAILED, errorType, error);
    }

    private static Throwable unwrapCompletion(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }

    private CompletableFuture<Void> handleExpiredClaim(RetryTask task, Instant now) {
        if (!support.claim(task, now, options.publishTimeout())) {
            log.debug("Expired {} retry for event {} was claimed by another instance",
                    domain(), task.eventId());
            return CompletableFuture.completedFuture(null);
        }
        log.warn("{} ack timeout for event {} (attempt {}/{})",
                capitalizedDomain(), task.eventId(), task.attempt(), maxAttempts());
        scheduleNextAttempt(task, task.attempt(), now, ackTimeoutReason(), null,
                ackTimeoutDescription() + " " + options.ackTimeout());
        return CompletableFuture.completedFuture(null);
    }

    private void scheduleNextAttempt(RetryTask task, int performedAttempt, Instant now,
                                     RetryReason reason, String errorType, String error) {
        int nextAttempt = performedAttempt + 1;
        if (isBudgetExhausted(nextAttempt)) {
            support.deadLetter(task, RetryReason.CAP_EXCEEDED, error);
            return;
        }
        Duration delay = RetrySchedulerSupport.withJitter(
                options.backoff(performedAttempt), options.jitter());
        support.reschedule(task, nextAttempt, reason, now.plus(delay), errorType, error);
        log.debug("Scheduled {} retry for event {}: attempt {}/{}, reason={}, delay={}",
                domain(), task.eventId(), nextAttempt, maxAttempts(), reason, delay);
    }

    private boolean isBudgetExhausted(int attempt) {
        return attempt > maxAttempts();
    }

    private int maxAttempts() {
        return options.maxRetries() + 1;
    }

    private String capitalizedDomain() {
        String domain = domain();
        return Character.toUpperCase(domain.charAt(0)) + domain.substring(1);
    }

    private static String errorDetails(Throwable error) {
        return error.getMessage() != null ? error.getMessage() : error.getClass().getName();
    }

    @Override
    public void close() {
        stop();
    }
}
