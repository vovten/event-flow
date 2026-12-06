package io.github.vovten.eventflow.dispatcher;

import io.github.vovten.eventflow.EventHandler;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.retry.FailureKind;
import io.github.vovten.eventflow.retry.policy.ResolvedRetryPolicy;
import io.github.vovten.eventflow.retry.local.RetryDelayScheduler;
import io.github.vovten.eventflow.retry.RetryMetadata;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;
import io.github.vovten.eventflow.transport.InTransport;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.stream.Collectors.joining;

/**
 * Unified event dispatcher that listens to events from multiple transport sources.
 * <p>
 * This dispatcher can listen to multiple
 * {@link InTransport} instances simultaneously, delivering events from all
 * sources to the registered handlers.
 * <p>
 * <b>Key features:</b>
 * <ul>
 *   <li>Single dispatcher implementation for all transport types</li>
 *   <li>Support for multiple transports (local-queue, Kafka, etc.)</li>
 *   <li>Thread-safe event delivery to handlers</li>
 *   <li>External handler registry injection</li>
 *   <li>Support for decorator pattern via external dispatch consumer injection</li>
 *   <li>Backpressure support via concurrency semaphore (for virtual threads)
 *       or CallerRunsPolicy (for platform thread pools)</li>
 *   <li>Asynchronous local processing retry per handler</li>
 * </ul>
 * <p>
 * <b>Backpressure behavior:</b>
 * <ul>
 *   <li><b>With platform threads + CallerRunsPolicy:</b> When the executor thread pool
 *       is saturated, the transport consumer thread executes the handler directly.
 *       This naturally slows down event polling from transports.</li>
 *   <li><b>With virtual threads + Semaphore:</b> A concurrency semaphore limits the
 *       number of concurrent handler executions. For transport-initiated dispatches
 *       ({@code dispatch(event, DispatchOrigin.TRANSPORT)}) the permit is acquired
 *       <i>before</i> the handler task is submitted, so an exhausted limit blocks the
 *       transport poll loop itself — the backpressure reaches the event source instead
 *       of piling up parked tasks. Framework-internal re-publications (retry
 *       schedulers, outbox/transactional after-commit hooks) and retry attempts keep
 *       the permit acquisition inside the submitted task: their volume is bounded by
 *       their own schedules, and blocking them would stall recovery. Plain
 *       {@code dispatch(event)} calls are treated as internal.</li>
 * </ul>
 * <p>
 * <b>Overload policy</b> ({@link DispatcherOverloadPolicy}) decides what an exhausted
 * limit means for a transport dispatch: {@code BLOCK} (default) waits on the poll
 * thread (real backpressure, zero loss — recommended for LocalQueue);
 * {@code REJECT} never blocks the poll loop — the dispatch fails immediately with an
 * {@code OVERLOAD} marker. The durable handoff of a rejected event requires lifecycle
 * tracking <b>and</b> a managed-lifecycle event — only managed events produce the
 * failure acks that create durable retry rows; other events fall back to the
 * transport failure policy.
 * <p>
 * <b>Re-entrancy caveat for {@code BLOCK}:</b> a handler that synchronously
 * publishes a nested event waits for a permit while holding its own one. With
 * {@code concurrency-limit = N} and N mutually-waiting handlers this deadlocks
 * (a semaphore wait — virtual threads do not save you here). Do not publish
 * synchronously from handlers under a tight limit, or size the limit above the
 * nesting depth.
 * <p>
 * <b>Interaction with transports:</b>
 * <ul>
 *   <li><b>LocalQueue:</b> a blocked consume loop stops draining the queue; once it
 *       fills to capacity the publisher's send fails with queue-full — the backpressure
 *       chain reaches the producer. BLOCK is the natural policy here (the consume
 *       loop is a cheap virtual thread).</li>
 *   <li><b>Kafka:</b> the transport's own pause contour (per-partition in-flight and
 *       buffer caps) is the first inflow guard; the dispatcher limit is the second,
 *       protecting downstream systems. A BLOCK-stalled poll loop is NOT bounded by
 *       the pause mechanism and risks {@code max.poll.interval.ms} → rebalance —
 *       therefore REJECT is recommended for Kafka, with
 *       {@code concurrency-limit ≥ max.poll.records × handlers}.</li>
 * </ul>
 * The overload policy is dispatcher-wide: with mixed transports (e.g. Kafka +
 * LocalQueue) prefer REJECT plus lifecycle tracking with managed-lifecycle events —
 * it protects the Kafka poll loop and keeps LocalQueue events lossless via the
 * durable retry.
 * <p>
 * <b>Fairness:</b> the semaphore is non-fair. With multiple transports and an
 * exhausted limit one transport may starve another; {@code Semaphore(fair=true)}
 * would be a separate decision if starvation is ever observed in practice.
 * <p>
 * <b>{@code CallerRunsPolicy} caveat for ack-on-completion transports:</b> running
 * the handler on the transport's poll thread also blocks that thread's poll loop.
 * With Kafka this can exceed {@code max.poll.interval.ms} (5 minutes by default),
 * causing a rebalance, concurrent re-processing and further rebalances. For
 * transports that commit an offset only after the dispatch future completes,
 * prefer virtual threads with a {@link java.util.concurrent.Semaphore} concurrency
 * limit over {@code CallerRunsPolicy}. If {@code CallerRunsPolicy} is used, ensure
 * {@code max.poll.interval.ms} exceeds the worst-case dispatch time; the dispatch
 * future completes only after all local retries, so the handler budget must include
 * their backoff.
 * <p>
 * <b>Architecture:</b>
 * <pre>{@code
 * DispatcherTransport(s) → [IdempotentEventDispatcher] → UnifiedEventDispatcher → EventHandler(s)
 *      ↓ Kafka
 *      ↓ Local-Queue
 *      ↓ Custom...
 * }</pre>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class UnifiedEventDispatcher implements EventDispatcher {

    private static final Logger log = LoggerFactory.getLogger(UnifiedEventDispatcher.class);

    /**
     * Default absolute cap for local attempts, regardless of the policy value.
     */
    private static final int DEFAULT_LOCAL_RETRY_CAP = 10;

    /**
     * Retry hint carried by an OVERLOAD failure (REJECT policy): a short delay
     * before the durable retry picks the event up.
     */
    static final long OVERLOAD_RETRY_AFTER_MS = 100L;

    private final List<InTransport> transports;
    private final ExecutorService executorService;
    private final EventHandlerRegistry handlerRegistry;

    /**
     * Limits concurrent handler executions to prevent overwhelming downstream systems.
     * Null means unlimited (use with platform threads + CallerRunsPolicy).
     * Critical for virtual threads where executor never rejects tasks.
     */
    private final Semaphore concurrencySemaphore;

    /**
     * What to do with a transport dispatch when the limit is exhausted:
     * block the poll loop (default) or reject immediately.
     */
    private final DispatcherOverloadPolicy overloadPolicy;

    /**
     * Non-blocking scheduler used between local retry attempts.
     */
    private final RetryDelayScheduler retryDelayScheduler;

    /**
     * Absolute cap for local attempts, independent of listener policy.
     */
    private final int localRetryCap;

    /**
     * Fallback policy for handlers that do not expose one.
     */
    private final ResolvedRetryPolicy defaultRetryPolicy = ResolvedRetryPolicy.defaults();

    private final AtomicBoolean started = new AtomicBoolean(false);

    /**
     * Create unified dispatcher with custom handler registry.
     * <p>
     * <b>Resource ownership:</b> This dispatcher does NOT close the provided
     * {@code executorService}. The caller is responsible for shutting down the executor
     * when it is no longer needed. This follows the standard dependency injection principle
     * where the component that creates a resource is responsible for its lifecycle.
     *
     * @param executorService executor service for async handler execution (NOT closed by dispatcher)
     * @param handlerRegistry custom handler registry
     * @param transports      list of transports to listen to
     */
    public UnifiedEventDispatcher(ExecutorService executorService,
                                  EventHandlerRegistry handlerRegistry,
                                  List<InTransport> transports) {
        this(executorService, handlerRegistry, transports, null,
                RetryDelayScheduler.defaultScheduler(), DEFAULT_LOCAL_RETRY_CAP,
                DispatcherOverloadPolicy.BLOCK);
    }

    /**
     * Create unified dispatcher with concurrency limiting for backpressure support.
     *
     * @param executorService      executor service for async handler execution (NOT closed by dispatcher)
     * @param handlerRegistry      custom handler registry
     * @param transports           list of transports to listen to
     * @param concurrencySemaphore semaphore for limiting concurrent handler executions (null = unlimited)
     */
    public UnifiedEventDispatcher(ExecutorService executorService,
                                  EventHandlerRegistry handlerRegistry,
                                  List<InTransport> transports,
                                  Semaphore concurrencySemaphore) {
        this(executorService, handlerRegistry, transports, concurrencySemaphore,
                RetryDelayScheduler.defaultScheduler(), DEFAULT_LOCAL_RETRY_CAP,
                DispatcherOverloadPolicy.BLOCK);
    }

    /**
     * Create unified dispatcher with a custom retry delay scheduler.
     *
     * @param executorService      executor service for async handler execution (NOT closed by dispatcher)
     * @param handlerRegistry      custom handler registry
     * @param transports           list of transports to listen to
     * @param concurrencySemaphore semaphore for limiting concurrent handler executions (null = unlimited)
     * @param retryDelayScheduler  non-blocking delay scheduler for local retries
     */
    public UnifiedEventDispatcher(ExecutorService executorService,
                                  EventHandlerRegistry handlerRegistry,
                                  List<InTransport> transports,
                                  Semaphore concurrencySemaphore,
                                  RetryDelayScheduler retryDelayScheduler) {
        this(executorService, handlerRegistry, transports, concurrencySemaphore,
                retryDelayScheduler, DEFAULT_LOCAL_RETRY_CAP, DispatcherOverloadPolicy.BLOCK);
    }

    /**
     * Create unified dispatcher with full local retry configuration.
     *
     * @param executorService      executor service for async handler execution (NOT closed by dispatcher)
     * @param handlerRegistry      custom handler registry
     * @param transports           list of transports to listen to
     * @param concurrencySemaphore semaphore for limiting concurrent handler executions (null = unlimited)
     * @param retryDelayScheduler  non-blocking delay scheduler for local retries
     * @param localRetryCap        absolute cap for local attempts (must be positive)
     */
    public UnifiedEventDispatcher(ExecutorService executorService,
                                  EventHandlerRegistry handlerRegistry,
                                  List<InTransport> transports,
                                  Semaphore concurrencySemaphore,
                                  RetryDelayScheduler retryDelayScheduler,
                                  int localRetryCap) {
        this(executorService, handlerRegistry, transports, concurrencySemaphore,
                retryDelayScheduler, localRetryCap, DispatcherOverloadPolicy.BLOCK);
    }

    /**
     * Create unified dispatcher with full local retry and overload configuration.
     *
     * @param executorService      executor service for async handler execution (NOT closed by dispatcher)
     * @param handlerRegistry      custom handler registry
     * @param transports           list of transports to listen to
     * @param concurrencySemaphore semaphore for limiting concurrent handler executions (null = unlimited)
     * @param retryDelayScheduler  non-blocking delay scheduler for local retries
     * @param localRetryCap        absolute cap for local attempts (must be positive)
     * @param overloadPolicy       behavior on an exhausted limit for transport dispatches
     */
    public UnifiedEventDispatcher(ExecutorService executorService,
                                  EventHandlerRegistry handlerRegistry,
                                  List<InTransport> transports,
                                  Semaphore concurrencySemaphore,
                                  RetryDelayScheduler retryDelayScheduler,
                                  int localRetryCap,
                                  DispatcherOverloadPolicy overloadPolicy) {
        if (localRetryCap <= 0) {
            throw new IllegalArgumentException("localRetryCap must be positive");
        }
        this.transports = List.copyOf(transports);
        this.executorService = executorService;
        this.handlerRegistry = handlerRegistry;
        this.concurrencySemaphore = concurrencySemaphore;
        this.overloadPolicy = overloadPolicy != null ? overloadPolicy : DispatcherOverloadPolicy.BLOCK;
        this.retryDelayScheduler = retryDelayScheduler;
        this.localRetryCap = localRetryCap;
    }

    @Override
    public void start(AsyncEventConsumer dispatchConsumer) {
        if (started.compareAndSet(false, true)) {
            for (InTransport transport : transports) {
                transport.start(dispatchConsumer);
            }
            log.info(buildDispatcherStartedMsg());
        } else {
            log.warn("UnifiedEventDispatcher is already started");
        }
    }

    @Override
    public void stop() {
        if (started.compareAndSet(true, false)) {
            log.info("Stopping UnifiedEventDispatcher...");
            for (InTransport transport : transports) {
                tryStop(transport);
            }
            log.info("UnifiedEventDispatcher stopped");
        }
    }

    @Override
    public CompletableFuture<HandlerResults> dispatch(Event event) {
        return dispatch(event, DispatchOrigin.INTERNAL);
    }

    @Override
    public CompletableFuture<HandlerResults> dispatch(Event event, DispatchOrigin origin) {
        List<EventHandler> handlers = handlerRegistry.getHandlers(event);
        if (handlers.isEmpty()) {
            log.debug("No handlers found for event: {}", event);
            return CompletableFuture.completedFuture(HandlerResults.empty());
        }

        int attempt = RetryMetadata.attempt(event);
        List<CompletableFuture<HandlerResult>> futures = new ArrayList<>();

        for (EventHandler handler : handlers) {
            try {
                futures.add(executeHandlerWithRetry(handler, event, attempt, origin));
            } catch (Exception e) {
                log.warn("Failed to submit handler {}: {}", handler.name(), e.getMessage());
                futures.add(CompletableFuture.completedFuture(
                        HandlerResult.failure(handler.name(), e)));
            }
        }

        CompletableFuture<Void> allFutures = CompletableFuture
                .allOf(futures.toArray(CompletableFuture[]::new));

        return allFutures.thenApply(v ->
                HandlerResults.of(futures.stream()
                        .map(CompletableFuture::join)
                        .toList()));
    }

    @Override
    public long maxProcessingMs(Event event) {
        long maximum = 0L;
        for (EventHandler handler : handlerRegistry.getHandlers(event)) {
            ResolvedRetryPolicy policy = resolvePolicy(handler);
            long localBudget = policy.maxLocalProcessingMs(localRetryCap - 1).toMillis();
            maximum = Math.max(maximum, localBudget);
        }
        return maximum;
    }

    private CompletableFuture<HandlerResult> executeHandlerWithRetry(EventHandler handler, Event event,
                                                                     int attempt, DispatchOrigin origin) {
        ResolvedRetryPolicy policy = resolvePolicy(handler);
        return invokeFirstAttempt(handler, event, origin)
                .thenCompose(outcome -> {
                    if (outcome.success()) {
                        return CompletableFuture.completedFuture(
                                HandlerResult.success(handler.name(), attempt));
                    }
                    return classifyOverloadAndFailures(handler, event, attempt, policy, outcome.error());
                });
    }

    /**
     * Routes overload-class failures to terminal results that bypass the
     * handler's retry budget: a REJECT-policy refusal and an executor
     * rejection both mean "the system is saturated" — retrying locally would
     * amplify the overload. With lifecycle tracking both carry
     * {@code retryable=true} so the event is handed over to the durable retry.
     *
     * @param handler the handler that failed
     * @param event   the event being dispatched
     * @param attempt the attempt number that just failed
     * @param policy  the effective retry policy
     * @param error   the failure cause
     * @return future completing with the classified handler result
     */
    private CompletableFuture<HandlerResult> classifyOverloadAndFailures(EventHandler handler, Event event,
                                                                         int attempt,
                                                                         ResolvedRetryPolicy policy,
                                                                         Throwable error) {
        if (error instanceof DispatcherOverloadException) {
            return CompletableFuture.completedFuture(failure(handler, error, attempt, policy,
                    FailureKind.OVERLOAD, true, OVERLOAD_RETRY_AFTER_MS));
        }
        if (error instanceof RejectedExecutionException) {
            return CompletableFuture.completedFuture(failure(handler, error, attempt, policy,
                    FailureKind.EXECUTOR_REJECTED, true, policy.backoff(attempt).toMillis()));
        }
        return handleFailure(handler, event, attempt, policy, error);
    }

    /**
     * First attempt of a handler. Only a transport-initiated dispatch pays for
     * waiting: the permit is acquired on the calling (poll) thread before the
     * task exists, which is what pushes the backpressure to the event source.
     * With the REJECT policy the poll loop is never blocked: an exhausted limit
     * immediately fails the dispatch with an OVERLOAD marker. Internal
     * re-publications and retry attempts acquire inside the task — their
     * threads must never block, regardless of the policy.
     *
     * @param handler the handler to invoke
     * @param event   the event being dispatched
     * @param origin  the source of the dispatch call
     * @return future completing with the outcome of the first attempt
     */
    private CompletableFuture<AttemptOutcome> invokeFirstAttempt(EventHandler handler, Event event,
                                                                 DispatchOrigin origin) {
        if (concurrencySemaphore == null || origin == DispatchOrigin.INTERNAL) {
            return invokeOnce(handler, event);
        }
        if (overloadPolicy == DispatcherOverloadPolicy.REJECT) {
            if (!concurrencySemaphore.tryAcquire()) {
                return CompletableFuture.completedFuture(
                        AttemptOutcome.failed(new DispatcherOverloadException()));
            }
            return submitHandlerWithinPermit(handler, event);
        }
        try {
            concurrencySemaphore.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CompletableFuture.completedFuture(AttemptOutcome.failed(e));
        }
        return submitHandlerWithinPermit(handler, event);
    }

    /**
     * Submits the handler task while the calling thread already holds the
     * permit; the permit is released by the task itself. If the executor
     * rejects the submission, the permit is returned immediately.
     *
     * @param handler the handler to invoke
     * @param event   the event being dispatched
     * @return future completing with the outcome of the handler invocation
     */
    private CompletableFuture<AttemptOutcome> submitHandlerWithinPermit(EventHandler handler, Event event) {
        try {
            return CompletableFuture.supplyAsync(
                    () -> runHandlerWithinPermit(handler, event), executorService);
        } catch (RejectedExecutionException e) {
            log.warn("Failed to submit handler {}: executor rejected task", handler.name(), e);
            concurrencySemaphore.release();
            return CompletableFuture.completedFuture(AttemptOutcome.failed(e));
        }
    }

    /**
     * Runs the handler on an executor thread while this task owns the permit.
     *
     * @param handler the handler to invoke
     * @param event   the event being dispatched
     * @return the outcome of the handler invocation
     */
    private AttemptOutcome runHandlerWithinPermit(EventHandler handler, Event event) {
        try {
            handler.onEvent(event);
            return AttemptOutcome.succeeded();
        } catch (Exception e) {
            return AttemptOutcome.failed(e);
        } finally {
            concurrencySemaphore.release();
        }
    }

    private CompletableFuture<AttemptOutcome> invokeOnce(EventHandler handler, Event event) {
        try {
            return CompletableFuture.supplyAsync(() -> invokeHandler(handler, event), executorService);
        } catch (RejectedExecutionException e) {
            log.warn("Failed to submit handler {}: executor rejected task", handler.name(), e);
            return CompletableFuture.completedFuture(AttemptOutcome.failed(e));
        }
    }

    private AttemptOutcome invokeHandler(EventHandler handler, Event event) {
        boolean acquired = false;
        if (concurrencySemaphore != null) {
            try {
                concurrencySemaphore.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return AttemptOutcome.failed(e);
            }
            acquired = true;
        }
        try {
            handler.onEvent(event);
            return AttemptOutcome.succeeded();
        } catch (Exception e) {
            return AttemptOutcome.failed(e);
        } finally {
            if (acquired) {
                concurrencySemaphore.release();
            }
        }
    }

    private CompletableFuture<HandlerResult> handleFailure(EventHandler handler, Event event, int attempt,
                                                           ResolvedRetryPolicy policy, Throwable error) {
        if (error instanceof InterruptedException) {
            return CompletableFuture.completedFuture(failure(
                    handler, error, attempt, policy, FailureKind.TRANSIENT_EXHAUSTED, true, 0L));
        }
        if (!policy.matches(error)) {
            log.error("Handler {} failed permanently for event {} on attempt {}: {}",
                    handler.name(), event.type().getSimpleName(), attempt, errorDetails(error));
            return CompletableFuture.completedFuture(failure(
                    handler, error, attempt, policy, FailureKind.PERMANENT, false, 0L));
        }
        if (!policy.hasMoreAttempts(attempt)) {
            log.error("Handler {} exhausted the retry budget for event {} on attempt {}",
                    handler.name(), event.type().getSimpleName(), attempt);
            return CompletableFuture.completedFuture(failure(
                    handler, error, attempt, policy, FailureKind.TRANSIENT_EXHAUSTED, false, 0L));
        }
        if (policy.isLocalRetryAllowed(attempt) && attempt < localRetryCap) {
            Duration delay = policy.backoff(attempt);
            log.debug("Handler {} failed on attempt {}/{} for event {}; retrying in {}ms",
                    handler.name(), attempt, policy.totalRetries(), event.type().getSimpleName(),
                    delay.toMillis());
            return retryDelayScheduler.delay(delay)
                    .thenCompose(ignored ->
                            executeHandlerWithRetry(handler, event, attempt + 1, DispatchOrigin.INTERNAL));
        }
        long retryAfterMs = policy.backoff(attempt).toMillis();
        log.debug("Handler {} failed on attempt {} for event {}; handing off to durable retry after {}ms",
                handler.name(), attempt, event.type().getSimpleName(), retryAfterMs);
        return CompletableFuture.completedFuture(failure(
                handler, error, attempt, policy, FailureKind.TRANSIENT_EXHAUSTED, true, retryAfterMs));
    }

    private HandlerResult failure(EventHandler handler, Throwable error, int attempt,
                                  ResolvedRetryPolicy policy, FailureKind kind,
                                  boolean retryable, long retryAfterMs) {
        return HandlerResult.failure(handler.name(), error, errorDetails(error),
                kind, retryable, attempt, policy.name(), retryAfterMs);
    }

    private ResolvedRetryPolicy resolvePolicy(EventHandler handler) {
        ResolvedRetryPolicy policy = handlerRegistry.retryPolicyFor(handler);
        return policy != null ? policy : defaultRetryPolicy;
    }

    private static String errorDetails(Throwable error) {
        return error != null ? ExceptionUtils.getRootCauseMessage(error) : null;
    }

    @Override
    public void register(Object handler) {
        if (!isRegistered(handler)) {
            handlerRegistry.register(handler);
        }
    }

    @Override
    public boolean isRegistered(Object handler) {
        return handlerRegistry.isRegistered(handler);
    }

    private void tryStop(InTransport transport) {
        try {
            transport.stop();
        } catch (Exception e) {
            log.warn("Error stopping transport {}", transport.name(), e);
        }
    }

    private String buildDispatcherStartedMsg() {
        String msg = "EventDispatcher started with %s transport(s): %s";
        String names = transports.stream().map(InTransport::name).collect(joining(","));
        return String.format(msg, transports.size(), names);
    }

    private record AttemptOutcome(boolean success, Throwable error) {

        private static AttemptOutcome succeeded() {
            return new AttemptOutcome(true, null);
        }

        private static AttemptOutcome failed(Throwable error) {
            return new AttemptOutcome(false, error);
        }
    }
}
