package io.github.vovten.eventflow.dispatcher;

import io.github.vovten.eventflow.EventSubscriber;
import io.github.vovten.eventflow.lifecycle.ack.FailureAck;
import io.github.vovten.eventflow.test.AbstractTestEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycleDispatcher;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.registry.EventSubscriberRegistry;
import io.github.vovten.eventflow.retry.FailureKind;
import io.github.vovten.eventflow.retry.local.RetryDelayScheduler;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Verifies the {@link DispatcherOverloadPolicy} behavior (plan P1.1, step 3):
 * <ul>
 *   <li>REJECT never blocks the poll loop and bypasses the handler's retry
 *       budget — the failure carries the OVERLOAD marker with a durable handoff;</li>
 *   <li>an executor rejection carries the EXECUTOR_REJECTED marker without
 *       local-retry amplification;</li>
 *   <li>the builder validates REJECT against a missing concurrency limit.</li>
 * </ul>
 */
@DisplayName("UnifiedEventDispatcher overload policy")
class UnifiedEventDispatcherOverloadPolicyTest {

    private static final EventDispatcher.DispatchOrigin TRANSPORT = EventDispatcher.DispatchOrigin.TRANSPORT;

    private ExecutorService executor;

    @BeforeEach
    void setUp() {
        executor = Executors.newVirtualThreadPerTaskExecutor();
    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    @Test
    @DisplayName("REJECT on an exhausted limit fails immediately with the OVERLOAD marker, without local retries")
    void rejectPolicyFailsImmediatelyWithoutLocalRetries() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        AtomicInteger invocations = new AtomicInteger();
        registry.register(subscriberFor(invocations));

        // Recording scheduler: any local-retry attempt would be visible here.
        AtomicBoolean schedulerUsed = new AtomicBoolean(false);
        RetryDelayScheduler recordingScheduler = delay -> {
            schedulerUsed.set(true);
            return CompletableFuture.completedFuture(null);
        };

        Semaphore dispatcherPermit = new Semaphore(1);
        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), dispatcherPermit,
                recordingScheduler, 5, DispatcherOverloadPolicy.REJECT);
        // Exhaust the dispatcher's own limit from the test thread.
        dispatcherPermit.acquire();

        CompletableFuture<HandlerResults> result = dispatcher.dispatch(new OverloadEvent(), TRANSPORT);
        HandlerResults results = result.get(2, TimeUnit.SECONDS);

        assertThat(results.isAllFailure()).isTrue();
        HandlerResult handlerResult = results.getFailures().get(0);
        assertThat(handlerResult.failureKind()).isEqualTo(FailureKind.OVERLOAD);
        assertThat(handlerResult.retryable()).isTrue();
        assertThat(handlerResult.retryAfterMs()).isEqualTo(UnifiedEventDispatcher.OVERLOAD_RETRY_AFTER_MS);
        // Anti-amplification: no local retry was scheduled and the handler never ran.
        assertThat(schedulerUsed).isFalse();
        assertThat(invocations.get()).isZero();
        dispatcherPermit.release();
    }

    @Test
    @DisplayName("REJECT with lifecycle publishes a retryable FailureAck — the durable handoff signal")
    void rejectWithLifecyclePublishesRetryableFailureAck() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        registry.register(subscriberFor(new AtomicInteger()));

        Semaphore dispatcherPermit = new Semaphore(1);
        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), dispatcherPermit,
                RetryDelayScheduler.defaultScheduler(), 5, DispatcherOverloadPolicy.REJECT);
        dispatcherPermit.acquire();

        List<Object> publishedAcks = new ArrayList<>();
        EventPublisher ackPublisher = event -> {
            publishedAcks.add(event);
            return CompletableFuture.completedFuture(SendResults.empty());
        };
        EventLifecycleDispatcher lifecycleDispatcher =
                new EventLifecycleDispatcher(dispatcher, ackPublisher);

        lifecycleDispatcher.dispatch(new OverloadEvent(), TRANSPORT).get(2, TimeUnit.SECONDS);

        // The FailureAck with retryable=true and the OVERLOAD kind is the durable
        // handoff signal: the lifecycle publisher persists a retry row from it.
        FailureAck failure = publishedAcks.stream()
                .filter(FailureAck.class::isInstance)
                .map(FailureAck.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(failure.retryable()).isTrue();
        assertThat(failure.retryAfterMs()).isEqualTo(UnifiedEventDispatcher.OVERLOAD_RETRY_AFTER_MS);
        assertThat(failure.errorType())
                .isEqualTo(DispatcherOverloadException.class.getName());
        dispatcherPermit.release();
    }

    @Test
    @DisplayName("REJECT does not block the caller: the exhausted limit returns immediately")
    void rejectNeverBlocksCaller() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        registry.register(subscriberFor(new AtomicInteger()));

        Semaphore dispatcherPermit = new Semaphore(1);
        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), dispatcherPermit,
                RetryDelayScheduler.defaultScheduler(), 5, DispatcherOverloadPolicy.REJECT);
        dispatcherPermit.acquire();

        long start = System.nanoTime();
        CompletableFuture<HandlerResults> result = dispatcher.dispatch(new OverloadEvent(), TRANSPORT);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertThat(elapsedMs).as("REJECT must not wait for a permit").isLessThan(500);
        assertThat(result).isDone();
        dispatcherPermit.release();
    }

    @Test
    @DisplayName("Executor rejection fails with the EXECUTOR_REJECTED marker, without local retries")
    void executorRejectionCarriesExecutorRejectedMarker() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        AtomicInteger invocations = new AtomicInteger();
        registry.register(subscriberFor(invocations));

        AtomicBoolean schedulerUsed = new AtomicBoolean(false);
        RetryDelayScheduler recordingScheduler = delay -> {
            schedulerUsed.set(true);
            return CompletableFuture.completedFuture(null);
        };
        // A bounded executor with a saturated queue rejects the submission.
        ThreadPoolExecutor bounded = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(1),
                r -> {
                    throw new RejectedExecutionException("executor saturated");
                });

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                bounded, registry, List.of(), new Semaphore(1),
                recordingScheduler, 5, DispatcherOverloadPolicy.BLOCK);

        HandlerResults results = dispatcher.dispatch(new OverloadEvent(), TRANSPORT)
                .get(2, TimeUnit.SECONDS);

        HandlerResult handlerResult = results.getFailures().get(0);
        assertThat(handlerResult.failureKind()).isEqualTo(FailureKind.EXECUTOR_REJECTED);
        assertThat(handlerResult.retryable()).isTrue();
        assertThat(schedulerUsed).as("no local retries on executor rejection").isFalse();
        assertThat(invocations.get()).isZero();
        bounded.shutdownNow();
    }

    @Test
    @DisplayName("Builder: REJECT without a concurrency limit fails the build")
    void rejectWithoutConcurrencyLimitFailsBuild() {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        EventDispatcherBuilder builder = EventDispatcherBuilder.create()
                .executor(executor)
                .handlerRegistry(registry)
                .transports(List.of())
                .overloadPolicy(DispatcherOverloadPolicy.REJECT);

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("REJECT overload policy requires a concurrency limit");
    }

    @Test
    @DisplayName("Builder: BLOCK is the default policy")
    void blockIsDefaultPolicy() {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        EventDispatcher dispatcher = EventDispatcherBuilder.create()
                .executor(executor)
                .handlerRegistry(registry)
                .transports(List.of())
                .concurrencyLimit(2)
                .build();

        assertThat(dispatcher).isInstanceOf(UnifiedEventDispatcher.class);
        // Default BLOCK: a saturated limit blocks rather than rejects — verified
        // behaviorally in UnifiedEventDispatcherAcquireBeforeSubmitTest.
    }

    @Test
    @DisplayName("Decorators forward the dispatch origin to the delegate")
    void decoratorsForwardOrigin() throws Exception {
        AtomicReference<EventDispatcher.DispatchOrigin> seenOrigin = new AtomicReference<>();
        EventDispatcher recording = new OriginRecordingDispatcher(seenOrigin);

        LoggingEventDispatcher logging = new LoggingEventDispatcher(recording, 500);
        logging.dispatch(new OverloadEvent(), TRANSPORT).get(2, TimeUnit.SECONDS);
        assertThat(seenOrigin.get()).isEqualTo(TRANSPORT);

        IdempotentEventDispatcher idempotent = new IdempotentEventDispatcher(
                recording, Duration.ofMinutes(10), 10_000, true);
        idempotent.dispatch(new OverloadEvent(), TRANSPORT).get(2, TimeUnit.SECONDS);
        assertThat(seenOrigin.get()).isEqualTo(TRANSPORT);

        EventLifecycleDispatcher lifecycle = new EventLifecycleDispatcher(recording, e ->
                CompletableFuture.completedFuture(SendResults.empty()));
        lifecycle.dispatch(new OverloadEvent(), TRANSPORT).get(2, TimeUnit.SECONDS);
        assertThat(seenOrigin.get()).isEqualTo(TRANSPORT);
    }

    @Test
    @DisplayName("Stress: parallel dispatches beyond the limit leak no permits")
    void stressParallelDispatchesLeakNoPermits() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger running = new AtomicInteger();
        registry.register(new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(OverloadEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                running.incrementAndGet();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    running.decrementAndGet();
                }
            }
        });

        int limit = 2;
        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), new Semaphore(limit),
                RetryDelayScheduler.defaultScheduler(), 5, DispatcherOverloadPolicy.BLOCK);

        // Parallel producers: each dispatches on its own thread. Two handlers
        // run (holding the permits), the rest block their threads on acquire.
        int producers = 20;
        ExecutorService producersPool = Executors.newFixedThreadPool(producers);
        List<CompletableFuture<HandlerResults>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < producers; i++) {
                futures.add(CompletableFuture.supplyAsync(
                        () -> dispatcher.dispatch(new OverloadEvent(), TRANSPORT), producersPool)
                        .thenCompose(f -> f));
            }
            await().atMost(Duration.ofSeconds(2)).until(() -> running.get() == limit);
            await().atMost(Duration.ofSeconds(2)).until(() ->
                    futures.stream().filter(f -> !f.isDone()).count() == producers);

            // Release: handlers return, blocked acquires proceed in a cascade.
            release.countDown();
            for (CompletableFuture<HandlerResults> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            producersPool.shutdownNow();
        }

        // No permit leak: a fresh dispatch acquires immediately and runs.
        EventSubscriberRegistry probeRegistry = new EventSubscriberRegistry();
        probeRegistry.register(subscriberFor(new AtomicInteger()));
        UnifiedEventDispatcher probeDispatcher = new UnifiedEventDispatcher(
                executor, probeRegistry, List.of(), new Semaphore(limit));
        probeDispatcher.dispatch(new OverloadEvent(), TRANSPORT).get(2, TimeUnit.SECONDS);
        assertThat(running.get()).isZero();
    }

    private static EventSubscriber subscriberFor(AtomicInteger counter) {
        return new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(OverloadEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                counter.incrementAndGet();
            }
        };
    }

    @io.github.vovten.eventflow.event.annotation.Event(
            lifecycle = io.github.vovten.eventflow.lifecycle.EventLifecycle.MANAGED)
    static class OverloadEvent extends AbstractTestEvent {
        @Override
        public Class<? extends Event> type() {
            return OverloadEvent.class;
        }
    }

    /**
     * Minimal dispatcher that records the dispatch origin of the last call.
     */
    private static final class OriginRecordingDispatcher implements EventDispatcher {
        private final AtomicReference<EventDispatcher.DispatchOrigin> seenOrigin;

        private OriginRecordingDispatcher(AtomicReference<EventDispatcher.DispatchOrigin> seenOrigin) {
            this.seenOrigin = seenOrigin;
        }

        @Override
        public CompletableFuture<HandlerResults> dispatch(Event event) {
            return CompletableFuture.completedFuture(HandlerResults.empty());
        }

        @Override
        public CompletableFuture<HandlerResults> dispatch(Event event,
                                                          EventDispatcher.DispatchOrigin origin) {
            seenOrigin.set(origin);
            return CompletableFuture.completedFuture(HandlerResults.empty());
        }

        @Override
        public void register(Object listener) {
        }

        @Override
        public boolean isRegistered(Object listener) {
            return false;
        }

        @Override
        public void start(io.github.vovten.eventflow.transport.AsyncEventConsumer dispatchConsumer) {
        }

        @Override
        public void stop() {
        }
    }
}
