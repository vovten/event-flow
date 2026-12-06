package io.github.vovten.eventflow.dispatcher;

import io.github.vovten.eventflow.EventSubscriber;
import io.github.vovten.eventflow.event.AbstractTraceableEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.registry.EventSubscriberRegistry;
import io.github.vovten.eventflow.retry.local.RetryDelayScheduler;
import io.github.vovten.eventflow.retry.policy.ResolvedRetryPolicy;
import io.github.vovten.eventflow.retry.policy.RetryPolicyRegistry;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.incoming.LocalQueueInTransport;
import io.github.vovten.eventflow.transport.outgoing.LocalQueueOutTransport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Verifies the acquire-before-submission backpressure contract of
 * {@link UnifiedEventDispatcher} (plan P1.1, step 1):
 * <ul>
 *   <li>transport-initiated dispatches acquire the permit before the task exists,
 *       blocking the calling (poll) thread when the limit is exhausted;</li>
 *   <li>internal dispatches ({@code dispatch(event)}) and retry continuations never
 *       block their calling threads;</li>
 *   <li>without a semaphore the behavior is unchanged.</li>
 * </ul>
 */
@DisplayName("UnifiedEventDispatcher acquire-before-submission")
class UnifiedEventDispatcherAcquireBeforeSubmitTest {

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
    @DisplayName("TRANSPORT dispatch blocks the caller on an exhausted limit and creates no extra tasks")
    void transportDispatchBlocksCallerWhenLimitExhausted() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        GateHandler handler = new GateHandler();
        registry.register(handler);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), new Semaphore(1));

        // First dispatch acquires the permit, submits one task and returns immediately.
        CompletableFuture<HandlerResults> first = dispatcher.dispatch(new GateEvent(), TRANSPORT);
        assertThat(first).isNotDone();
        await().atMost(Duration.ofSeconds(2)).until(() -> handler.started.get() == 1);

        // The second dispatch blocks on the caller thread while the permit is held:
        // it creates no new task and returns only after the permit is released.
        CountDownLatch secondReturned = new CountDownLatch(1);
        AtomicBoolean secondStillBlocked = new AtomicBoolean(false);
        Thread caller = new Thread(() -> {
            try {
                dispatcher.dispatch(new GateEvent(), TRANSPORT).get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            } finally {
                secondReturned.countDown();
            }
        });
        caller.start();

        secondStillBlocked.set(!secondReturned.await(300, TimeUnit.MILLISECONDS));
        assertThat(secondReturned.getCount()).isEqualTo(1);
        assertThat(secondStillBlocked).isTrue();

        handler.gate.countDown();
        assertThat(first.get(2, TimeUnit.SECONDS)).isNotNull();
        assertThat(secondReturned.await(2, TimeUnit.SECONDS)).isTrue();
        caller.join(2000);
    }

    @Test
    @DisplayName("INTERNAL dispatch does not block the caller even when the limit is exhausted")
    void internalDispatchNeverBlocksCaller() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        GateHandler handler = new GateHandler();
        registry.register(handler);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), new Semaphore(1));

        CompletableFuture<HandlerResults> first = dispatcher.dispatch(new GateEvent(), TRANSPORT);
        await().atMost(Duration.ofSeconds(2)).until(() -> handler.started.get() == 1);

        long start = System.nanoTime();
        CompletableFuture<HandlerResults> second = dispatcher.dispatch(new GateEvent());
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        assertThat(second).isNotDone();
        assertThat(elapsedMs).isLessThan(500);

        handler.gate.countDown();
        first.get(2, TimeUnit.SECONDS);
        assertThat(second.get(2, TimeUnit.SECONDS)).isNotNull();
    }

    @Test
    @DisplayName("Without a semaphore TRANSPORT and INTERNAL dispatches behave identically")
    void withoutSemaphoreBothOriginsBehaveIdentically() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        CountingHandler handler = new CountingHandler();
        registry.register(handler);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), null);

        CompletableFuture<HandlerResults> viaTransport =
                dispatcher.dispatch(new GateEvent(), TRANSPORT);
        CompletableFuture<HandlerResults> viaInternal = dispatcher.dispatch(new GateEvent());

        assertThat(viaTransport.get(2, TimeUnit.SECONDS)).isNotNull();
        assertThat(viaInternal.get(2, TimeUnit.SECONDS)).isNotNull();
        assertThat(handler.invocations.get()).isEqualTo(2);
    }

    @Test
    @DisplayName("Interrupted TRANSPORT acquire restores the flag; remaining handlers fail fast")
    void interruptedTransportAcquireFailsRemainingHandlersFast() throws Exception {
        // GateEvent is handled by the single GateHandler (used to exhaust the
        // limit); InterruptibleEvent is handled by two subscribers so that the
        // first acquire is interrupted and the second one fails fast on the
        // restored flag.
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        GateHandler permitHolder = new GateHandler();
        AtomicInteger secondHandlerInvocations = new AtomicInteger();
        registry.register(permitHolder);
        EventSubscriber firstOfPair = new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(InterruptibleEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                // Must never run: the acquire is interrupted before the task exists.
                secondHandlerInvocations.incrementAndGet();
            }
        };
        EventSubscriber secondOfPair = new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(InterruptibleEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                secondHandlerInvocations.incrementAndGet();
            }
        };
        registry.register(firstOfPair);
        registry.register(secondOfPair);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), new Semaphore(1));

        // Exhaust the limit with a single-handler dispatch whose handler parks.
        final CompletableFuture<HandlerResults> held = dispatcher.dispatch(new GateEvent(), TRANSPORT);
        await().atMost(Duration.ofSeconds(2)).until(() -> permitHolder.started.get() == 1);

        AtomicReference<HandlerResults> results = new AtomicReference<>();
        AtomicBoolean flagRestored = new AtomicBoolean(false);
        CountDownLatch dispatchReturned = new CountDownLatch(1);
        Thread caller = new Thread(() -> {
            // The interrupt lands inside the blocking acquire; the dispatcher
            // restores the flag and completes the future with failed results,
            // so attaching whenComplete is safe (no blocking get() on this
            // thread — its restored interrupt flag would fail the wait).
            CompletableFuture<HandlerResults> future =
                    dispatcher.dispatch(new InterruptibleEvent(), TRANSPORT);
            future.whenComplete((r, error) -> {
                results.set(r);
                dispatchReturned.countDown();
            });
            flagRestored.set(Thread.currentThread().isInterrupted());
        });
        caller.start();

        await().atMost(Duration.ofSeconds(2)).until(() ->
                caller.getState() == Thread.State.WAITING || caller.getState() == Thread.State.TIMED_WAITING);
        caller.interrupt();

        assertThat(dispatchReturned.await(2, TimeUnit.SECONDS)).isTrue();
        caller.join(2000);

        // Both handlers of the interrupted event fail fast (the first one on the
        // real interrupt, the second one immediately on the restored flag); the
        // second handler never executes.
        assertThat(results.get()).isNotNull();
        assertThat(results.get().isAllFailure()).isTrue();
        assertThat(secondHandlerInvocations.get()).isZero();
        assertThat(flagRestored).isTrue();

        permitHolder.gate.countDown();
        held.get(2, TimeUnit.SECONDS);
    }

    @Test
    @DisplayName("Retry continuation does not block the calling (scheduler-like) thread")
    void retryContinuationNeverBlocksCallingThread() throws Exception {
        // A policy with one local retry so the failure continues on the
        // RetryDelayScheduler continuation path.
        ResolvedRetryPolicy localRetryPolicy = new ResolvedRetryPolicy(
                "acquire-test", Set.of(), Set.of(), 2, 1,
                Duration.ofMillis(50), 1.0, Duration.ofSeconds(1), 0.0);
        RetryPolicyRegistry policyRegistry = new RetryPolicyRegistry();
        policyRegistry.register(localRetryPolicy);
        EventSubscriberRegistry registry = new EventSubscriberRegistry(
                policyRegistry, ResolvedRetryPolicy.defaults());
        AtomicInteger attempts = new AtomicInteger();
        EventSubscriber failingThenSucceeding = new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(GateEvent.class);
            }

            @Override
            public String retryPolicy() {
                return "acquire-test";
            }

            @Override
            public void onEvent(Event event) {
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalStateException("boom on first attempt");
                }
            }
        };
        registry.register(failingThenSucceeding);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), new Semaphore(1),
                RetryDelayScheduler.defaultScheduler(), 5);

        // Exhaust the limit from the test thread: no permit is available at all.
        Semaphore permit = new Semaphore(1);
        permit.acquire();

        AtomicReference<HandlerResults> results = new AtomicReference<>();
        CountDownLatch dispatchCallReturned = new CountDownLatch(1);
        // A scheduler-like thread: durable retry schedulers call dispatch(event) —
        // the INTERNAL origin. The call must return promptly (acquire happens
        // inside the submitted task, never on this thread).
        Thread schedulerLikeThread = new Thread(() -> {
            try {
                CompletableFuture<HandlerResults> future = dispatcher.dispatch(new GateEvent());
                dispatchCallReturned.countDown();
                results.set(future.get(10, TimeUnit.SECONDS));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }, "test-retry-scheduler");
        schedulerLikeThread.start();

        assertThat(dispatchCallReturned.await(2, TimeUnit.SECONDS))
                .as("dispatch() must return without waiting for the permit")
                .isTrue();

        // Release the permit: the parked first-attempt task fails, the retry
        // acquires inside its own task and succeeds.
        permit.release();
        schedulerLikeThread.join(10000);

        assertThat(schedulerLikeThread.isAlive()).isFalse();
        assertThat(attempts.get()).isEqualTo(2);
        assertThat(results.get()).isNotNull();
        assertThat(results.get().isAllSuccess()).isTrue();
    }

    @Test
    @DisplayName("Permit is released after the attempt completes and serves the next dispatch")
    void permitIsFreeAfterAttemptCompletes() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        GateHandler handler = new GateHandler();
        registry.register(handler);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(), new Semaphore(1));

        CompletableFuture<HandlerResults> first = dispatcher.dispatch(new GateEvent(), TRANSPORT);
        await().atMost(Duration.ofSeconds(2)).until(() -> handler.started.get() == 1);

        handler.gate.countDown();
        first.get(2, TimeUnit.SECONDS);

        // The released permit immediately serves the next dispatch: the caller
        // is not blocked and the handler runs without waiting.
        CompletableFuture<HandlerResults> second = dispatcher.dispatch(new GateEvent(), TRANSPORT);
        await().atMost(Duration.ofSeconds(2)).until(() -> handler.started.get() == 2);
        assertThat(second.get(2, TimeUnit.SECONDS)).isNotNull();
    }

    @Test
    @DisplayName("Re-entrant TRANSPORT dispatch from a handler does not deadlock within the limit")
    void reentrantDispatchDoesNotDeadlockWithinLimit() throws Exception {
        EventSubscriberRegistry innerRegistry = new EventSubscriberRegistry();
        CountDownLatch innerHandled = new CountDownLatch(1);
        EventSubscriber inner = new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(InnerEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                innerHandled.countDown();
            }
        };
        innerRegistry.register(inner);

        UnifiedEventDispatcher innerDispatcher = new UnifiedEventDispatcher(
                executor, innerRegistry, List.of(), new Semaphore(2));

        // The outer handler re-publishes synchronously with the TRANSPORT origin
        // while holding its own permit. With limit=2 on both dispatchers and two
        // concurrent outer events, at most 2 inner permits are needed concurrently
        // — no mutual permit wait, no deadlock.
        EventSubscriberRegistry outerRegistry = new EventSubscriberRegistry();
        EventSubscriber outer = new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(GateEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                try {
                    innerDispatcher.dispatch(new InnerEvent(), TRANSPORT).get(5, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                } finally {
                    innerHandled.countDown();
                }
            }
        };
        outerRegistry.register(outer);

        UnifiedEventDispatcher outerDispatcher = new UnifiedEventDispatcher(
                executor, outerRegistry, List.of(), new Semaphore(2));

        CompletableFuture<HandlerResults> first = outerDispatcher.dispatch(new GateEvent(), TRANSPORT);
        CompletableFuture<HandlerResults> second = outerDispatcher.dispatch(new GateEvent(), TRANSPORT);

        assertThat(first.get(5, TimeUnit.SECONDS)).isNotNull();
        assertThat(second.get(5, TimeUnit.SECONDS)).isNotNull();
        assertThat(innerHandled.getCount()).isZero();
    }

    @Test
    @DisplayName("LocalQueue pipeline: a saturated dispatcher slows draining and the publisher sees queue-full")
    void localQueuePipelineDeliversBackpressureToPublisher() throws Exception {
        BlockingDeque<Event> queue = new LinkedBlockingDeque<>(4);
        LocalQueueOutTransport outTransport = new LocalQueueOutTransport(queue);
        LocalQueueInTransport inTransport = new LocalQueueInTransport(queue);

        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        GateHandler handler = new GateHandler();
        registry.register(handler);

        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                executor, registry, List.of(inTransport), new Semaphore(1));
        dispatcher.start(event -> dispatcher.dispatch(event, TRANSPORT));

        // The parked handler holds the only permit: the consume loop cannot drain,
        // the queue fills to capacity and the publisher's send fails with queue-full.
        AtomicInteger queueFullRejections = new AtomicInteger();
        Thread producer = new Thread(() -> {
            for (int i = 0; i < 12 && queueFullRejections.get() == 0; i++) {
                try {
                    SendResult result = outTransport.send(new GateEvent()).get(2, TimeUnit.SECONDS);
                    if (!result.success()) {
                        queueFullRejections.incrementAndGet();
                    }
                } catch (Exception e) {
                    // producer stops on interruption at teardown
                }
            }
        });
        producer.start();
        producer.join(5000);

        assertThat(queueFullRejections.get())
                .as("publisher must observe queue-full while the dispatcher is saturated")
                .isGreaterThan(0);
        // The saturated consume loop has not drained the queue.
        assertThat(queue.size()).isBetween(1, 4);

        // Release the handler: the queue drains completely.
        handler.gate.countDown();
        await().atMost(Duration.ofSeconds(5)).until(queue::isEmpty);

        producer.interrupt();
        dispatcher.stop();
    }

    // ==================== Test fixtures ====================

    static class GateEvent extends AbstractTraceableEvent {
        GateEvent() {
            super();
        }

        @Override
        public Class<? extends Event> type() {
            return GateEvent.class;
        }
    }

    static class InnerEvent extends AbstractTraceableEvent {
        InnerEvent() {
            super();
        }

        @Override
        public Class<? extends Event> type() {
            return InnerEvent.class;
        }
    }

    static class InterruptibleEvent extends AbstractTraceableEvent {
        InterruptibleEvent() {
            super();
        }

        @Override
        public Class<? extends Event> type() {
            return InterruptibleEvent.class;
        }
    }

    /**
     * Handler that signals it has started and parks until the gate opens.
     */
    static class GateHandler implements EventSubscriber {
        final CountDownLatch gate = new CountDownLatch(1);
        final AtomicInteger started = new AtomicInteger();

        @Override
        public List<Class<?>> events() {
            return List.of(GateEvent.class);
        }

        @Override
        public void onEvent(Event event) {
            started.incrementAndGet();
            try {
                gate.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static class CountingHandler implements EventSubscriber {
        final AtomicInteger invocations = new AtomicInteger();

        @Override
        public List<Class<?>> events() {
            return List.of(GateEvent.class);
        }

        @Override
        public void onEvent(Event event) {
            invocations.incrementAndGet();
        }
    }
}
