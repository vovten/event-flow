package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.EventSubscriber;
import io.github.vovten.eventflow.support.AbstractTestEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.dispatcher.UnifiedEventDispatcher;
import io.github.vovten.eventflow.registry.EventSubscriberRegistry;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.util.DbExecutors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Verifies the outbox contract when the underlying dispatcher is saturated
 * (plan P1.1, step 1 — internal re-publications must not block):
 * <ul>
 *   <li>the after-commit deferred thread is never parked on the dispatcher
 *       semaphore: the dispatch runs with the INTERNAL origin and the permit is
 *       acquired inside the submitted handler task;</li>
 *   <li>the business future of a saturated dispatch resolves only after the
 *       parked handler finishes.</li>
 * </ul>
 */
@DisplayName("OutboxTransactionalEventPublisher backpressure integration")
class OutboxTransactionalEventPublisherBackpressureTest {

    private ExecutorService dispatcherExecutor;

    @BeforeEach
    void setUp() {
        dispatcherExecutor = Executors.newVirtualThreadPerTaskExecutor();
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.initSynchronization();
        }
    }

    @AfterEach
    void tearDown() {
        dispatcherExecutor.shutdownNow();
        TransactionSynchronizationManager.setActualTransactionActive(false);
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    @DisplayName("Saturated dispatcher keeps the business future pending but never parks the deferred thread")
    void saturatedDispatcherDoesNotParkDeferredThread() throws Exception {
        EventSubscriberRegistry registry = new EventSubscriberRegistry();
        CountDownLatch firstHandlerStarted = new CountDownLatch(1);
        CountDownLatch releaseHandlers = new CountDownLatch(1);
        AtomicInteger handlerRuns = new AtomicInteger();
        registry.register(new EventSubscriber() {
            @Override
            public List<Class<?>> events() {
                return List.of(SlowEvent.class);
            }

            @Override
            public void onEvent(Event event) {
                if (handlerRuns.incrementAndGet() == 1) {
                    firstHandlerStarted.countDown();
                }
                try {
                    releaseHandlers.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        // limit=1: the first running handler holds the only permit.
        UnifiedEventDispatcher dispatcher = new UnifiedEventDispatcher(
                dispatcherExecutor, registry, List.of(), new Semaphore(1));

        // Captures the thread and the return of each deferred dispatch CALL (the
        // call must return promptly for the INTERNAL origin; completion of the
        // whole dispatch may legitimately take longer).
        AtomicInteger deferredDispatchCallsReturned = new AtomicInteger();
        java.util.List<String> deferredDispatchThreads = new java.util.concurrent.CopyOnWriteArrayList<>();
        EventPublisher dispatcherBackedPublisher = event -> {
            CompletableFuture<SendResults> result = dispatcher
                    .dispatch(event, EventDispatcher.DispatchOrigin.INTERNAL)
                    .thenApply(results -> SendResults.empty());
            deferredDispatchThreads.add(Thread.currentThread().getName());
            deferredDispatchCallsReturned.incrementAndGet();
            return result;
        };

        InMemoryEventStore store = new InMemoryEventStore();
        EventLifecyclePublisher lifecyclePublisher =
                new EventLifecyclePublisher(dispatcherBackedPublisher, store, "test-service");
        OutboxTransactionalEventPublisher publisher =
                new OutboxTransactionalEventPublisher(lifecyclePublisher, lifecyclePublisher,
                        DbExecutors.executor("event-flow-outbox-publisher"), SpringTransactionSupport.INSTANCE);

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            // Event A: its deferred dispatch starts the handler, which parks holding
            // the only permit; the business future stays pending.
            CompletableFuture<SendResults> futureA = publisher.publish(SlowEvent.create());
            triggerAfterCommit();
            assertThat(firstHandlerStarted.await(2, TimeUnit.SECONDS)).isTrue();
            await().atMost(Duration.ofSeconds(2)).until(() -> deferredDispatchCallsReturned.get() == 1);
            assertThat(futureA).isNotDone();

            // Event B: the dispatcher is saturated. The deferred thread must not
            // park on the semaphore — the permit wait happens inside the task.
            resetSynchronizations();
            CompletableFuture<SendResults> futureB = publisher.publish(SlowEvent.create());
            triggerAfterCommit();

            await().atMost(Duration.ofSeconds(2)).until(() -> deferredDispatchCallsReturned.get() == 2);
            assertThat(deferredDispatchThreads).hasSize(2);
            assertThat(deferredDispatchThreads.get(0)).startsWith("event-flow-outbox-publisher");
            assertThat(deferredDispatchThreads.get(1)).startsWith("event-flow-outbox-publisher");
            assertThat(futureB).isNotDone();

            // Release: both handlers finish and both business futures resolve.
            releaseHandlers.countDown();
            futureA.get(5, TimeUnit.SECONDS);
            futureB.get(5, TimeUnit.SECONDS);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    private void triggerAfterCommit() {
        for (TransactionSynchronization sync : TransactionSynchronizationManager.getSynchronizations()) {
            sync.afterCommit();
        }
    }

    private void resetSynchronizations() {
        TransactionSynchronizationManager.clearSynchronization();
        TransactionSynchronizationManager.initSynchronization();
    }

    static class SlowEvent extends AbstractTestEvent {
        static SlowEvent create() {
            return new SlowEvent();
        }

        @Override
        public Class<? extends Event> type() {
            return SlowEvent.class;
        }
    }
}
