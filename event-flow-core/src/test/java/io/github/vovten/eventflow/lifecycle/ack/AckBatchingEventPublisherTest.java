package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("AckBatchingEventPublisher Tests")
class AckBatchingEventPublisherTest {

    @Test
    @DisplayName("Should publish rapid internal acks as aggregated batches")
    void shouldBatchInternalAcks() throws Exception {
        RecordingPublisher origin = new RecordingPublisher(true);
        try (AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(origin, 100)) {
            List<CompletableFuture<SendResults>> futures = new CopyOnWriteArrayList<>();
            for (int i = 0; i < 100; i++) {
                futures.add(batcher.publish(new TestAck(internalChannels())));
            }
            origin.release();

            await(() -> origin.ackedCount() == 100);
            for (CompletableFuture<SendResults> future : futures) {
                assertThat(future.get(2, TimeUnit.SECONDS)).isNotNull();
            }

            assertThat(origin.events.stream().filter(AckBatchEvent.class::isInstance).count())
                    .as("100 acks must be delivered in fewer than 100 queue entries")
                    .isLessThan(100);
        }
    }

    @Test
    @DisplayName("Should delegate external acks one by one")
    void shouldDelegateExternalAcks() throws Exception {
        RecordingPublisher origin = new RecordingPublisher(false);
        try (AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(origin, 100)) {
            TestAck external = new TestAck(List.of(ExternalEventChannel.class));
            batcher.publish(external).get(2, TimeUnit.SECONDS);

            assertThat(origin.events).containsExactly(external);
        }
    }

    @Test
    @DisplayName("Should flush queued acks on close")
    void shouldFlushOnClose() throws Exception {
        RecordingPublisher origin = new RecordingPublisher(false);
        AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(origin, 100);
        for (int i = 0; i < 10; i++) {
            batcher.publish(new TestAck(internalChannels()));
        }
        batcher.close();

        await(() -> origin.ackedCount() == 10);
        assertThat(origin.events).isNotEmpty();
    }

    @Test
    @DisplayName("Should retry a failed ack batch and complete when a later attempt succeeds")
    void shouldRetryFailedBatch() throws Exception {
        FlakyPublisher origin = new FlakyPublisher(2);
        try (AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(origin, 100, 3)) {
            SendResults results = batcher.publish(new TestAck(internalChannels()))
                    .get(2, TimeUnit.SECONDS);

            assertThat(results.isAllFailure()).isFalse();
            assertThat(origin.attempts()).isEqualTo(3);
        }
    }

    @Test
    @DisplayName("Should report failure after the retry budget is exhausted")
    void shouldReportFailureAfterRetries() throws Exception {
        FlakyPublisher origin = new FlakyPublisher(Integer.MAX_VALUE);
        try (AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(origin, 100, 2)) {
            SendResults results = batcher.publish(new TestAck(internalChannels()))
                    .get(2, TimeUnit.SECONDS);

            assertThat(results.isAllFailure()).isTrue();
            assertThat(origin.attempts()).isEqualTo(2);
        }
    }

    @Test
    @DisplayName("Should retry when the publisher throws synchronously")
    void shouldRetryAfterSynchronousFailure() throws Exception {
        ThrowOncePublisher origin = new ThrowOncePublisher();
        try (AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(origin, 100, 2)) {
            SendResults results = batcher.publish(new TestAck(internalChannels()))
                    .get(2, TimeUnit.SECONDS);

            assertThat(results.isAllFailure()).isFalse();
            assertThat(origin.attempts()).isEqualTo(2);
        }
    }

    private static List<Class<? extends EventChannel>> internalChannels() {
        return List.of(InternalEventChannel.class);
    }

    private static void await(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("condition was not met within the timeout");
    }

    private record TestAck(List<Class<? extends EventChannel>> channels) implements LifecycleAckEvent {

        @Override
        public Class<?> type() {
            return TestAck.class;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return channels;
        }

        @Override
        public EventLifecycle lifecycle() {
            return EventLifecycle.NONE;
        }

        @Override
        public UUID originalEventId() {
            return UUID.randomUUID();
        }
    }

    private static final class FlakyPublisher implements EventPublisher {

        private final int failures;
        private final AtomicInteger attempts = new AtomicInteger();

        private FlakyPublisher(int failures) {
            this.failures = failures;
        }

        private int attempts() {
            return attempts.get();
        }

        @Override
        public CompletableFuture<SendResults> publish(Event event) {
            if (attempts.incrementAndGet() <= failures) {
                return CompletableFuture.completedFuture(SendResults.of(
                        List.of(SendResult.failure("local-queue", "Queue is full"))));
            }
            return CompletableFuture.completedFuture(SendResults.empty());
        }
    }

    private static final class ThrowOncePublisher implements EventPublisher {

        private final AtomicInteger attempts = new AtomicInteger();

        private int attempts() {
            return attempts.get();
        }

        @Override
        public CompletableFuture<SendResults> publish(Event event) {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("transport unavailable");
            }
            return CompletableFuture.completedFuture(SendResults.empty());
        }
    }

    private static final class RecordingPublisher implements EventPublisher {

        private final List<Event> events = new CopyOnWriteArrayList<>();
        private final CountDownLatch gate;

        private RecordingPublisher(boolean gated) {
            this.gate = new CountDownLatch(gated ? 1 : 0);
        }

        private void release() {
            gate.countDown();
        }

        private int ackedCount() {
            return events.stream()
                    .filter(AckBatchEvent.class::isInstance)
                    .mapToInt(event -> ((AckBatchEvent) event).acks().size())
                    .sum();
        }

        @Override
        public CompletableFuture<SendResults> publish(Event event) {
            try {
                if (gate.getCount() > 0) {
                    gate.await();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return CompletableFuture.failedFuture(e);
            }
            events.add(event);
            return CompletableFuture.completedFuture(SendResults.empty());
        }
    }
}
