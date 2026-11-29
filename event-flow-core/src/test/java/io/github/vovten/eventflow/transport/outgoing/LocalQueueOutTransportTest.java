package io.github.vovten.eventflow.transport.outgoing;

import io.github.vovten.eventflow.event.AbstractTraceableEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.AcceptedAck;
import io.github.vovten.eventflow.metrics.MicrometerEventFlowMetrics;
import io.github.vovten.eventflow.transport.SendResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingDeque;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link LocalQueueOutTransport}.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@DisplayName("LocalQueuePublisherTransport Tests")
class LocalQueueOutTransportTest {

    @Test
    @DisplayName("Should send event to queue")
    void shouldSendEventToQueue() throws InterruptedException {
        // Arrange
        BlockingDeque<Event> queue = new LinkedBlockingDeque<>(10);
        LocalQueueOutTransport transport = new LocalQueueOutTransport(queue);
        TestEvent event = new TestEvent("test");

        // Act
        transport.send(event);

        // Assert
        assertEquals(1, queue.size());
        assertEquals(event, queue.peek());
    }

    @Test
    @DisplayName("Should return failed result when queue is full")
    void shouldReturnFailedResultWhenQueueIsFull() {
        // Arrange
        BlockingDeque<Event> queue = new LinkedBlockingDeque<>(2);
        LocalQueueOutTransport transport = new LocalQueueOutTransport(queue);
        TestEvent event1 = new TestEvent("test1");
        TestEvent event2 = new TestEvent("test2");
        TestEvent event3 = new TestEvent("test3");

        // Act
        transport.send(event1);
        transport.send(event2);
        CompletableFuture<SendResult> future = transport.send(event3);

        // Assert
        SendResult result = future.join();
        assertFalse(result.success());
        assertTrue(result.errorDetails().contains("Queue is full"));
    }

    @Nested
    @DisplayName("Metrics Tests")
    class MetricsTest {

        @Test
        @DisplayName("Should count enqueued and rejected events by kind")
        void shouldCountEnqueuedAndRejectedEvents() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            BlockingDeque<Event> queue = new LinkedBlockingDeque<>(2);
            LocalQueueOutTransport transport = new LocalQueueOutTransport(
                    queue, new MicrometerEventFlowMetrics(registry));

            // Act
            transport.send(new TestEvent("test1"));
            transport.send(new TestEvent("test2"));
            transport.send(new TestEvent("test3"));

            // Assert
            assertThat(enqueuedCounter(registry, "business").count()).isEqualTo(2.0);
            assertThat(rejectedCounter(registry, "business").count()).isEqualTo(1.0);
        }

        @Test
        @DisplayName("Should count ack events with kind=ack")
        void shouldCountAckEventsWithAckKind() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            BlockingDeque<Event> queue = new LinkedBlockingDeque<>(10);
            LocalQueueOutTransport transport = new LocalQueueOutTransport(
                    queue, new MicrometerEventFlowMetrics(registry));
            AcceptedAck ack = new AcceptedAck(
                    UUID.randomUUID(), UUID.randomUUID(), "TestEvent", "test-service",
                    1, 0L, List.of(), Instant.now());

            // Act
            transport.send(ack);

            // Assert
            assertThat(enqueuedCounter(registry, "ack").count()).isEqualTo(1.0);
            assertThat(registry.find("event-flow.queue.rejected").counters()).isEmpty();
        }

        private static Counter enqueuedCounter(SimpleMeterRegistry registry, String kind) {
            return registry.get("event-flow.queue.enqueued")
                    .tag("kind", kind)
                    .tag("side", "publisher")
                    .tag("transport", "local-queue")
                    .counter();
        }

        private static Counter rejectedCounter(SimpleMeterRegistry registry, String kind) {
            return registry.get("event-flow.queue.rejected")
                    .tag("kind", kind)
                    .tag("side", "publisher")
                    .tag("transport", "local-queue")
                    .counter();
        }
    }

    /**
     * Test event class.
     */
    private static class TestEvent extends AbstractTraceableEvent {
        private final String data;

        TestEvent(String data) {
            super();
            this.data = data;
        }

        @Override
        public Class<? extends Event> type() {
            return TestEvent.class;
        }

        @Override
        public String asJson() {
            return "{\"data\":\"" + data + "\",\"timestamp\":\"" + LocalDateTime.now() + "\"}";
        }
    }
}
