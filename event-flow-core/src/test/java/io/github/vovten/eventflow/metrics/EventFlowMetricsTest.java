package io.github.vovten.eventflow.metrics;

import io.github.vovten.eventflow.event.AbstractTraceableEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.AcceptedAck;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.LinkedBlockingDeque;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@DisplayName("EventFlowMetrics Tests")
class EventFlowMetricsTest {

    private static Counter counter(SimpleMeterRegistry registry, String name, String kind) {
        return registry.get(name)
                .tag("kind", kind)
                .tag("side", "publisher")
                .tag("transport", "local-queue")
                .counter();
    }

    @Nested
    @DisplayName("Micrometer implementation")
    class MicrometerTest {

        @Test
        @DisplayName("Should count enqueued events with kind, side and transport tags")
        void shouldCountEnqueuedEvents() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            EventFlowMetrics metrics = new MicrometerEventFlowMetrics(registry);

            // Act
            metrics.queueEnqueued(EventFlowMetrics.KIND_BUSINESS, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");
            metrics.queueEnqueued(EventFlowMetrics.KIND_ACK, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");

            // Assert
            assertThat(counter(registry, "event-flow.queue.enqueued", "business").count()).isEqualTo(1.0);
            assertThat(counter(registry, "event-flow.queue.enqueued", "ack").count()).isEqualTo(1.0);
        }

        @Test
        @DisplayName("Should count rejected events with kind, side and transport tags")
        void shouldCountRejectedEvents() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            EventFlowMetrics metrics = new MicrometerEventFlowMetrics(registry);

            // Act
            metrics.queueRejected(EventFlowMetrics.KIND_ACK, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");
            metrics.queueRejected(EventFlowMetrics.KIND_ACK, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");

            // Assert
            assertThat(counter(registry, "event-flow.queue.rejected", "ack").count()).isEqualTo(2.0);
        }

        @Test
        @DisplayName("Should count publish failures with transport tag")
        void shouldCountPublishFailures() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            EventFlowMetrics metrics = new MicrometerEventFlowMetrics(registry);

            // Act
            metrics.publishFailed("local-queue");
            metrics.publishFailed(EventFlowMetrics.TRANSPORT_UNKNOWN);

            // Assert
            assertThat(registry.get("event-flow.publish.failed")
                    .tag("transport", "local-queue").counter().count()).isEqualTo(1.0);
            assertThat(registry.get("event-flow.publish.failed")
                    .tag("transport", "unknown").counter().count()).isEqualTo(1.0);
        }

        @Test
        @DisplayName("Should count ack publish failures with transport tag")
        void shouldCountAckPublishFailures() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            EventFlowMetrics metrics = new MicrometerEventFlowMetrics(registry);

            // Act
            metrics.ackPublishFailed("local-queue");

            // Assert
            assertThat(registry.get("event-flow.ack.publish.failed")
                    .tag("transport", "local-queue").counter().count()).isEqualTo(1.0);
        }

        @Test
        @DisplayName("Should register queue size gauge backed by the live supplier")
        void shouldRegisterQueueSizeGauge() {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            EventFlowMetrics metrics = new MicrometerEventFlowMetrics(registry);
            BlockingDeque<Event> queue = new LinkedBlockingDeque<>(10);
            TestEvent event = new TestEvent("test");

            // Act
            metrics.registerQueueSize("local-queue", queue::size);
            Gauge gauge = registry.get("event-flow.queue.size")
                    .tag("transport", "local-queue").gauge();
            double empty = gauge.value();
            queue.offer(event);
            double afterOffer = gauge.value();

            // Assert
            assertThat(empty).isEqualTo(0.0);
            assertThat(afterOffer).isEqualTo(1.0);
        }

        @Test
        @DisplayName("Should resolve kind=ack for lifecycle ack events")
        void shouldResolveKindOfAckEvents() {
            // Arrange
            AcceptedAck ack = new AcceptedAck(
                    UUID.randomUUID(), UUID.randomUUID(), "TestEvent", "test-service",
                    1, 0L, List.of(), Instant.now());

            // Act & Assert
            assertThat(EventFlowMetrics.kindOf(ack)).isEqualTo(EventFlowMetrics.KIND_ACK);
        }
    }

    @Nested
    @DisplayName("No-op implementation")
    class NoopTest {

        @Test
        @DisplayName("Should accept all calls without a registry")
        void shouldAcceptAllCallsWithoutRegistry() {
            assertThatCode(() -> {
                EventFlowMetrics.NOOP.queueEnqueued(
                        EventFlowMetrics.KIND_BUSINESS, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");
                EventFlowMetrics.NOOP.queueRejected(
                        EventFlowMetrics.KIND_ACK, EventFlowMetrics.SIDE_PUBLISHER, "local-queue");
                EventFlowMetrics.NOOP.publishFailed("local-queue");
                EventFlowMetrics.NOOP.ackPublishFailed("local-queue");
                EventFlowMetrics.NOOP.registerQueueSize("local-queue", () -> 0);
            }).doesNotThrowAnyException();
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
            return "{\"data\":\"" + data + "\"}";
        }
    }
}
