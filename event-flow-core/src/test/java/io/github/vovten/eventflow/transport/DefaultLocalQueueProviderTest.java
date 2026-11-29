package io.github.vovten.eventflow.transport;

import io.github.vovten.eventflow.event.AbstractTraceableEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.metrics.MicrometerEventFlowMetrics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.BlockingDeque;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("DefaultLocalQueueProvider Tests")
class DefaultLocalQueueProviderTest {

    @Test
    @DisplayName("Should create bounded queue per transport name and reuse it")
    void shouldCreateBoundedQueuePerNameAndReuseIt() {
        // Arrange
        DefaultLocalQueueProvider provider = new DefaultLocalQueueProvider(2);

        // Act
        BlockingDeque<Event> first = provider.getQueue("local-queue");
        BlockingDeque<Event> second = provider.getQueue("local-queue");
        BlockingDeque<Event> other = provider.getQueue("other-queue");

        // Assert
        assertThat(second).isSameAs(first);
        assertThat(other).isNotSameAs(first);
        assertThat(provider.hasTransport("local-queue")).isTrue();
        assertThat(provider.hasTransport("missing-queue")).isFalse();
    }

    @Test
    @DisplayName("Should register queue size gauge with transport tag")
    void shouldRegisterQueueSizeGaugeWithTransportTag() {
        // Arrange
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DefaultLocalQueueProvider provider = new DefaultLocalQueueProvider(
                10, new MicrometerEventFlowMetrics(registry));

        // Act
        BlockingDeque<Event> queue = provider.getQueue("local-queue");
        Gauge gauge = registry.get("event-flow.queue.size")
                .tag("transport", "local-queue").gauge();
        double empty = gauge.value();
        queue.offer(new TestEvent("test"));
        double afterOffer = gauge.value();

        // Assert
        assertThat(empty).isEqualTo(0.0);
        assertThat(afterOffer).isEqualTo(1.0);
    }

    @Test
    @DisplayName("Should register the same gauge once for repeated getQueue calls")
    void shouldRegisterGaugeOnceForSharedQueue() {
        // Arrange
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        DefaultLocalQueueProvider provider = new DefaultLocalQueueProvider(
                10, new MicrometerEventFlowMetrics(registry));

        // Act
        provider.getQueue("local-queue");
        provider.getQueue("local-queue");

        // Assert
        assertThat(registry.get("event-flow.queue.size").gauges()).hasSize(1);
    }

    @Test
    @DisplayName("Should work without metrics when the no-op default is used")
    void shouldWorkWithoutMetrics() {
        // Act & Assert
        assertThat(new DefaultLocalQueueProvider(10).getQueue("local-queue")).isNotNull();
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
