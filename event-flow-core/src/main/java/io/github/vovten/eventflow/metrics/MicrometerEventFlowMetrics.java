package io.github.vovten.eventflow.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.function.IntSupplier;

/**
 * Micrometer-backed {@link EventFlowMetrics} implementation.
 * <p>
 * Metric names and tags are fixed by the {@link EventFlowMetrics} contract.
 * This class is only loaded when Micrometer is present on the classpath; the
 * library never references it from code paths that run without a
 * {@code MeterRegistry}.
 *
 * @author Fedya GLM
 * @since 1.4.0
 */
public final class MicrometerEventFlowMetrics implements EventFlowMetrics {

    private static final String METRIC_QUEUE_SIZE = "event-flow.queue.size";
    private static final String METRIC_QUEUE_ENQUEUED = "event-flow.queue.enqueued";
    private static final String METRIC_QUEUE_REJECTED = "event-flow.queue.rejected";
    private static final String METRIC_PUBLISH_FAILED = "event-flow.publish.failed";
    private static final String METRIC_ACK_PUBLISH_FAILED = "event-flow.ack.publish.failed";

    private static final String TAG_KIND = "kind";
    private static final String TAG_SIDE = "side";
    private static final String TAG_TRANSPORT = "transport";

    private final MeterRegistry registry;

    /**
     * Creates metrics bound to the given registry.
     *
     * @param registry the Micrometer registry to register meters in
     */
    public MicrometerEventFlowMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void queueEnqueued(String kind, String side, String transport) {
        counter(METRIC_QUEUE_ENQUEUED, kind, side, transport).increment();
    }

    @Override
    public void queueRejected(String kind, String side, String transport) {
        counter(METRIC_QUEUE_REJECTED, kind, side, transport).increment();
    }

    @Override
    public void publishFailed(String transport) {
        Counter.builder(METRIC_PUBLISH_FAILED)
                .tag(TAG_TRANSPORT, transport)
                .register(registry)
                .increment();
    }

    @Override
    public void ackPublishFailed(String transport) {
        Counter.builder(METRIC_ACK_PUBLISH_FAILED)
                .tag(TAG_TRANSPORT, transport)
                .register(registry)
                .increment();
    }

    @Override
    public void registerQueueSize(String transport, IntSupplier sizeSupplier) {
        Gauge.builder(METRIC_QUEUE_SIZE, sizeSupplier, value -> (double) value.getAsInt())
                .tag(TAG_TRANSPORT, transport)
                .strongReference(true)
                .register(registry);
    }

    private Counter counter(String name, String kind, String side, String transport) {
        return Counter.builder(name)
                .tag(TAG_KIND, kind)
                .tag(TAG_SIDE, side)
                .tag(TAG_TRANSPORT, transport)
                .register(registry);
    }
}
