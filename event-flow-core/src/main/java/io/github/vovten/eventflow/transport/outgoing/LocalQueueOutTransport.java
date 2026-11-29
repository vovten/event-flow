package io.github.vovten.eventflow.transport.outgoing;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.metrics.EventFlowMetrics;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;

import java.util.Map;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.CompletableFuture;

/**
 * In-JVM transport that queues events using a bounded {@link BlockingDeque}.
 * Provides backpressure by returning a failed SendResult when the queue is full.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class LocalQueueOutTransport implements OutTransport {

    private final BlockingDeque<Event> eventQueue;
    private final EventFlowMetrics metrics;

    /**
     * Create local-queue transport with an existing queue.
     *
     * @param eventQueue the event queue to use
     */
    public LocalQueueOutTransport(BlockingDeque<Event> eventQueue) {
        this(eventQueue, EventFlowMetrics.NOOP);
    }

    /**
     * Create local-queue transport with an existing queue and metrics.
     *
     * @param eventQueue the event queue to use
     * @param metrics    metrics facade for enqueue/reject counters
     */
    public LocalQueueOutTransport(BlockingDeque<Event> eventQueue, EventFlowMetrics metrics) {
        this.eventQueue = eventQueue;
        this.metrics = metrics;
    }

    @Override
    public String name() {
        return "local-queue";
    }

    @Override
    public CompletableFuture<SendResult> send(Event event) {
        String kind = EventFlowMetrics.kindOf(event);
        if (!eventQueue.offer(event)) {
            metrics.queueRejected(kind, EventFlowMetrics.SIDE_PUBLISHER, name());
            return CompletableFuture.completedFuture(
                    SendResult.failure(name(), null, "Queue is full, event rejected")
            );
        }
        metrics.queueEnqueued(kind, EventFlowMetrics.SIDE_PUBLISHER, name());
        Map<String, Object> metadata = Map.of("queueSize", eventQueue.size());
        return CompletableFuture.completedFuture(SendResult.success(name(), metadata));
    }
}
