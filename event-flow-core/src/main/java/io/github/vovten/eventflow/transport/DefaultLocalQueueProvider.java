package io.github.vovten.eventflow.transport;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.metrics.EventFlowMetrics;

import java.util.Map;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingDeque;

/**
 * Default queue provider for local-queue transports.
 * <p>
 * Maintains separate queues for each transport name, creating them on demand.
 * All queues are bounded with the same capacity specified at provider creation.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class DefaultLocalQueueProvider implements LocalQueueProvider {

    private final int capacity;
    private final EventFlowMetrics metrics;
    private final Map<String, BlockingDeque<Event>> queues;

    /**
     * Creates provider with queue of specified capacity.
     *
     * @param capacity queue capacity
     */
    public DefaultLocalQueueProvider(int capacity) {
        this(capacity, EventFlowMetrics.NOOP);
    }

    /**
     * Creates provider with queue of specified capacity and metrics.
     * <p>
     * The {@code queue.size} gauge is registered once per transport name when
     * the queue is created; out- and in-transports sharing a name share both
     * the deque and the gauge.
     *
     * @param capacity queue capacity
     * @param metrics  metrics facade for the queue size gauge
     */
    public DefaultLocalQueueProvider(int capacity, EventFlowMetrics metrics) {
        this.capacity = capacity;
        this.metrics = metrics;
        this.queues = new ConcurrentHashMap<>();
    }

    @Override
    public BlockingDeque<Event> getQueue(String transportName) {
        return queues.computeIfAbsent(transportName, name -> {
            BlockingDeque<Event> queue = new LinkedBlockingDeque<>(capacity);
            metrics.registerQueueSize(name, queue::size);
            return queue;
        });
    }

    @Override
    public boolean hasTransport(String transportName) {
        return queues.containsKey(transportName);
    }
}
