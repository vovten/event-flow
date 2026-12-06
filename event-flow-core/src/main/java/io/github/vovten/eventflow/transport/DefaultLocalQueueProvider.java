package io.github.vovten.eventflow.transport;

import io.github.vovten.eventflow.event.Event;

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
public class DefaultLocalQueueProvider {

    private final int capacity;
    private final Map<String, BlockingDeque<Event>> queues;

    /**
     * Creates provider with queue of specified capacity.
     *
     * @param capacity queue capacity
     */
    public DefaultLocalQueueProvider(int capacity) {
        this.capacity = capacity;
        this.queues = new ConcurrentHashMap<>();
    }

    /**
     * Gets the queue for the given transport, creating it on demand.
     *
     * @param transportName transport name
     * @return event queue
     */
    public BlockingDeque<Event> getQueue(String transportName) {
        return queues.computeIfAbsent(transportName, k -> new LinkedBlockingDeque<>(capacity));
    }

    /**
     * Checks whether a queue already exists for the given transport.
     *
     * @param transportName transport name
     * @return true if the transport has a queue
     */
    public boolean hasTransport(String transportName) {
        return queues.containsKey(transportName);
    }
}
