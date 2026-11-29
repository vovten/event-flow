package io.github.vovten.eventflow.autoconfig.transport.outgoing;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.OutTransportFactory;
import io.github.vovten.eventflow.metrics.EventFlowMetrics;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.outgoing.LocalQueueOutTransport;

/**
 * Factory for creating local-queue publisher event transports.
 * <p>
 * Uses a shared {@link DefaultLocalQueueProvider} for all local-queue transports.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class LocalQueueOutTransportFactory implements OutTransportFactory {

    private final DefaultLocalQueueProvider queueProvider;
    private final EventFlowMetrics metrics;

    public LocalQueueOutTransportFactory(DefaultLocalQueueProvider queueProvider) {
        this(queueProvider, EventFlowMetrics.NOOP);
    }

    /**
     * Creates the factory with queue provider and metrics.
     *
     * @param queueProvider shared queue provider for local-queue transports
     * @param metrics       metrics facade for enqueue/reject counters
     */
    public LocalQueueOutTransportFactory(DefaultLocalQueueProvider queueProvider, EventFlowMetrics metrics) {
        this.queueProvider = queueProvider;
        this.metrics = metrics;
    }

    @Override
    public String getName() {
        return "local-queue";
    }

    @Override
    public OutTransport createPublisher(EventFlowProperties.TransportConfig config) {
        validate(config);
        return new LocalQueueOutTransport(queueProvider.getQueue(config.getName()), metrics);
    }

    @Override
    public void validate(EventFlowProperties.TransportConfig config) {
        // Local-queue transport requires no additional configuration
    }
}
