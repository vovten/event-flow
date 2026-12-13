package io.github.vovten.eventflow.autoconfig.transport.incoming;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.InTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.KafkaClientProperties;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import io.github.vovten.eventflow.transport.InTransport;
import io.github.vovten.eventflow.transport.incoming.KafkaInTransport;

import java.time.Duration;

/**
 * Factory for creating Kafka-based dispatcher event transports.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class KafkaInTransportFactory implements InTransportFactory {

    private final EventSerializerFactory serializerFactory;

    public KafkaInTransportFactory(EventSerializerFactory serializerFactory) {
        this.serializerFactory = serializerFactory;
    }

    @Override
    public String getType() {
        return "kafka";
    }

    @Override
    public InTransport createDispatcher(EventFlowProperties.TransportConfig config) {
        validate(config);
        return new KafkaInTransport(
            KafkaClientProperties.forConsumer(config),
            config.getTopics(),
            config.getConsumerGroup(),
            serializerFactory,
            config.getMaxInFlightRecordsPerPartition(),
            config.getMaxBufferedRecordsPerPartition(),
            config.getCommitTimeout()
        );
    }

    /**
     * Create Kafka transport with custom serializer factory.
     *
     * @param config transport configuration
     * @param serializerFactory serializer factory to use
     * @return Kafka transport
     */
    public InTransport createDispatcher(EventFlowProperties.TransportConfig config,
                                        EventSerializerFactory serializerFactory) {
        validate(config);
        return new KafkaInTransport(
            KafkaClientProperties.forConsumer(config),
            config.getTopics(),
            config.getConsumerGroup(),
            serializerFactory,
            config.getMaxInFlightRecordsPerPartition(),
            config.getMaxBufferedRecordsPerPartition(),
            config.getCommitTimeout()
        );
    }

    @Override
    public void validate(EventFlowProperties.TransportConfig config) {
        if (config.getServers() == null) {
            throw new IllegalStateException(
                    "Kafka transport requires 'servers' configuration (e.g., 'localhost:9092' or 'kafka1:9092,kafka2:9092')"
            );
        }
        if (config.getTopics() == null) {
            throw new IllegalStateException(
                    "Kafka transport requires topics configuration"
            );
        }
        Duration commitTimeout = config.getCommitTimeout();
        if (commitTimeout == null || commitTimeout.isNegative() || commitTimeout.isZero()) {
            throw new IllegalStateException(
                    "Kafka transport requires a positive 'commit-timeout'"
            );
        }
        int maxInFlight = config.getMaxInFlightRecordsPerPartition();
        if (maxInFlight <= 0) {
            throw new IllegalStateException(
                    "Kafka transport requires a positive 'max-in-flight-records-per-partition'"
            );
        }
        if (config.getMaxBufferedRecordsPerPartition() < maxInFlight) {
            throw new IllegalStateException(
                    "'max-buffered-records-per-partition' must be >= 'max-in-flight-records-per-partition'"
            );
        }
        KafkaClientProperties.warnIfPlaintextToRemoteBroker(config, "Kafka consumer");
        KafkaClientProperties.warnIfTlsWithoutTruststore(config, "Kafka consumer");
    }
}
