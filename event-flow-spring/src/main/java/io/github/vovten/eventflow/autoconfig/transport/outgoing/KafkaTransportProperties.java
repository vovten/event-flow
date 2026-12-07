package io.github.vovten.eventflow.autoconfig.transport.outgoing;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.util.Properties;

/**
 * Builds Kafka producer properties from the transport configuration.
 */
final class KafkaTransportProperties {

    private KafkaTransportProperties() {
    }

    /**
     * Copies user-supplied Kafka producer properties and applies the configured
     * bootstrap servers.
     * <p>
     * The explicit {@code servers} field wins over a duplicate
     * {@code bootstrap.servers} entry so a single canonical value is validated
     * and used.
     *
     * @param config transport configuration
     * @return producer properties
     */
    static Properties from(EventFlowProperties.TransportConfig config) {
        Properties properties = new Properties();
        if (config.getProperties() != null) {
            properties.putAll(config.getProperties());
        }
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.getServers());
        return properties;
    }
}
