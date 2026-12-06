package io.github.vovten.eventflow.autoconfig.transport.outgoing;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;

/**
 * Shared required-field validation for the Kafka transport factories.
 */
final class KafkaTransportValidation {

    private KafkaTransportValidation() {
    }

    /**
     * Validates the fields required by every Kafka transport.
     *
     * @param config        transport configuration
     * @param transportName human-readable transport name used in error messages
     * @throws IllegalStateException when a required field is missing
     */
    static void validateRequiredFields(EventFlowProperties.TransportConfig config, String transportName) {
        if (config.getServers() == null) {
            throw new IllegalStateException(
                    transportName + " transport requires 'servers' configuration "
                            + "(e.g., 'localhost:9092' or 'kafka1:9092,kafka2:9092')"
            );
        }
        if (config.getTopics() == null) {
            throw new IllegalStateException(
                    transportName + " transport requires topics configuration"
            );
        }
    }
}
