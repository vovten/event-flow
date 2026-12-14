package io.github.vovten.eventflow.autoconfig.transport;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the Kafka client property passthrough.
 *
 * @since 2.0.0
 */
class KafkaClientPropertiesTest {

    @Test
    @DisplayName("Producer properties contain the user map on top of bootstrap servers")
    void producerPropertiesContainUserMap() {
        EventFlowProperties.TransportConfig config = configWith(Map.of(
                "security.protocol", "SASL_SSL",
                "sasl.mechanism", "SCRAM-SHA-512",
                "max.request.size", "2097152"));

        Properties props = KafkaClientProperties.forProducer(config);

        assertThat(props.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("broker-1:9093");
        assertThat(props.getProperty("security.protocol")).isEqualTo("SASL_SSL");
        assertThat(props.getProperty("sasl.mechanism")).isEqualTo("SCRAM-SHA-512");
        assertThat(props.getProperty("max.request.size")).isEqualTo("2097152");
    }

    @Test
    @DisplayName("bootstrap.servers from 'servers' wins over a value in the properties map")
    void bootstrapServersIsAuthoritative() {
        EventFlowProperties.TransportConfig config = configWith(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "ignored:9092"));

        Properties props = KafkaClientProperties.forProducer(config);

        assertThat(props.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("broker-1:9093");
    }

    @Test
    @DisplayName("Consumer properties drop group.id so 'consumer-group' stays authoritative")
    void consumerPropertiesDropGroupId() {
        EventFlowProperties.TransportConfig config = configWith(Map.of(
                "group.id", "forged-group",
                "security.protocol", "SASL_SSL"));

        Properties props = KafkaClientProperties.forConsumer(config);

        assertThat(props.getProperty("group.id")).isNull();
        assertThat(props.getProperty("security.protocol")).isEqualTo("SASL_SSL");
        assertThat(props.getProperty("bootstrap.servers")).isEqualTo("broker-1:9093");
    }

    @Test
    @DisplayName("Consumer bootstrap.servers from 'servers' wins over a value in the properties map")
    void consumerBootstrapServersIsAuthoritative() {
        EventFlowProperties.TransportConfig config = configWith(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "ignored:9092"));

        Properties props = KafkaClientProperties.forConsumer(config);

        assertThat(props.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("broker-1:9093");
    }

    @Test
    @DisplayName("An empty properties map leaves the defaults untouched")
    void emptyMapIsANoOp() {
        EventFlowProperties.TransportConfig config = configWith(Map.of());

        Properties props = KafkaClientProperties.forProducer(config);

        assertThat(props).hasSize(1);
        assertThat(props.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("broker-1:9093");
    }

    @Test
    @DisplayName("A null value in the properties map fails fast with a clear message")
    void nullValueFailsFast() {
        Map<String, String> broken = new LinkedHashMap<>();
        broken.put("sasl.jaas.config", null);
        EventFlowProperties.TransportConfig config = configWith(broken);

        assertThatThrownBy(() -> KafkaClientProperties.forProducer(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("sasl.jaas.config");
    }

    @Test
    @DisplayName("User properties are copied, not shared with the configuration object")
    void userPropertiesAreCopied() {
        EventFlowProperties.TransportConfig config = configWith(Map.of("security.protocol", "SSL"));

        Properties props = KafkaClientProperties.forProducer(config);
        props.setProperty("security.protocol", "PLAINTEXT");

        assertThat(config.getProperties()).containsEntry("security.protocol", "SSL");
    }

    private EventFlowProperties.TransportConfig configWith(Map<String, String> properties) {
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setName("kafka");
        config.setServers("broker-1:9093");
        config.setTopics("events");
        config.setProperties(new LinkedHashMap<>(properties));
        return config;
    }
}
