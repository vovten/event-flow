package io.github.vovten.eventflow.autoconfig.transport.outgoing;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import io.github.vovten.eventflow.transport.OutTransport;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

import java.lang.reflect.Field;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that the {@code properties} map of a transport configuration reaches
 * the underlying Kafka producer for both outgoing Kafka transport types.
 *
 * @since 1.5.0
 */
class KafkaOutTransportPropertiesPassthroughTest {

    private final EventSerializerFactory serializerFactory = new EventSerializerFactory();
    private final DefaultListableBeanFactory beanFactory = new DefaultListableBeanFactory();

    @Test
    @DisplayName("kafka transport forwards 'properties' to the producer")
    void kafkaTransportForwardsProperties() throws Exception {
        KafkaOutTransportFactory factory =
                new KafkaOutTransportFactory(serializerFactory, beanFactory);

        OutTransport transport = factory.createPublisher(config());

        Properties originals = producerOriginals(transport);
        assertThat(originals.getProperty("client.id")).isEqualTo("orders-producer");
        assertThat(originals.getProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG)).isEqualTo("lz4");
        assertThat(originals.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("localhost:9092");
    }

    @Test
    @DisplayName("broadcast-kafka transport forwards 'properties' to the producer")
    void broadcastTransportForwardsProperties() throws Exception {
        BroadcastKafkaOutTransportFactory factory =
                new BroadcastKafkaOutTransportFactory(serializerFactory, beanFactory);

        OutTransport transport = factory.createPublisher(config());

        Properties originals = producerOriginals(transport);
        assertThat(originals.getProperty("client.id")).isEqualTo("orders-producer");
        assertThat(originals.getProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG)).isEqualTo("lz4");
        assertThat(originals.getProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("localhost:9092");
    }

    @Test
    @DisplayName("An empty 'properties' map keeps the library producer defaults")
    void emptyPropertiesKeepDefaults() throws Exception {
        KafkaOutTransportFactory factory =
                new KafkaOutTransportFactory(serializerFactory, beanFactory);
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setName("kafka");
        config.setServers("localhost:9092");
        config.setTopics("events");

        OutTransport transport = factory.createPublisher(config);

        Properties originals = producerOriginals(transport);
        // Nothing user-supplied: only the defaults built by the transport are present.
        assertThat(originals.getProperty("client.id")).isNull();
        assertThat(originals.getProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG)).isEqualTo("snappy");
        assertThat(originals.getProperty(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
    }

    private EventFlowProperties.TransportConfig config() {
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setName("kafka");
        config.setServers("localhost:9092");
        config.setTopics("events");
        Map<String, String> properties = new LinkedHashMap<>();
        properties.put("client.id", "orders-producer");
        properties.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        config.setProperties(properties);
        return config;
    }

    /**
     * Reads the original (pre-defaulting) properties the producer was built from,
     * which is exactly what the configuration contributed.
     */
    private Properties producerOriginals(OutTransport transport) throws Exception {
        Field producerField = findField(transport.getClass(), "producer");
        producerField.setAccessible(true);
        KafkaProducer<?, ?> producer = (KafkaProducer<?, ?>) producerField.get(transport);
        Field configField = KafkaProducer.class.getDeclaredField("producerConfig");
        configField.setAccessible(true);
        Object producerConfig = configField.get(producer);
        Properties originals = new Properties();
        originals.putAll(((org.apache.kafka.common.config.AbstractConfig) producerConfig).originals());
        return originals;
    }

    private Field findField(Class<?> type, String name) throws NoSuchFieldException {
        Class<?> current = type;
        while (current != null) {
            try {
                return current.getDeclaredField(name);
            } catch (NoSuchFieldException e) {
                current = current.getSuperclass();
            }
        }
        throw new NoSuchFieldException(name);
    }
}
