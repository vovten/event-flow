package io.github.vovten.eventflow.autoconfig.transport.incoming;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import io.github.vovten.eventflow.transport.InTransport;
import io.github.vovten.eventflow.transport.incoming.KafkaInTransport;
import io.github.vovten.eventflow.transport.incoming.kafka.KafkaOffsetCommitter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for Kafka dispatcher transport factory.
 * @since 1.0.0
 */
class KafkaInTransportFactoryTest {

    private final EventSerializerFactory serializerFactory = new EventSerializerFactory();

    @Test
    @DisplayName("KafkaDispatcherTransportFactory should have correct type")
    void kafkaDispatcherTransportFactoryShouldHaveCorrectType() {
        // given
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);

        // when
        String type = factory.getType();

        // then
        assertThat(type).isEqualTo("kafka");
    }

    @Test
    @DisplayName("KafkaDispatcherTransportFactory should create dispatcher transport")
    void kafkaDispatcherTransportFactoryShouldCreateDispatcherTransport() {
        // given
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);

        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setName("kafka-dispatcher");
        config.setServers("localhost:9092");
        config.setTopics("test-topic");
        config.setConsumerGroup("test-group");

        // when
        InTransport transport = factory.createDispatcher(config);

        // then
        assertThat(transport).isNotNull();
    }

    @Test
    @DisplayName("KafkaDispatcherTransportFactory should throw exception when servers is missing")
    void kafkaDispatcherTransportFactoryShouldThrowExceptionWhenServersIsMissing() {
        // given
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);

        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setTopics("test-topic");

        // when & then
        assertThatThrownBy(() -> factory.validate(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Kafka transport requires 'servers' configuration");
    }

    @Test
    @DisplayName("KafkaDispatcherTransportFactory should throw exception when topics is missing")
    void kafkaDispatcherTransportFactoryShouldThrowExceptionWhenTopicsIsMissing() {
        // given
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);

        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setServers("localhost:9092");

        // when & then
        assertThatThrownBy(() -> factory.validate(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Kafka transport requires topics configuration");
    }

    @Test
    @DisplayName("P1-5: should default the commit timeout to five seconds")
    void shouldUseDefaultCommitTimeout() {
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();

        assertThat(config.getCommitTimeout()).isEqualTo(KafkaOffsetCommitter.DEFAULT_COMMIT_TIMEOUT);
    }

    @Test
    @DisplayName("P1-5: should reject a non-positive commit timeout")
    void shouldRejectNonPositiveCommitTimeout() {
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setServers("localhost:9092");
        config.setTopics("test-topic");
        config.setCommitTimeout(Duration.ZERO);

        assertThatThrownBy(() -> factory.validate(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("commit-timeout");
    }

    @Test
    @DisplayName("P1-5: should create a transport with a custom commit timeout")
    void shouldCreateTransportWithCustomCommitTimeout() {
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setServers("localhost:9092");
        config.setTopics("test-topic");
        config.setCommitTimeout(Duration.ofSeconds(2));

        InTransport transport = factory.createDispatcher(config);

        assertThat(transport).isNotNull();
    }

    @Test
    @DisplayName("P1-4: should use safe default memory limits")
    void shouldUseDefaultMemoryLimits() {
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();

        assertThat(config.getMaxInFlightRecordsPerPartition())
                .isEqualTo(KafkaInTransport.DEFAULT_MAX_IN_FLIGHT_RECORDS_PER_PARTITION);
        assertThat(config.getMaxBufferedRecordsPerPartition())
                .isEqualTo(KafkaInTransport.DEFAULT_MAX_BUFFERED_RECORDS_PER_PARTITION);
    }

    @Test
    @DisplayName("P1-4: should create a transport with custom memory limits")
    void shouldCreateTransportWithCustomMemoryLimits() {
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setServers("localhost:9092");
        config.setTopics("test-topic");
        config.setMaxInFlightRecordsPerPartition(100);
        config.setMaxBufferedRecordsPerPartition(400);

        InTransport transport = factory.createDispatcher(config);

        assertThat(transport).isNotNull();
    }

    @Test
    @DisplayName("P1-4: should reject a non-positive in-flight limit")
    void shouldRejectNonPositiveInFlightLimit() {
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setServers("localhost:9092");
        config.setTopics("test-topic");
        config.setMaxInFlightRecordsPerPartition(0);

        assertThatThrownBy(() -> factory.validate(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("max-in-flight-records-per-partition");
    }

    @Test
    @DisplayName("P1-4: should reject a buffer cap below the in-flight limit")
    void shouldRejectBufferBelowInFlightLimit() {
        KafkaInTransportFactory factory = new KafkaInTransportFactory(serializerFactory);
        EventFlowProperties.TransportConfig config = new EventFlowProperties.TransportConfig();
        config.setServers("localhost:9092");
        config.setTopics("test-topic");
        config.setMaxInFlightRecordsPerPartition(100);
        config.setMaxBufferedRecordsPerPartition(50);

        assertThatThrownBy(() -> factory.validate(config))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("max-buffered-records-per-partition");
    }
}
