package io.github.vovten.eventflow.autoconfig;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySource;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link EventFlowProperties}.
 * @since 1.0.0
 */
class EventFlowPropertiesTest {

    @Test
    @DisplayName("Should load default properties correctly")
    void shouldLoadDefaultPropertiesCorrectly() {
        // given
        Map<String, String> properties = Map.of();
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.isEnabled()).isFalse();
        assertThat(eventFlowProperties.getDispatcher().getListenerPackages()).isEmpty();
        assertThat(eventFlowProperties.getPublisher().isEnabled()).isFalse();
        assertThat(eventFlowProperties.getPublisher().isTransactional()).isTrue();
        assertThat(eventFlowProperties.getPublisher().getRetry().isEnabled()).isFalse();
        assertThat(eventFlowProperties.getPublisher().getRetry().getMaxAttempts()).isEqualTo(3);
        assertThat(eventFlowProperties.getPublisher().getRetry().getInitialDelay()).isEqualTo(Duration.ofMillis(100));
        assertThat(eventFlowProperties.getPublisher().getRetry().getMultiplier()).isEqualTo(2.0);
        assertThat(eventFlowProperties.getPublisher().getRetry().getJitter()).isEqualTo(0.15);
        assertThat(eventFlowProperties.getPublisher().getDbExecutor().getParallelism()).isEqualTo(32);
        assertThat(eventFlowProperties.getPublisher().getChannels()).isEmpty();
        assertThat(eventFlowProperties.getDispatcher().isEnabled()).isFalse();
        assertThat(eventFlowProperties.getDispatcher().getThreadPool().getConcurrencyLimit()).isZero();
        assertThat(eventFlowProperties.getDispatcher().getThreadPool().getOverloadPolicy()).isEqualTo("block");
        assertThat(eventFlowProperties.getDispatcher().getTransports()).isEmpty();
        assertThat(eventFlowProperties.getDispatcher().getIdempotent().isWarnOnDuplicate())
                .as("DEFECT-5.5: the Spring default must match the core builder default")
                .isTrue();
    }

    @Test
    @DisplayName("Should bind processing retry properties")
    void shouldBindProcessingRetryProperties() {
        Map<String, String> properties = Map.ofEntries(
                Map.entry("event-flow.dispatcher.processing-retry.enabled", "false"),
                Map.entry("event-flow.dispatcher.processing-retry.local-retry-cap", "7"),
                Map.entry("event-flow.dispatcher.processing-retry.total-retries", "5"),
                Map.entry("event-flow.dispatcher.processing-retry.local-max-retries", "2"),
                Map.entry("event-flow.dispatcher.processing-retry.initial-delay", "1s"),
                Map.entry("event-flow.dispatcher.processing-retry.multiplier", "3.0"),
                Map.entry("event-flow.dispatcher.processing-retry.max-delay", "10s"),
                Map.entry("event-flow.dispatcher.processing-retry.jitter", "0.25"),
                Map.entry("event-flow.dispatcher.processing-retry.retry-on[0]",
                        "java.util.concurrent.TimeoutException"),
                Map.entry("event-flow.dispatcher.processing-retry.policies.payment.total-retries", "7"),
                Map.entry("event-flow.dispatcher.processing-retry.policies.payment.local-max-retries", "1")
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        var processing = eventFlowProperties.getDispatcher().getProcessingRetry();
        assertThat(processing.isEnabled()).isFalse();
        assertThat(processing.getLocalRetryCap()).isEqualTo(7);
        assertThat(processing.getTotalRetries()).isEqualTo(5);
        assertThat(processing.getLocalMaxRetries()).isEqualTo(2);
        assertThat(processing.getInitialDelay()).isEqualTo(Duration.ofSeconds(1));
        assertThat(processing.getMultiplier()).isEqualTo(3.0);
        assertThat(processing.getMaxDelay()).isEqualTo(Duration.ofSeconds(10));
        assertThat(processing.getJitter()).isEqualTo(0.25);
        assertThat(processing.getRetryOn())
                .containsExactly("java.util.concurrent.TimeoutException");
        assertThat(processing.getPolicies().get("payment").getTotalRetries()).isEqualTo(7);
        assertThat(processing.getPolicies().get("payment").getLocalMaxRetries()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should bind delivery retry properties under publisher lifecycle")
    void shouldBindDeliveryRetryProperties() {
        Map<String, String> properties = Map.ofEntries(
                Map.entry("event-flow.publisher.lifecycle.retry.interval", "10s"),
                Map.entry("event-flow.publisher.lifecycle.retry.ack-timeout", "2m"),
                Map.entry("event-flow.publisher.lifecycle.retry.batch-size", "25"),
                Map.entry("event-flow.publisher.lifecycle.retry.table-name", "custom_retry"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.enabled", "true"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.max-retries", "8"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.retry-delay", "5s"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.multiplier", "3.0"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.jitter", "0.25"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.max-retry-delay", "2m"),
                Map.entry("event-flow.publisher.lifecycle.retry.delivery.require-accepted-ack", "false"),
                Map.entry("event-flow.publisher.lifecycle.retry.processing.enabled", "true"),
                Map.entry("event-flow.publisher.lifecycle.retry.processing.max-attempts", "42"),
                Map.entry("event-flow.publisher.lifecycle.retry.processing.default-delay", "3s"),
                Map.entry("event-flow.publisher.lifecycle.retry.processing.max-delay", "1m"),
                Map.entry("event-flow.publisher.lifecycle.retry.processing.multiplier", "4.0"),
                Map.entry("event-flow.publisher.lifecycle.retry.processing.jitter", "0.1")
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        var retry = eventFlowProperties.getPublisher().getLifecycle().getRetry();
        assertThat(retry.getInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(retry.getAckTimeout()).isEqualTo(Duration.ofMinutes(2));
        assertThat(retry.getBatchSize()).isEqualTo(25);
        assertThat(retry.getTableName()).isEqualTo("custom_retry");

        var delivery = retry.getDelivery();
        assertThat(delivery.isEnabled()).isTrue();
        assertThat(delivery.getMaxRetries()).isEqualTo(8);
        assertThat(delivery.getRetryDelay()).isEqualTo(Duration.ofSeconds(5));
        assertThat(delivery.getMultiplier()).isEqualTo(3.0);
        assertThat(delivery.getJitter()).isEqualTo(0.25);
        assertThat(delivery.getMaxRetryDelay()).isEqualTo(Duration.ofMinutes(2));
        assertThat(delivery.isRequireAcceptedAck()).isFalse();

        var processing = retry.getProcessing();
        assertThat(processing.isEnabled()).isTrue();
        assertThat(processing.getMaxAttempts()).isEqualTo(42);
        assertThat(processing.getDefaultDelay()).isEqualTo(Duration.ofSeconds(3));
        assertThat(processing.getMaxDelay()).isEqualTo(Duration.ofMinutes(1));
        assertThat(processing.getMultiplier()).isEqualTo(4.0);
        assertThat(processing.getJitter()).isEqualTo(0.1);
    }

    @Test
    @DisplayName("Should exclude all lifecycle acks from logging by default")
    void shouldExcludeLifecycleAcksFromLoggingByDefault() {
        EventFlowProperties properties = new EventFlowProperties();

        assertThat(properties.getPublisher().getLogging().getExcludedEvents())
                .containsExactlyInAnyOrder("AcceptedAck", "NoHandlerAck", "SuccessAck", "FailureAck");
        assertThat(properties.getDispatcher().getLogging().getExcludedEvents())
                .containsExactlyInAnyOrder("AcceptedAck", "NoHandlerAck", "SuccessAck", "FailureAck");
    }

    @Test
    @DisplayName("Should default logging default-level to INFO and bind custom values")
    void shouldBindDefaultLogLevel() {
        EventFlowProperties defaults = new EventFlowProperties();
        assertThat(defaults.getPublisher().getLogging().getDefaultLevel()).isEqualTo("INFO");
        assertThat(defaults.getDispatcher().getLogging().getDefaultLevel()).isEqualTo("INFO");

        Map<String, String> properties = Map.of(
                "event-flow.publisher.logging.default-level", "DEBUG",
                "event-flow.dispatcher.logging.default-level", "WARN"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        EventFlowProperties bound = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        assertThat(bound.getPublisher().getLogging().getDefaultLevel()).isEqualTo("DEBUG");
        assertThat(bound.getDispatcher().getLogging().getDefaultLevel()).isEqualTo("WARN");
    }

    @Test
    @DisplayName("Should bind custom publisher configuration")
    void shouldBindCustomPublisherConfiguration() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.publisher.enabled", "false",
                "event-flow.publisher.transactional", "false",
                "event-flow.publisher.retry.enabled", "true",
                "event-flow.publisher.retry.max-attempts", "5",
                "event-flow.publisher.retry.initial-delay", "200ms",
                "event-flow.publisher.retry.multiplier", "3.0",
                "event-flow.publisher.retry.jitter", "0.25"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.getPublisher().isEnabled()).isFalse();
        assertThat(eventFlowProperties.getPublisher().isTransactional()).isFalse();
        assertThat(eventFlowProperties.getPublisher().getRetry().isEnabled()).isTrue();
        assertThat(eventFlowProperties.getPublisher().getRetry().getMaxAttempts()).isEqualTo(5);
        assertThat(eventFlowProperties.getPublisher().getRetry().getInitialDelay()).isEqualTo(Duration.ofMillis(200));
        assertThat(eventFlowProperties.getPublisher().getRetry().getMultiplier()).isEqualTo(3.0);
        assertThat(eventFlowProperties.getPublisher().getRetry().getJitter()).isEqualTo(0.25);
    }

    @Test
    @DisplayName("Should bind publisher db executor parallelism")
    void shouldBindPublisherDbExecutorParallelism() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.publisher.db-executor.parallelism", "12"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.getPublisher().getDbExecutor().getParallelism()).isEqualTo(12);
    }

    @Test
    @DisplayName("Should reject non-positive publisher db executor parallelism")
    void shouldRejectNonPositivePublisherDbExecutorParallelism() {
        EventFlowProperties.DbExecutorConfig config = new EventFlowProperties.DbExecutorConfig();

        assertThatThrownBy(() -> config.setParallelism(0))
                .as("A zero concurrency limit would deadlock every publisher database task")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Should bind custom dispatcher thread pool configuration")
    void shouldBindCustomDispatcherThreadPoolConfiguration() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.dispatcher.enabled", "false",
                "event-flow.dispatcher.thread-pool.concurrency-limit", "8",
                "event-flow.dispatcher.thread-pool.overload-policy", "reject"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.getDispatcher().isEnabled()).isFalse();
        assertThat(eventFlowProperties.getDispatcher().getThreadPool().getConcurrencyLimit()).isEqualTo(8);
        assertThat(eventFlowProperties.getDispatcher().getThreadPool().getOverloadPolicy()).isEqualTo("reject");
    }

    @Test
    @DisplayName("Should bind custom channel configuration")
    void shouldBindCustomChannelConfiguration() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.publisher.channels[0].name", "internal",
                "event-flow.publisher.channels[0].transports[0].name", "local-queue",
                "event-flow.publisher.channels[0].transports[0].capacity", "500",
                "event-flow.publisher.channels[1].name", "external",
                "event-flow.publisher.channels[1].transports[0].name", "kafka",
                "event-flow.publisher.channels[1].transports[0].topics", "events-topic",
                "event-flow.publisher.channels[1].transports[0].servers", "localhost:9092"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.getPublisher().getChannels()).hasSize(2);

        var internalChannel = eventFlowProperties.getPublisher().getChannels().get(0);
        assertThat(internalChannel.getName()).isEqualTo("internal");
        assertThat(internalChannel.getTransports()).hasSize(1);
        assertThat(internalChannel.getTransports().get(0).getName()).isEqualTo("local-queue");
        assertThat(internalChannel.getTransports().get(0).getCapacity()).isEqualTo(500);

        var externalChannel = eventFlowProperties.getPublisher().getChannels().get(1);
        assertThat(externalChannel.getName()).isEqualTo("external");
        assertThat(externalChannel.getTransports()).hasSize(1);
        var kafkaTransport = externalChannel.getTransports().get(0);
        assertThat(kafkaTransport.getName()).isEqualTo("kafka");
        assertThat(kafkaTransport.getTopics()).isEqualTo("events-topic");
        assertThat(kafkaTransport.getServers()).isEqualTo("localhost:9092");
        assertThat(kafkaTransport.getKey()).isEqualTo("none");
    }

    @Test
    @DisplayName("Should bind key strategy on kafka transport")
    void shouldBindKafkaTransportKeyStrategy() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.publisher.channels[0].name", "external",
                "event-flow.publisher.channels[0].transports[0].name", "kafka",
                "event-flow.publisher.channels[0].transports[0].topics", "events-topic",
                "event-flow.publisher.channels[0].transports[0].servers", "localhost:9092",
                "event-flow.publisher.channels[0].transports[0].key", "process-id"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        var kafkaTransport = eventFlowProperties.getPublisher().getChannels().get(0).getTransports().get(0);
        assertThat(kafkaTransport.getKey()).isEqualTo("process-id");
    }

    @Test
    @DisplayName("Should bind arbitrary Kafka client properties on a transport")
    void shouldBindTransportProperties() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.publisher.channels[0].name", "external",
                "event-flow.publisher.channels[0].transports[0].name", "kafka",
                "event-flow.publisher.channels[0].transports[0].topics", "events-topic",
                "event-flow.publisher.channels[0].transports[0].servers", "localhost:9092",
                "event-flow.publisher.channels[0].transports[0].properties.security.protocol", "SASL_SSL",
                "event-flow.publisher.channels[0].transports[0].properties.sasl.mechanism", "SCRAM-SHA-512",
                "event-flow.publisher.channels[0].transports[0].properties.max.request.size", "2097152"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then: native Kafka dotted keys survive binding verbatim
        var kafkaTransport = eventFlowProperties.getPublisher().getChannels().get(0).getTransports().get(0);
        assertThat(kafkaTransport.getProperties())
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                .containsEntry("max.request.size", "2097152");
    }

    @Test
    @DisplayName("Should bind custom dispatcher transports configuration")
    void shouldBindCustomDispatcherTransportsConfiguration() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.dispatcher.transports[0].name", "local-queue",
                "event-flow.dispatcher.transports[0].capacity", "500",
                "event-flow.dispatcher.transports[1].name", "kafka",
                "event-flow.dispatcher.transports[1].topics", "events-topic",
                "event-flow.dispatcher.transports[1].servers", "localhost:9092",
                "event-flow.dispatcher.transports[1].consumerGroup", "custom-group"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.getDispatcher().getTransports()).hasSize(2);

        var localQueueTransport = eventFlowProperties.getDispatcher().getTransports().get(0);
        assertThat(localQueueTransport.getName()).isEqualTo("local-queue");
        assertThat(localQueueTransport.getCapacity()).isEqualTo(500);

        var kafkaTransport = eventFlowProperties.getDispatcher().getTransports().get(1);
        assertThat(kafkaTransport.getName()).isEqualTo("kafka");
        assertThat(kafkaTransport.getTopics()).isEqualTo("events-topic");
        assertThat(kafkaTransport.getServers()).isEqualTo("localhost:9092");
        assertThat(kafkaTransport.getConsumerGroup()).isEqualTo("custom-group");
    }

    @Test
    @DisplayName("Should bind listener-packages property")
    void shouldBindListenerPackagesProperty() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.dispatcher.listener-packages", "com.example.listener"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.getDispatcher().getListenerPackages()).isEqualTo("com.example.listener");
    }

    @Test
    @DisplayName("Should bind enabled property to false")
    void shouldBindEnabledPropertyToFalse() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.enabled", "false"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.isEnabled()).isFalse();
    }

    @Test
    @DisplayName("Should bind lifecycle cleanup defaults correctly")
    void shouldBindLifecycleCleanupDefaults() {
        // given
        Map<String, String> properties = Map.of();
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        var cleanup = eventFlowProperties.getPublisher().getLifecycle().getCleanup();
        assertThat(cleanup.isEnabled()).isFalse();
        assertThat(cleanup.getInterval()).isEqualTo(Duration.ofMinutes(60));
        assertThat(cleanup.getMaxAge()).isEqualTo(Duration.ofDays(7));
        assertThat(cleanup.getBatchSize()).isEqualTo(1000);
        assertThat(cleanup.getPauseBetweenBatches()).isEqualTo(Duration.ofMillis(100));
    }

    @Test
    @DisplayName("Should bind lifecycle cleanup custom configuration")
    void shouldBindLifecycleCleanupCustomConfiguration() {
        // given
        Map<String, String> properties = Map.of(
                "event-flow.publisher.lifecycle.cleanup.enabled", "true",
                "event-flow.publisher.lifecycle.cleanup.interval", "30m",
                "event-flow.publisher.lifecycle.cleanup.max-age", "3d",
                "event-flow.publisher.lifecycle.cleanup.batch-size", "500",
                "event-flow.publisher.lifecycle.cleanup.pause-between-batches", "200ms"
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        var cleanup = eventFlowProperties.getPublisher().getLifecycle().getCleanup();
        assertThat(cleanup.isEnabled()).isTrue();
        assertThat(cleanup.getInterval()).isEqualTo(Duration.ofMinutes(30));
        assertThat(cleanup.getMaxAge()).isEqualTo(Duration.ofDays(3));
        assertThat(cleanup.getBatchSize()).isEqualTo(500);
        assertThat(cleanup.getPauseBetweenBatches()).isEqualTo(Duration.ofMillis(200));
    }

    @Test
    @DisplayName("Should bind complex configuration with all features")
    void shouldBindComplexConfigurationWithAllFeatures() {
        // given
        Map<String, String> properties = Map.ofEntries(
                Map.entry("event-flow.enabled", "true"),
                Map.entry("event-flow.dispatcher.listener-packages", "com.example.listener"),
                Map.entry("event-flow.publisher.enabled", "true"),
                Map.entry("event-flow.publisher.transactional", "true"),
                Map.entry("event-flow.publisher.retry.enabled", "true"),
                Map.entry("event-flow.publisher.retry.max-attempts", "3"),
                Map.entry("event-flow.publisher.channels[0].name", "internal"),
                Map.entry("event-flow.publisher.channels[0].transports[0].name", "local-queue"),
                Map.entry("event-flow.dispatcher.enabled", "true"),
                Map.entry("event-flow.dispatcher.transports[0].name", "local-queue"),
                Map.entry("event-flow.dispatcher.transports[0].capacity", "1000")
        );
        ConfigurationPropertySource source = new MapConfigurationPropertySource(properties);
        Binder binder = new Binder(source);

        // when
        EventFlowProperties eventFlowProperties = binder.bind("event-flow", EventFlowProperties.class)
                .orElseGet(EventFlowProperties::new);

        // then
        assertThat(eventFlowProperties.isEnabled()).isTrue();
        assertThat(eventFlowProperties.getDispatcher().getListenerPackages()).isEqualTo("com.example.listener");
        assertThat(eventFlowProperties.getPublisher().isEnabled()).isTrue();
        assertThat(eventFlowProperties.getPublisher().isTransactional()).isTrue();
        assertThat(eventFlowProperties.getPublisher().getRetry().isEnabled()).isTrue();
        assertThat(eventFlowProperties.getPublisher().getChannels()).hasSize(1);
        assertThat(eventFlowProperties.getDispatcher().isEnabled()).isTrue();
        assertThat(eventFlowProperties.getDispatcher().getTransports()).hasSize(1);
    }
}
