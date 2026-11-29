package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.incoming.KafkaInTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.incoming.LocalQueueInTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.outgoing.BroadcastKafkaOutTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.outgoing.KafkaOutTransportFactory;
import io.github.vovten.eventflow.autoconfig.transport.outgoing.LocalQueueOutTransportFactory;
import io.github.vovten.eventflow.metrics.EventFlowMetrics;
import io.github.vovten.eventflow.metrics.MicrometerEventFlowMetrics;
import io.github.vovten.eventflow.serialization.EventSerializerFactory;
import io.github.vovten.eventflow.transport.DefaultLocalQueueProvider;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;

import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Auto-configuration for common components: executor service and local-queue transports.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@Configuration(proxyBeanMethods = false)
@DependsOn("serializerRegistrationComplete")
@ConditionalOnProperty(prefix = "event-flow", name = "enabled", havingValue = "true")
public class CommonConfiguration {

    private static final Logger log = LoggerFactory.getLogger(CommonConfiguration.class);

    private final EventFlowProperties properties;

    public CommonConfiguration(EventFlowProperties properties) {
        this.properties = properties;
    }

    /**
     * Creates executor service for async event delivery.
     * <p>
     * Uses virtual threads by default for optimal I/O-bound performance.
     *
     * @return executor service for dispatcher
     */
    @Bean("dispatcherExecutor")
    public ExecutorService dispatcherExecutor() {
        log.info("Creating dispatcher executor with virtual threads");
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    /**
     * Creates metrics facade for event-flow internals.
     * <p>
     * Uses a {@link MicrometerEventFlowMetrics} when a {@code MeterRegistry}
     * bean is available (e.g. Spring Boot Actuator), and the {@link EventFlowMetrics#NOOP}
     * facade otherwise, so applications without Micrometer are unaffected.
     * The {@code @ConditionalOnClass} guard keeps this method from being
     * resolved when Micrometer is not on the classpath.
     *
     * @param meterRegistry provider of the optional Micrometer registry
     * @return metrics facade, never null
     */
    @Bean
    @ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
    public EventFlowMetrics eventFlowMetrics(ObjectProvider<MeterRegistry> meterRegistry) {
        MeterRegistry registry = meterRegistry.getIfAvailable();
        if (registry == null) {
            log.info("No MeterRegistry bean found, event-flow metrics are disabled");
            return EventFlowMetrics.NOOP;
        }
        log.info("Wiring event-flow metrics to MeterRegistry");
        return new MicrometerEventFlowMetrics(registry);
    }

    /**
     * Creates queue provider for local-queue transports with configured capacity.
     * Uses capacity from first configured transport or default value.
     * Always created to support local-queue transports even when event-flow is disabled.
     * <p>
     * Validates first that every local-queue publisher transport has a
     * dispatcher transport with the same name. Publisher and dispatcher sides
     * are matched by name through the queue provider; a publisher side without
     * a dispatcher consumer means events are enqueued forever and never
     * delivered, which fails fast here instead.
     *
     * @param metrics optional metrics facade; when the metrics bean is absent
     *                (no Micrometer on the classpath), the no-op facade is used
     * @return queue provider for local-queue transports
     */
    @Bean
    @ConditionalOnMissingBean
    public DefaultLocalQueueProvider queueProvider(ObjectProvider<EventFlowMetrics> metrics) {
        validateLocalQueueHasConsumer();
        int capacity = properties.getDispatcher().getTransports().stream()
                .filter(config -> "local-queue".equalsIgnoreCase(config.getName()))
                .findFirst()
                .map(EventFlowProperties.TransportConfig::getCapacity)
                .orElse(1000);
        log.info("Creating QueueProvider with capacity: {}", capacity);
        return new DefaultLocalQueueProvider(capacity, metrics.getIfAvailable(() -> EventFlowMetrics.NOOP));
    }

    /**
     * Validates that every local-queue publisher transport name has a matching
     * dispatcher transport. Capacity equality is validated separately when
     * publisher transports are created (see {@code ChannelConfiguration}).
     */
    private void validateLocalQueueHasConsumer() {
        Set<String> dispatcherNames = localQueueTransportNames(
                properties.getDispatcher().getTransports().stream());
        Set<String> publisherNames = localQueueTransportNames(
                properties.getPublisher().getChannels().stream()
                        .flatMap(channel -> channel.getTransports().stream()));
        publisherNames.forEach(name -> {
            if (!dispatcherNames.contains(name)) {
                throw new IllegalStateException(
                        "Publisher channel declares local-queue transport '" + name
                                + "' but the dispatcher declares no local-queue transport with this name; "
                                + "events published to it would never be consumed. "
                                + "Add a matching dispatcher local-queue transport "
                                + "or remove the publisher transport.");
            }
        });
    }

    private Set<String> localQueueTransportNames(Stream<EventFlowProperties.TransportConfig> transports) {
        return transports
                .map(EventFlowProperties.TransportConfig::getName)
                .filter(name -> "local-queue".equalsIgnoreCase(name))
                .collect(Collectors.toSet());
    }

    /**
     * Creates factory for local-queue publisher transports.
     *
     * @param queueProvider queue provider for local-queue transports
     * @param metrics       optional metrics facade; falls back to the no-op facade
     * @return local-queue publisher transport factory
     */
    @Bean
    public LocalQueueOutTransportFactory localQueuePublisherTransportFactory(
            DefaultLocalQueueProvider queueProvider, ObjectProvider<EventFlowMetrics> metrics) {
        return new LocalQueueOutTransportFactory(queueProvider, metrics.getIfAvailable(() -> EventFlowMetrics.NOOP));
    }

    /**
     * Creates factory for local-queue dispatcher transports.
     *
     * @param queueProvider queue provider for local-queue transports
     * @return local-queue dispatcher transport factory
     */
    @Bean
    public LocalQueueInTransportFactory localQueueDispatcherTransportFactory(DefaultLocalQueueProvider queueProvider) {
        return new LocalQueueInTransportFactory(queueProvider);
    }

    /**
     * Creates factory for Kafka publisher transports.
     *
     * @param serializerFactory serializer factory for creating event serializers
     * @param beanFactory       Spring bean factory for resolving custom {@code bean:} key resolvers
     * @return Kafka publisher transport factory
     */
    @Bean
    public KafkaOutTransportFactory kafkaPublisherTransportFactory(EventSerializerFactory serializerFactory,
                                                                   BeanFactory beanFactory) {
        return new KafkaOutTransportFactory(serializerFactory, beanFactory);
    }

    /**
     * Creates factory for Kafka dispatcher transports.
     *
     * @param serializerFactory serializer factory for creating event serializers
     * @return Kafka dispatcher transport factory
     */
    @Bean
    public KafkaInTransportFactory kafkaDispatcherTransportFactory(EventSerializerFactory serializerFactory) {
        return new KafkaInTransportFactory(serializerFactory);
    }

    /**
     * Creates factory for broadcast Kafka publisher transports.
     *
     * @param serializerFactory serializer factory for creating event serializers
     * @param beanFactory       Spring bean factory for resolving custom {@code bean:} key resolvers
     * @return broadcast Kafka publisher transport factory
     */
    @Bean
    public BroadcastKafkaOutTransportFactory broadcastKafkaPublisherTransportFactory(EventSerializerFactory serializerFactory,
                                                                                    BeanFactory beanFactory) {
        return new BroadcastKafkaOutTransportFactory(serializerFactory, beanFactory);
    }
}
