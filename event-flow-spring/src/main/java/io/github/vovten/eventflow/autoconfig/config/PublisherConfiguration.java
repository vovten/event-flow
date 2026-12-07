package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.OutTransportFactory;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.SpringEventPublisherBuilder;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherOptions;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.util.BlockingTaskExecutor;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.stream.Collectors.joining;

/**
 * Auto-configuration for event publisher.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "event-flow", name = "enabled", havingValue = "true")
public class PublisherConfiguration {

    private static final Logger log = LoggerFactory.getLogger(PublisherConfiguration.class);

    private final EventFlowProperties properties;
    private final Map<String, OutTransportFactory> publisherTransportFactories;

    public PublisherConfiguration(EventFlowProperties properties,
                                  List<OutTransportFactory> publisherTransportFactories) {
        this.properties = properties;
        this.publisherTransportFactories = TransportFactories.collect(publisherTransportFactories);
        log.info("Registered publisher transport factories: {}", this.publisherTransportFactories.keySet());
    }

    /**
     * Creates the shared bounded executor for blocking publisher-side database
     * tasks.
     * <p>
     * The executor is used for lifecycle-store updates and for after-commit
     * transactional/outbox dispatch. Its single concurrency limit is configured
     * by {@code event-flow.publisher.db-executor.parallelism}. Define a custom
     * {@code BlockingTaskExecutor} bean to replace it.
     *
     * @return shared executor for blocking publisher database tasks
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher", name = "enabled", havingValue = "true")
    public BlockingTaskExecutor dbTaskExecutor() {
        int parallelism = properties.getPublisher().getDbExecutor().getParallelism();
        log.info("Configured publisher DB executor parallelism: {}", parallelism);
        return new BlockingTaskExecutor(parallelism);
    }

    /**
     * Creates event publisher with all configured channels.
     *
     * @param eventChannels list of event channels to configure
     * @param eventStore    optional event store for persistent publishing (auto-injected)
     * @param lifecycleRepository optional transactional lifecycle repository (auto-injected)
     * @param lifecycleResolver   optional lifecycle resolver (auto-injected); the standard
     *                            resolver is used when absent
     * @param dbTaskExecutor      shared executor for blocking publisher database tasks
     * @param ackWriteBatcherProvider optional batcher for ack and publish-result writes
     * @return configured event publisher
     * @throws IllegalStateException if no channels are configured, or lifecycle is
     *                               enabled but service-name is not configured
     */
    @Bean
    @ConditionalOnMissingBean(name = "eventPublisher")
    @ConditionalOnProperty(prefix = "event-flow.publisher", name = "enabled", havingValue = "true")
    public EventPublisher eventPublisher(List<EventChannel> eventChannels,
                                         @Autowired(required = false) EventStore eventStore,
                                         @Autowired(required = false) LifecycleRepository lifecycleRepository,
                                         @Autowired(required = false) LifecycleResolver lifecycleResolver,
                                         BlockingTaskExecutor dbTaskExecutor,
                                         ObjectProvider<AckWriteBatcher> ackWriteBatcherProvider) {
        if (eventChannels.isEmpty()) {
            log.warn("""

                   ╔═════════════════════════════════════════════════════════════╗
                   ║ Event Flow Publisher enabled but no channels configured     ║
                   ║ To enable event publishing, add at least one channel:       ║
                   ╚═════════════════════════════════════════════════════════════╝
                    event-flow:
                      publisher:
                        enabled: true
                        channels:
                          - name: internal
                            transports:
                              - name: local-queue
                    Available transport types: {}
                    """, publisherTransportFactories.keySet());
            throw new IllegalStateException(
                    "event-flow.publisher.channels must contain at least one channel when "
                            + "event-flow.publisher.enabled=true");
        }
        logInfo(eventChannels);
        EventFlowProperties.PublisherConfig publisherConfig = properties.getPublisher();
        validateRetryCombination(publisherConfig);

        // Use Spring-aware builder
        SpringEventPublisherBuilder builder = SpringEventPublisherBuilder.create(eventChannels);
        builder.dbTaskExecutor(dbTaskExecutor);
        builder.publishResultBatcher(ackWriteBatcherProvider.getIfAvailable());

        // Apply a custom lifecycle resolver when the application declares one
        if (lifecycleResolver != null) {
            builder.lifecycleResolver(lifecycleResolver);
            log.debug("Using custom lifecycle resolver: {}", lifecycleResolver.getClass().getName());
        }

        // Apply retry if enabled
        var retry = publisherConfig.getRetry();
        if (retry.isEnabled()) {
            builder.retryable(retry.getMaxAttempts(), retry.getInitialDelay(),
                    retry.getMultiplier(), retry.getJitter());
        }

        // Apply transactional if enabled
        if (publisherConfig.isTransactional()) {
            builder.transactional();
            builder.outboxEnabled(publisherConfig.isOutboxEnabled());
        }

        // Apply logging if enabled
        var loggingConfig = publisherConfig.getLogging();
        if (loggingConfig.isEnabled()) {
            builder.loggable(loggingConfig.getMaxPayloadLength(),
                    Set.copyOf(loggingConfig.getExcludedEvents()),
                    loggingConfig.getLogLevels());
        }

        // Apply lifecycle-aware publishing via the builder.
        // When outbox mode is enabled (transactional + lifecycle), lifecycle intent is persisted
        // in the business transaction and dispatch is deferred until after commit (no polling on happy path).
        // When outbox mode is disabled, legacy transactional behavior is used.
        if (eventStore != null && publisherConfig.getLifecycle().isEnabled()) {
            String service = publisherConfig.getLifecycle().getServiceName();
            if (StringUtils.isEmpty(service)) {
                throw new IllegalStateException(
                        "event-flow.publisher.lifecycle.service-name must be configured when lifecycle tracking is enabled");
            }
            EventLifecyclePublisher.InsertStrategy insertStrategy = EventLifecyclePublisher.InsertStrategy.fromConfig(
                    publisherConfig.getLifecycle().getStore().getInsertStrategy());
            builder.insertStrategy(insertStrategy);
            log.debug("Lifecycle event store insert strategy: {}", insertStrategy);
            var delivery = publisherConfig.getLifecycle().getRetry().getDelivery();
            if (lifecycleRepository != null && delivery.isEnabled()) {
                builder.lifecycleAware(eventStore, lifecycleRepository,
                        new EventLifecyclePublisherOptions(
                                delivery.isRequireAcceptedAck(), delivery.getRetryDelay()));
                log.info("Configured EventPublisher with retry-aware EventLifecyclePublisher "
                        + "(service: {}, requireAcceptedAck: {})",
                        service, delivery.isRequireAcceptedAck());
            } else {
                builder.lifecycleAware(eventStore);
                log.info("Configured EventPublisher with EventLifecyclePublisher (service: {})", service);
            }
            builder.service(service);
        }

        EventPublisher publisher = builder.build();

        log.info("Built EventPublisher with configuration: channels={}, retry={}, lifecycle={}, customDecorators={}",
                eventChannels.size(),
                retry.isEnabled() ? "enabled" : "disabled",
                publisherConfig.getLifecycle().isEnabled() ? "enabled" : "disabled",
                "0"
        );
        return publisher;
    }

    /**
     * Rejects a configuration that combines immediate in-memory publisher
     * retries with durable lifecycle retries.
     * <p>
     * The two mechanisms multiply the publish duration: an in-memory campaign
     * can run for several transport timeouts, while the retry watchdog and the
     * durable claim lease assume publish attempts bounded by their own
     * timeouts. Combining them makes a live publish look stuck and causes
     * duplicate publish campaigns for the same event.
     *
     * @param publisherConfig publisher configuration to validate
     * @throws IllegalStateException when both mechanisms are enabled
     */
    static void validateRetryCombination(EventFlowProperties.PublisherConfig publisherConfig) {
        var lifecycle = publisherConfig.getLifecycle();
        var lifecycleRetry = lifecycle.getRetry();
        boolean durableRetryEnabled = lifecycle.isEnabled()
                && (lifecycleRetry.getDelivery().isEnabled()
                    || lifecycleRetry.getProcessing().isEnabled());
        if (publisherConfig.getRetry().isEnabled() && durableRetryEnabled) {
            throw new IllegalStateException("""
                    event-flow.publisher.retry.enabled cannot be combined with
                    event-flow.publisher.lifecycle.retry.delivery.enabled or
                    event-flow.publisher.lifecycle.retry.processing.enabled.
                    Durable lifecycle retries already cover publish failures; the
                    in-memory retry layer multiplies the publish campaign duration
                    and makes the watchdog/claim timeouts fire while the event is
                    still being published. Disable publisher.retry.enabled or the
                    durable retry domain.""");
        }
    }

    private static void logInfo(List<EventChannel> eventChannels) {
        String msg = "Configuring EventPublisher with {} channels: {}";
        String channelNames = eventChannels.stream().map(EventChannel::name).collect(joining(", "));
        log.info(msg, eventChannels.size(), channelNames);
    }

}
