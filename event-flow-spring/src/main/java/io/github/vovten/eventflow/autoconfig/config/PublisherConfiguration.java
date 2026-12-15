package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.transport.OutTransportFactory;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.MicrometerPublishFailureListener;
import io.github.vovten.eventflow.publisher.OutboxMode;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.publisher.SpringEventPublisherBuilder;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherOptions;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.util.BlockingTaskExecutor;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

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
     * Creates the startup channel-configuration validator.
     * <p>
     * The validator is always created; the {@code off} mode is handled inside
     * {@code afterSingletonsInstantiated()} (no {@code null} bean). The handler
     * registry is resolved lazily there — resolving it in this factory method
     * would force-early-initialize the registry and risk
     * {@code BeanCurrentlyInCreationException} when registry beans depend on
     * other beans.
     *
     * @param eventChannels      configured channel beans
     * @param applicationContext context used for lazy registry resolution
     * @return the channel configuration validator
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher", name = "enabled", havingValue = "true")
    public ChannelConfigurationValidator channelConfigurationValidator(
            List<EventChannel> eventChannels,
            ApplicationContext applicationContext) {
        return new ChannelConfigurationValidator(eventChannels,
                () -> resolveHandlerRegistry(applicationContext),
                properties.getPublisher().getChannelValidation());
    }

    /**
     * Resolves the handler registry used for channel validation.
     * <p>
     * Called lazily from {@code ChannelConfigurationValidator.afterSingletonsInstantiated()},
     * not during bean creation. Prefers the composite registry bean named
     * {@code eventHandlerRegistry}, then any single {@code EventHandlerRegistry}
     * bean. Returns {@code null} when the module runs without a dispatcher, so
     * publisher-only setups still start.
     *
     * @param applicationContext context to inspect
     * @return handler registry or {@code null} when none is available
     */
    private static EventHandlerRegistry resolveHandlerRegistry(
            ApplicationContext applicationContext) {
        if (applicationContext.containsBean("eventHandlerRegistry")) {
            return applicationContext.getBean("eventHandlerRegistry", EventHandlerRegistry.class);
        }
        return applicationContext.getBeanProvider(EventHandlerRegistry.class).getIfUnique();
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
     * @param publishFailureListenerProvider optional publish-failure listener provider
     * @return configured event publisher
     * @throws IllegalStateException if lifecycle is enabled but service-name is not configured,
     *         or {@code outbox-mode=polling} lacks its lifecycle/delivery-retry prerequisites
     */
    @Bean
    @Primary
    @ConditionalOnMissingBean(name = "eventPublisher")
    @ConditionalOnProperty(prefix = "event-flow.publisher", name = "enabled", havingValue = "true")
    public EventPublisher eventPublisher(List<EventChannel> eventChannels,
                                         @Autowired(required = false) EventStore eventStore,
                                         @Autowired(required = false) LifecycleRepository lifecycleRepository,
                                         @Autowired(required = false) LifecycleResolver lifecycleResolver,
                                         BlockingTaskExecutor dbTaskExecutor,
                                         ObjectProvider<AckWriteBatcher> ackWriteBatcherProvider,
                                         ObjectProvider<PublishFailureListener> publishFailureListenerProvider) {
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
            return null;
        }
        logInfo(eventChannels);
        EventFlowProperties.PublisherConfig publisherConfig = properties.getPublisher();
        validateOutboxConfiguration(publisherConfig);
        var retry = publisherConfig.getRetry();

        SpringEventPublisherBuilder builder = basePublisherBuilder(eventChannels, publisherConfig,
                eventStore, lifecycleRepository, lifecycleResolver, dbTaskExecutor,
                ackWriteBatcherProvider.getIfAvailable());
        builder.publishFailureListener(publishFailureListenerProvider.getIfAvailable());
        if (publisherConfig.isTransactional()) {
            builder.transactional();
        }
        builder.outboxEnabled(publisherConfig.isOutboxEnabled());
        builder.outboxMode(publisherConfig.getOutboxMode());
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
     * Creates the dispatch-capable publisher used by the retry schedulers in
     * {@code outbox-mode=polling}.
     * <p>
     * The application-facing publisher in polling mode is
     * {@link io.github.vovten.eventflow.publisher.PersistOnlyEventPublisher}: handing
     * it to the schedulers would make them re-persist stored events instead of
     * dispatching them. This bean builds the full dispatch chain (channels, retry,
     * logging, lifecycle) without any transaction wrapper — schedulers run outside
     * business transactions and must dispatch, not persist.
     *
     * @param eventChannels           configured channel beans
     * @param eventStore              optional event store for lifecycle publishing
     * @param lifecycleRepository     optional transactional lifecycle repository
     * @param lifecycleResolver       optional custom lifecycle resolver
     * @param dbTaskExecutor          shared executor for blocking publisher database tasks
     * @param ackWriteBatcherProvider optional batcher for ack and publish-result writes
     * @param publishFailureListenerProvider optional publish-failure listener provider
     * @return the dispatch-capable publisher for relay re-publishing
     */
    @Bean
    @ConditionalOnMissingBean(name = "dispatchEventPublisher")
    @ConditionalOnProperty(prefix = "event-flow.publisher", name = "outbox-mode", havingValue = "polling")
    public EventPublisher dispatchEventPublisher(List<EventChannel> eventChannels,
                                                 @Autowired(required = false) EventStore eventStore,
                                                 @Autowired(required = false) LifecycleRepository lifecycleRepository,
                                                 @Autowired(required = false) LifecycleResolver lifecycleResolver,
                                                 BlockingTaskExecutor dbTaskExecutor,
                                                 ObjectProvider<AckWriteBatcher> ackWriteBatcherProvider,
                                                 ObjectProvider<PublishFailureListener> publishFailureListenerProvider) {
        logInfo(eventChannels);
        // No transactional/outbox decoration: schedulers run outside business
        // transactions and need the plain dispatch chain.
        SpringEventPublisherBuilder builder = basePublisherBuilder(eventChannels, properties.getPublisher(),
                eventStore, lifecycleRepository, lifecycleResolver, dbTaskExecutor,
                ackWriteBatcherProvider.getIfAvailable());
        builder.publishFailureListener(publishFailureListenerProvider.getIfAvailable());
        return builder.build();
    }

    /**
     * Assembles the publisher builder chain shared by the application-facing and the
     * dispatch-capable publishers: channels, database executor, ack batcher, resolver,
     * publish retry, logging and lifecycle-awareness. Transactional/outbox decoration
     * is intentionally left to the caller — only the application-facing publisher may
     * carry it; the dispatch chain must stay a plain dispatch chain.
     *
     * @param eventChannels       configured channels
     * @param publisherConfig     publisher configuration
     * @param eventStore          lifecycle store, or null when lifecycle is disabled
     * @param lifecycleRepository transactional lifecycle repository, or null
     * @param lifecycleResolver   custom lifecycle resolver, or null
     * @param dbTaskExecutor      shared executor for blocking database tasks
     * @param ackWriteBatcher     optional ack/publish-result batcher
     * @return the configured builder, without transactional decoration
     * @throws IllegalStateException if lifecycle is enabled but service-name is not configured
     */
    private SpringEventPublisherBuilder basePublisherBuilder(List<EventChannel> eventChannels,
                                                             EventFlowProperties.PublisherConfig publisherConfig,
                                                             EventStore eventStore,
                                                             LifecycleRepository lifecycleRepository,
                                                             LifecycleResolver lifecycleResolver,
                                                             BlockingTaskExecutor dbTaskExecutor,
                                                             AckWriteBatcher ackWriteBatcher) {
        SpringEventPublisherBuilder builder = SpringEventPublisherBuilder.create(eventChannels);
        builder.dbTaskExecutor(dbTaskExecutor);
        builder.publishResultBatcher(ackWriteBatcher);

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

        // Apply logging if enabled
        var loggingConfig = publisherConfig.getLogging();
        if (loggingConfig.isEnabled()) {
            builder.loggable(loggingConfig.getMaxPayloadLength(),
                    Set.copyOf(loggingConfig.getExcludedEvents()),
                    loggingConfig.getLogLevels())
                    .defaultLogLevel(loggingConfig.getDefaultLevel());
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
        return builder;
    }

    /**
     * Validates the outbox configuration at startup.
     * <p>
     * {@code outbox-mode=polling} is an explicit choice that cannot function without
     * its prerequisites: a missing lifecycle store or delivery retry would silently
     * stop delivering events, so those combinations fail fast. Degraded immediate-mode
     * configurations keep working (default configurations must not break startup) and
     * are reported as warnings instead.
     *
     * @param publisherConfig publisher configuration to validate
     * @throws IllegalStateException when polling mode lacks the lifecycle store or
     *         the delivery-retry relay it depends on
     */
    private void validateOutboxConfiguration(EventFlowProperties.PublisherConfig publisherConfig) {
        var lifecycleConfig = publisherConfig.getLifecycle();
        var retryConfig = lifecycleConfig.getRetry();
        if (publisherConfig.getOutboxMode() == OutboxMode.POLLING) {
            if (!publisherConfig.isOutboxEnabled()) {
                log.warn("event-flow.publisher.outbox-mode=polling is ignored: "
                        + "event-flow.publisher.outbox-enabled=false disables outbox publishing");
            } else {
                if (!lifecycleConfig.isEnabled()) {
                    throw new IllegalStateException(
                            "event-flow.publisher.outbox-mode=polling requires "
                                    + "event-flow.publisher.lifecycle.enabled=true: persist-only publishing "
                                    + "writes the relay's rows through the lifecycle store");
                }
                if (!retryConfig.getDelivery().isEnabled()) {
                    throw new IllegalStateException(
                            "event-flow.publisher.outbox-mode=polling requires "
                                    + "event-flow.publisher.lifecycle.retry.delivery.enabled=true: "
                                    + "in polling mode the delivery retry scheduler is the only delivery path");
                }
            }
        }
        if (publisherConfig.isTransactional() && publisherConfig.isOutboxEnabled()
                && !lifecycleConfig.isEnabled()) {
            log.warn("event-flow.publisher.outbox-enabled=true has no effect: "
                    + "event-flow.publisher.lifecycle.enabled=false — the publisher falls back to "
                    + "plain transactional deferral without durable intent in the business transaction");
        }
        boolean outboxEffective = publisherConfig.isTransactional() && publisherConfig.isOutboxEnabled()
                && lifecycleConfig.isEnabled();
        if (outboxEffective && !retryConfig.getDelivery().isEnabled()
                && !retryConfig.getProcessing().isEnabled()) {
            log.warn("Crash-window insurance is off: neither delivery nor processing retry is enabled — "
                    + "events persisted in the business transaction but not dispatched before a crash "
                    + "will not be recovered");
        }
    }

    private static void logInfo(List<EventChannel> eventChannels) {
        String msg = "Configuring EventPublisher with {} channels: {}";
        String channelNames = eventChannels.stream().map(EventChannel::name).collect(joining(", "));
        log.info(msg, eventChannels.size(), channelNames);
    }

    /**
     * Publish-failure metrics wiring: registers the Micrometer-backed
     * {@link PublishFailureListener} when Micrometer is on the classpath.
     * Without Micrometer the whole configuration is skipped (publishers keep the
     * no-op behavior); without a {@code MeterRegistry} bean the listener is
     * created in no-op mode. Applications may replace the listener with their own
     * {@link PublishFailureListener} bean.
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(MeterRegistry.class)
    static class PublishMetricsConfiguration {

        /**
         * Creates the Micrometer publish-failure listener.
         *
         * @param meterRegistryProvider meter registry provider, empty when the
         *                              application defines no registry
         * @return the listener, no-op without a registry
         */
        @Bean
        @ConditionalOnMissingBean(PublishFailureListener.class)
        PublishFailureListener publishFailureListener(ObjectProvider<MeterRegistry> meterRegistryProvider) {
            return new MicrometerPublishFailureListener(meterRegistryProvider.getIfAvailable());
        }
    }
}
