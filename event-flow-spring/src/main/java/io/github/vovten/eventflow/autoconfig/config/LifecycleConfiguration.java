package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.autoconfig.EventFlowProperties.LifecyclePublisherConfig;
import io.github.vovten.eventflow.lifecycle.ack.AckDbBatchingOptions;
import io.github.vovten.eventflow.lifecycle.ack.AckHandler;
import io.github.vovten.eventflow.lifecycle.ack.AckHandlerOptions;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.DeliveryRetryOptions;
import io.github.vovten.eventflow.lifecycle.retry.DeliveryRetryScheduler;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.ManualRetryFlagBridge;
import io.github.vovten.eventflow.lifecycle.retry.ManualRetryFlagOptions;
import io.github.vovten.eventflow.lifecycle.retry.ProcessingRetryOptions;
import io.github.vovten.eventflow.lifecycle.retry.ProcessingRetryScheduler;
import io.github.vovten.eventflow.lifecycle.retry.RetrySchedulerSupport;
import io.github.vovten.eventflow.lifecycle.retry.RetryWatchdog;
import io.github.vovten.eventflow.lifecycle.retry.RetryWatchdogOptions;
import io.github.vovten.eventflow.lifecycle.retry.store.EventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.store.InMemoryEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.repository.memory.InMemoryLifecycleRepository;
import io.github.vovten.eventflow.lifecycle.retry.store.jdbc.JdbcEventRetryStore;
import io.github.vovten.eventflow.lifecycle.retry.repository.jdbc.JdbcLifecycleRepository;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.PersistOnlyEventPublisher;
import io.github.vovten.eventflow.lifecycle.EventCleanupScheduler;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.db.JdbcEventStore;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * Auto-configuration for lifecycle-aware event publishing and lifecycle tracking.
 * <p>
 * Provides the following beans when {@code event-flow.publisher.lifecycle.enabled=true}:
 * <ul>
 *   <li>{@link EventStore} — resolves user-defined custom {@link EventStore} beans
 *       by the configured {@code store.type}, or creates a built-in implementation</li>
 *   <li>{@link AckHandler} — processes lifecycle ack events (SuccessAck/FailureAck)</li>
 * </ul>
 * <p>
 * Built-in store types:
 * <ul>
 *   <li>{@code "db"} — {@link io.github.vovten.eventflow.lifecycle.store.db.JdbcEventStore} (requires DataSource, schema auto-init)</li>
 *   <li>{@code "in-memory"} — {@link InMemoryEventStore} (non-persistent, for testing)</li>
 * </ul>
 * <p>
 * Custom stores: define a {@code @Bean EventStore} and set {@code store.type}
 * to match its {@link EventStore#getType()}. The bean will be auto-discovered
 * and returned by {@link #eventStore(ObjectProvider, ObjectProvider)}.
 * <p>
 * The {@link EventPublisher} from {@link PublisherConfiguration} is automatically
 * wrapped in an {@link io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher}
 * when lifecycle-aware publishing is enabled.
 * <p>
 * JDBC lifecycle components receive the application {@link DataSource} wrapped in
 * a {@link TransactionAwareDataSourceProxy}. After-commit publishing still runs
 * while the transaction connection is bound to the thread, so store access during
 * {@code afterCommit} reuses that connection instead of requesting a second one
 * from the pool. This prevents pool starvation with a small connection pool.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "event-flow.publisher.lifecycle", name = "enabled", havingValue = "true")
public class LifecycleConfiguration {

    private static final Logger log = LoggerFactory.getLogger(LifecycleConfiguration.class);

    private final EventFlowProperties properties;

    public LifecycleConfiguration(EventFlowProperties properties) {
        this.properties = properties;
    }

    /**
     * Resolves the active {@link EventStore} for the configured {@code store.type}.
     * <p>
     * Resolution order:
     * <ol>
     *   <li>If a user-defined {@code @Bean EventStore} matches {@code store.type},
     *       that bean is returned directly</li>
     *   <li>If {@code store.type} is {@code "in-memory"}, creates {@link InMemoryEventStore}</li>
     *   <li>Otherwise (default {@code "db"}), creates {@link JdbcEventStore} if a
     *       {@link DataSource} is available</li>
     * </ol>
     * <p>
     * Marked as {@link Primary @Primary} so this bean is used for injection into
     * {@link AckHandler} and other consumers.
     *
     * @param customStores       provider for user-defined EventStore beans
     * @param dataSourceProvider provider for optional DataSource
     * @return the event store for the configured type
     * @throws IllegalStateException if no matching custom store is found and the
     *                               built-in type ("db") has no DataSource available
     */
    @Bean
    @Primary
    public EventStore eventStore(
            ObjectProvider<List<EventStore>> customStores,
            ObjectProvider<DataSource> dataSourceProvider) {
        String type = properties.getPublisher().getLifecycle().getStore().getType();
        List<EventStore> stores = customStores.getIfAvailable();
        if (stores != null) {
            for (EventStore store : stores) {
                if (type.equals(store.getType())) {
                    log.info("Matched custom EventStore: type='{}'", type);
                    return store;
                }
            }
        }
        if ("in-memory".equals(type)) {
            log.warn("Using InMemoryEventStore — event data is NOT persisted across restarts");
            return new InMemoryEventStore();
        }
        if (!"db".equals(type)) {
            throw new IllegalStateException(
                    "Unknown store.type '" + type + "'. Allowed values: 'db', 'in-memory', "
                            + "or the type of a custom EventStore bean.");
        }
        DataSource dataSource = transactionAwareDataSource(dataSourceProvider);
        if (dataSource != null) {
            LifecyclePublisherConfig.StoreConfig cfg = properties.getPublisher().getLifecycle().getStore();
            log.info("Creating JdbcEventStore: table={}, autoInit={}", cfg.getTableName(), cfg.isAutoInitSchema());
            return new JdbcEventStore(dataSource, cfg.getTableName(), cfg.isAutoInitSchema());
        }
        throw new IllegalStateException(
                "store.type is '" + type + "' but no DataSource available. " +
                "Either configure a DataSource, set store.type to 'in-memory', " +
                "or define a custom @Bean EventStore with type '" + type + "'.");
    }

    /**
     * Creates the durable retry store.
     *
     * @param eventStore          the active event store
     * @param dataSourceProvider  optional DataSource
     * @return the retry store
     * @throws IllegalStateException if the event store is JDBC without a DataSource or is custom
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnExpression("${event-flow.publisher.lifecycle.retry.delivery.enabled:false} "
            + "or ${event-flow.publisher.lifecycle.retry.processing.enabled:false}")
    public EventRetryStore eventRetryStore(EventStore eventStore,
                                           ObjectProvider<DataSource> dataSourceProvider) {
        if (eventStore instanceof JdbcEventStore) {
            DataSource dataSource = transactionAwareDataSource(dataSourceProvider);
            if (dataSource == null) {
                throw new IllegalStateException(
                        "Durable retry requires a DataSource when the event store is JDBC");
            }
            String tableName = properties.getPublisher().getLifecycle().getRetry().getTableName();
            boolean autoInit = properties.getPublisher().getLifecycle().getStore().isAutoInitSchema();
            log.info("Creating JdbcEventRetryStore: table={}, autoInit={}", tableName, autoInit);
            return new JdbcEventRetryStore(dataSource, tableName, autoInit);
        }
        if (eventStore instanceof InMemoryEventStore) {
            log.warn("Using InMemoryEventRetryStore — retry rows are NOT persisted");
            return new InMemoryEventRetryStore();
        }
        throw new IllegalStateException(
                "Durable retry requires a built-in EventStore; custom stores must provide "
                        + "their own LifecycleRepository");
    }

    /**
     * Creates the transactional lifecycle repository.
     *
     * @param eventStore         the active event store
     * @param retryStore         the durable retry store
     * @param dataSourceProvider optional DataSource
     * @return the lifecycle repository
     * @throws IllegalStateException if the configured stores are not a built-in pair
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnExpression("${event-flow.publisher.lifecycle.retry.delivery.enabled:false} "
            + "or ${event-flow.publisher.lifecycle.retry.processing.enabled:false}")
    public LifecycleRepository lifecycleRepository(EventStore eventStore,
                                                   EventRetryStore retryStore,
                                                   ObjectProvider<DataSource> dataSourceProvider) {
        if (eventStore instanceof JdbcEventStore jdbcEventStore
                && retryStore instanceof JdbcEventRetryStore jdbcRetryStore) {
            DataSource dataSource = transactionAwareDataSource(dataSourceProvider);
            if (dataSource == null) {
                throw new IllegalStateException(
                        "JdbcLifecycleRepository requires a DataSource");
            }
            return new JdbcLifecycleRepository(dataSource, jdbcEventStore, jdbcRetryStore);
        }
        if (eventStore instanceof InMemoryEventStore
                && retryStore instanceof InMemoryEventRetryStore) {
            return new InMemoryLifecycleRepository(eventStore, retryStore);
        }
        throw new IllegalStateException(
                "Durable retry requires a built-in EventStore and EventRetryStore pair");
    }

    /**
     * Creates the shared scheduler support.
     *
     * @param retryStore          the durable retry store
     * @param lifecycleRepository the transactional lifecycle repository
     * @return the scheduler support
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnExpression("${event-flow.publisher.lifecycle.retry.delivery.enabled:false} "
            + "or ${event-flow.publisher.lifecycle.retry.processing.enabled:false}")
    public RetrySchedulerSupport retrySchedulerSupport(EventRetryStore retryStore,
                                                       LifecycleRepository lifecycleRepository) {
        return new RetrySchedulerSupport(retryStore, lifecycleRepository,
                "retry-scheduler-" + UUID.randomUUID());
    }

    /**
     * Creates the delivery retry scheduler.
     *
     * @param support                   shared scheduler support
     * @param eventStore                the event store holding payloads
     * @param dispatchPublisherProvider the dispatch-capable publisher (polling outbox mode)
     * @param publisherProvider         the application publisher used for re-publishing
     *                                  when no dispatch-capable bean exists
     * @return the delivery retry scheduler
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher.lifecycle.retry.delivery", name = "enabled",
            havingValue = "true")
    public DeliveryRetryScheduler deliveryRetryScheduler(
            RetrySchedulerSupport support,
            EventStore eventStore,
            @Qualifier("dispatchEventPublisher") ObjectProvider<EventPublisher> dispatchPublisherProvider,
            ObjectProvider<EventPublisher> publisherProvider) {
        EventFlowProperties.PublisherRetryConfig retry =
                properties.getPublisher().getLifecycle().getRetry();
        EventFlowProperties.DeliveryConfig delivery = retry.getDelivery();
        log.info("Creating DeliveryRetryScheduler: interval={}, ackTimeout={}, retryDelay={}, "
                        + "multiplier={}, jitter={}, maxRetryDelay={}, maxRetries={}, batchSize={}, "
                        + "payloadRetryThreshold={}",
                retry.getInterval(), retry.getAckTimeout(), delivery.getRetryDelay(),
                delivery.getMultiplier(), delivery.getJitter(), delivery.getMaxRetryDelay(),
                delivery.getMaxRetries(), retry.getBatchSize(), retry.getPayloadRetryThreshold());
        return new DeliveryRetryScheduler(support, eventStore,
                requirePublisher(dispatchPublisherProvider, publisherProvider),
                new DeliveryRetryOptions(requireService(), retry.getInterval(),
                        retry.getAckTimeout(), delivery.getRetryDelay(),
                        delivery.getMultiplier(), delivery.getJitter(),
                        delivery.getMaxRetryDelay(), delivery.getMaxRetries(),
                        retry.getBatchSize(), retry.getPayloadRetryThreshold()));
    }

    /**
     * Creates the durable processing retry scheduler.
     * <p>
     * The publisher executes the retry decision carried by {@code FailureAck};
     * it does not read the dispatcher policy.
     *
     * @param support                   shared scheduler support
     * @param eventStore                the event store holding payloads
     * @param dispatchPublisherProvider the dispatch-capable publisher (polling outbox mode)
     * @param publisherProvider         the application publisher used for re-publishing
     *                                  when no dispatch-capable bean exists
     * @return the processing retry scheduler
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher.lifecycle.retry.processing", name = "enabled",
            havingValue = "true")
    public ProcessingRetryScheduler processingRetryScheduler(
            RetrySchedulerSupport support,
            EventStore eventStore,
            @Qualifier("dispatchEventPublisher") ObjectProvider<EventPublisher> dispatchPublisherProvider,
            ObjectProvider<EventPublisher> publisherProvider) {
        EventFlowProperties.PublisherRetryConfig retry =
                properties.getPublisher().getLifecycle().getRetry();
        EventFlowProperties.ProcessingConfig processing = retry.getProcessing();
        log.info("Creating ProcessingRetryScheduler: interval={}, ackTimeout={}, retryDelay={}, "
                        + "multiplier={}, jitter={}, maxRetryDelay={}, maxAttempts={}, batchSize={}, "
                        + "payloadRetryThreshold={}",
                retry.getInterval(), retry.getAckTimeout(), processing.getDefaultDelay(),
                processing.getMultiplier(), processing.getJitter(), processing.getMaxDelay(),
                processing.getMaxAttempts(), retry.getBatchSize(), retry.getPayloadRetryThreshold());
        return new ProcessingRetryScheduler(support, eventStore,
                requirePublisher(dispatchPublisherProvider, publisherProvider),
                new ProcessingRetryOptions(requireService(), retry.getInterval(),
                        retry.getAckTimeout(), processing.getDefaultDelay(),
                        processing.getMultiplier(), processing.getJitter(),
                        processing.getMaxDelay(), processing.getMaxAttempts(),
                        retry.getBatchSize(), retry.getPayloadRetryThreshold()));
    }

    /**
     * Creates the watchdog for missing acknowledgments.
     *
     * @param eventStore the event store to scan
     * @param retryStore the durable retry store
     * @return the retry watchdog
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnExpression("${event-flow.publisher.lifecycle.retry.delivery.enabled:false} "
            + "or ${event-flow.publisher.lifecycle.retry.processing.enabled:false}")
    public RetryWatchdog retryWatchdog(EventStore eventStore, EventRetryStore retryStore) {
        EventFlowProperties.PublisherRetryConfig retry =
                properties.getPublisher().getLifecycle().getRetry();
        Duration newEventTimeout = retry.getNewEventTimeout() != null
                ? retry.getNewEventTimeout()
                : retry.getAckTimeout().multipliedBy(2);
        return new RetryWatchdog(eventStore, retryStore,
                new RetryWatchdogOptions(requireService(), retry.getInterval(),
                        retry.getAckTimeout(), retry.getAckTimeout(), newEventTimeout,
                        retry.getBatchSize(), retry.getDelivery().isEnabled(),
                        retry.getProcessing().isEnabled()));
    }

    /**
     * Creates the bridge that turns the legacy manual retry flag into durable
     * retry rows.
     * <p>
     * The bridge is active when at least one retry domain is enabled. It is a
     * no-op when both domains are disabled, matching the "manual retry is
     * inspected, not scheduled" contract of that mode.
     *
     * @param eventStore the event store to scan
     * @param repository the transactional lifecycle facade
     * @return the manual retry flag bridge
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher.lifecycle.retry.manual-flag",
            name = "enabled", havingValue = "true", matchIfMissing = true)
    @ConditionalOnExpression("${event-flow.publisher.lifecycle.retry.delivery.enabled:false} "
            + "or ${event-flow.publisher.lifecycle.retry.processing.enabled:false}")
    public ManualRetryFlagBridge manualRetryFlagBridge(EventStore eventStore,
                                                       LifecycleRepository repository) {
        EventFlowProperties.PublisherRetryConfig retry =
                properties.getPublisher().getLifecycle().getRetry();
        EventFlowProperties.ManualFlagConfig manualFlag = retry.getManualFlag();
        Duration interval = manualFlag.getInterval() != null
                ? manualFlag.getInterval() : retry.getInterval();
        int batchSize = manualFlag.getBatchSize() != null
                ? manualFlag.getBatchSize() : retry.getBatchSize();
        log.info("Creating ManualRetryFlagBridge: interval={}, batchSize={}, "
                        + "deliveryEnabled={}, processingEnabled={}",
                interval, batchSize, retry.getDelivery().isEnabled(),
                retry.getProcessing().isEnabled());
        return new ManualRetryFlagBridge(eventStore, repository,
                new ManualRetryFlagOptions(requireService(), interval, batchSize,
                        retry.getDelivery().isEnabled(), retry.getProcessing().isEnabled()));
    }

    /**
     * Creates the ack write batcher when ack DB batching is enabled.
     * <p>
     * The batcher is only created when the active repository is a
     * {@link JdbcLifecycleRepository} whose dialect returns reliable batch
     * update counts. For an in-memory repository or a dialect such as MySQL
     * with rewritten batches, the method returns {@code null} and
     * acknowledgments stay synchronous: batching would add queue latency
     * without reducing the number of database round trips or without a
     * trustworthy "applied" signal.
     *
     * @param repositoryProvider optional transactional lifecycle repository
     * @return the batcher, or {@code null} when batching is not supported
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher.lifecycle.ack-db-batching",
            name = "enabled", havingValue = "true", matchIfMissing = true)
    public AckWriteBatcher ackWriteBatcher(
            ObjectProvider<LifecycleRepository> repositoryProvider) {
        EventFlowProperties.LifecyclePublisherConfig.AckDbBatchingConfig config =
                properties.getPublisher().getLifecycle().getAckDbBatching();
        if (!config.isEnabled()) {
            return null;
        }
        LifecycleRepository repository = repositoryProvider.getIfAvailable();
        if (!(repository instanceof JdbcLifecycleRepository jdbcRepository)) {
            log.debug("ack-db-batching is enabled but the lifecycle repository is not JDBC; "
                    + "acknowledgments stay synchronous");
            return null;
        }
        if (!jdbcRepository.supportsBatchUpdateCounts()) {
            log.info("ack-db-batching is enabled but the active JDBC dialect does not return "
                    + "reliable batch update counts; acknowledgments stay synchronous");
            return null;
        }
        log.info("Creating AckWriteBatcher: maxBatchSize={}, flushInterval={}, "
                        + "queueCapacity={}, workers={}",
                config.getMaxBatchSize(), config.getFlushInterval(),
                config.getQueueCapacity(), config.getWorkers());
        return new AckWriteBatcher(repository, new AckDbBatchingOptions(
                config.getMaxBatchSize(), config.getFlushInterval(),
                config.getQueueCapacity(), config.getWorkers()));
    }

    /**
     * Creates the ack handler that updates event lifecycle status upon receiving
     * {@code SuccessAck} / {@code FailureAck} acknowledgments.
     * <p>
     * This bean implements {@code EventSubscriber} and is automatically discovered
     * by the {@code SpringEventSubscriberRegistry}.
     *
     * @param eventStore          the event store to update
     * @param repositoryProvider  optional transactional lifecycle repository
     * @param retryStoreProvider  optional durable retry store
     * @param batcherProvider     optional ack write batcher
     * @return the ack handler
     * @throws IllegalStateException if service-name is not configured
     */
    @Bean
    @ConditionalOnMissingBean
    public AckHandler ackHandler(EventStore eventStore,
                                 ObjectProvider<LifecycleRepository> repositoryProvider,
                                 ObjectProvider<EventRetryStore> retryStoreProvider,
                                 ObjectProvider<AckWriteBatcher> batcherProvider) {
        String service = requireService();
        LifecycleRepository repository = repositoryProvider.getIfAvailable();
        EventRetryStore retryStore = retryStoreProvider.getIfAvailable();
        AckWriteBatcher batcher = batcherProvider.getIfAvailable();
        log.info("Creating AckHandler with service: {}", service);
        EventFlowProperties.PublisherRetryConfig retry =
                properties.getPublisher().getLifecycle().getRetry();
        EventFlowProperties.ProcessingConfig processing = retry.getProcessing();
        if (repository != null && retryStore != null) {
            return new AckHandler(repository, retryStore, service,
                    new AckHandlerOptions(processing.isEnabled(),
                            processing.getDefaultDelay(), processing.getMaxDelay(),
                            retry.getAckTimeout(), processing.getMaxAttempts()), batcher);
        }
        // Durable retries are disabled, but acknowledgments must still follow the
        // "processing disabled" contract: a terminal FailureAck leaves the event
        // in FAILED, not DEAD, and DEAD is never produced without a retry row.
        // An in-memory retry context keeps the same AckHandler transitions without
        // creating durable retry rows or requiring the event_retry table.
        log.info("Creating retry-aware AckHandler with in-memory retry context "
                + "(durable retries disabled)");
        EventRetryStore inMemoryRetryStore = new InMemoryEventRetryStore();
        LifecycleRepository inMemoryRepository =
                new InMemoryLifecycleRepository(eventStore, inMemoryRetryStore);
        return new AckHandler(inMemoryRepository, inMemoryRetryStore, service,
                new AckHandlerOptions(processing.isEnabled(),
                        processing.getDefaultDelay(), processing.getMaxDelay(),
                        retry.getAckTimeout(), processing.getMaxAttempts()), null);
    }

    /**
     * Creates the event cleanup scheduler.
     * <p>
     * Periodically deletes old terminal events (HANDLED, UNDEFINED) from
     * the event store to prevent unbounded growth.
     *
     * @param eventStore         the event store to clean up
     * @param retryStoreProvider optional durable retry store
     * @return the cleanup scheduler
     */
    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "event-flow.publisher.lifecycle.cleanup", name = "enabled",
            havingValue = "true")
    public EventCleanupScheduler eventCleanupScheduler(
            EventStore eventStore,
            ObjectProvider<EventRetryStore> retryStoreProvider) {
        LifecyclePublisherConfig.CleanupConfig cleanup = properties.getPublisher().getLifecycle().getCleanup();
        log.info("Creating EventCleanupScheduler: interval={}, maxAge={}, batchSize={}, pause={}, "
                        + "deadLetterMaxAge={}",
                cleanup.getInterval(), cleanup.getMaxAge(), cleanup.getBatchSize(),
                cleanup.getPauseBetweenBatches(), cleanup.getDeadLetterMaxAge());
        EventRetryStore retryStore = retryStoreProvider.getIfAvailable();
        if (retryStore != null) {
            return new EventCleanupScheduler(
                    eventStore,
                    cleanup.getInterval(),
                    cleanup.getMaxAge(),
                    cleanup.getBatchSize(),
                    cleanup.getPauseBetweenBatches(),
                    retryStore,
                    cleanup.getDeadLetterMaxAge()
            );
        }
        return new EventCleanupScheduler(
                eventStore,
                cleanup.getInterval(),
                cleanup.getMaxAge(),
                cleanup.getBatchSize(),
                cleanup.getPauseBetweenBatches()
        );
    }

    /**
     * Returns the application DataSource wrapped so that JDBC access inside an
     * active Spring transaction reuses the transaction-bound connection.
     * <p>
     * The lifecycle stores are created by this configuration and would otherwise
     * call {@code DataSource.getConnection()} directly, requesting a second
     * connection during {@code afterCommit} and exhausting a small pool. The
     * wrapper is transparent outside a transaction.
     *
     * @param dataSourceProvider provider for the application DataSource
     * @return the transaction-aware DataSource, or {@code null} when none is available
     */
    private static DataSource transactionAwareDataSource(ObjectProvider<DataSource> dataSourceProvider) {
        DataSource dataSource = dataSourceProvider.getIfAvailable();
        if (dataSource == null || dataSource instanceof TransactionAwareDataSourceProxy) {
            return dataSource;
        }
        return new TransactionAwareDataSourceProxy(dataSource);
    }

    private String requireService() {
        String service = properties.getPublisher().getLifecycle().getServiceName();
        if (StringUtils.isEmpty(service)) {
            throw new IllegalStateException(
                    "event-flow.publisher.lifecycle.service-name must be configured when lifecycle tracking is enabled"
            );
        }
        return service;
    }

    /**
     * Resolves the publisher used by retry schedulers to re-publish stored events.
     * <p>
     * Polling outbox mode exposes two publisher beans: the application-facing
     * persist-only chain (must never re-publish — it would re-persist stored
     * events instead of dispatching them) and the dispatch-capable chain. Prefer
     * the named dispatch bean; fall back to the single publisher bean of
     * immediate mode.
     *
     * @param dispatchPublisherProvider qualified provider of the dispatch-capable publisher
     * @param publisherProvider         provider of application publisher beans
     * @return the publisher used for re-publishing
     * @throws IllegalStateException when no publisher bean can be resolved, or the
     *         resolvable one is the persist-only application publisher
     */
    private EventPublisher requirePublisher(ObjectProvider<EventPublisher> dispatchPublisherProvider,
                                            ObjectProvider<EventPublisher> publisherProvider) {
        EventPublisher publisher = dispatchPublisherProvider.getIfAvailable();
        if (publisher == null) {
            publisher = publisherProvider.getIfUnique();
        }
        if (publisher instanceof PersistOnlyEventPublisher) {
            throw new IllegalStateException(
                    "Durable retry cannot re-publish through the persist-only application publisher: "
                            + "ensure event-flow.publisher.outbox-mode=polling is set as an environment "
                            + "property so the dispatchEventPublisher bean is created");
        }
        if (publisher == null) {
            throw new IllegalStateException(
                    "Durable retry requires an EventPublisher bean; enable event-flow.publisher");
        }
        return publisher;
    }
}
