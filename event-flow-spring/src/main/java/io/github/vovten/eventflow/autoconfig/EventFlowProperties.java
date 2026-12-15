package io.github.vovten.eventflow.autoconfig;

import io.github.vovten.eventflow.publisher.OutboxMode;
import io.github.vovten.eventflow.transport.incoming.KafkaInTransport;
import io.github.vovten.eventflow.transport.incoming.kafka.KafkaOffsetCommitter;
import io.github.vovten.eventflow.util.BlockingTaskExecutor;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Configuration properties for Event Flow auto-configuration.
 * <p>
 * Provides flexible configuration for publisher and dispatcher components
 * with the ability to completely disable auto-configuration.
 * <p>
 * <b>Usage example (application.yml):</b>
 * <pre>{@code
 * event-flow:
 *   enabled: true
 *   dispatcher.listener-packages: com.example.listener
 *   publisher:
 *     enabled: true
 *     transactional: true
 *     lifecycle:
 *       enabled: false
 *       service-name: ""
 *       store:
 *         type: db
 *         table-name: event_store
 *         auto-init-schema: true
 *       retry:
 *         interval: 30s
 *         ack-timeout: 5m
 *         batch-size: 100
 *         table-name: event_retry
 *         delivery:
 *           enabled: true
 *           max-retries: 3
 *           retry-delay: 30s
 *           multiplier: 2.0
 *           jitter: 0.5
 *           max-retry-delay: 10m
 *           require-accepted-ack: true
 *         processing:
 *           enabled: true
 *           max-attempts: 100
 *           default-delay: 30s
 *           max-delay: 10m
 *           multiplier: 2.0
 *           jitter: 0.5
 *     retry:
 *       enabled: true
 *       max-attempts: 3
 *       initial-delay: 100ms
 *       multiplier: 2.0
 *       jitter: 0.15
 *     channels:
 *       - name: internal
 *         transports:
 *           - name: local-queue
 *             capacity: 1000
 *       - name: external
 *         transports:
 *           - name: kafka
 *             topics: events-topic
 *             servers: localhost:9092
 *   dispatcher:
 *     enabled: true
 *     lifecycle:
 *       enabled: true
 *     processing-retry:
 *       enabled: true
 *       local-retry-cap: 10
 *       total-retries: 15
 *       local-max-retries: 3
 *       initial-delay: 3s
 *       multiplier: 2.0
 *       max-delay: 10m
 *       jitter: 0.5
 *     idempotent:
 *       enabled: true
 *       ttl: 10m
 *       max-size: 10000
 *       warn-on-duplicate: true
 *     thread-pool:
 *       concurrency-limit: 50
 *       overload-policy: block
 *     transports:
 *       - name: local-queue
 *         capacity: 1000
 *       - name: kafka
 *         topics: events-topic
 *         servers: localhost:9092
 *         consumer-group: event-flow-group
 * }</pre>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@ConfigurationProperties(prefix = "event-flow")
public class EventFlowProperties {

    /**
     * Enable or disable Event Flow auto-configuration completely.
     */
    private boolean enabled = false;

    /**
     * Publisher configuration.
     */
    private PublisherConfig publisher = new PublisherConfig();

    /**
     * Dispatcher configuration.
     */
    private DispatcherConfig dispatcher = new DispatcherConfig();

    /**
     * Serializer registration configuration.
     */
    private SerializationConfig serialization = new SerializationConfig();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public PublisherConfig getPublisher() {
        return publisher;
    }

    public void setPublisher(PublisherConfig publisher) {
        this.publisher = publisher;
    }

    public DispatcherConfig getDispatcher() {
        return dispatcher;
    }

    public void setDispatcher(DispatcherConfig dispatcher) {
        this.dispatcher = dispatcher;
    }

    public SerializationConfig getSerialization() {
        return serialization;
    }

    public void setSerialization(SerializationConfig serialization) {
        this.serialization = serialization;
    }

    /**
     * Serializer registration settings.
     */
    public static class SerializationConfig {

        /**
         * Whether custom serializer beans may replace a built-in serializer
         * (JSON or MessagePack) whose name or code is already registered.
         * Disabled by default: a conflict fails the application startup.
         */
        private boolean overwriteBuiltins = false;

        public boolean isOverwriteBuiltins() {
            return overwriteBuiltins;
        }

        public void setOverwriteBuiltins(boolean overwriteBuiltins) {
            this.overwriteBuiltins = overwriteBuiltins;
        }
    }

    /**
     * Publisher configuration settings.
     */
    public static class PublisherConfig {
        private boolean enabled = false;
        private boolean transactional = true;
        private boolean outboxEnabled = true;

        /**
         * Transactional outbox delivery strategy ({@code event-flow.publisher.outbox-mode}).
         * <p>
         * {@code immediate} (default) persists the intent inside the business
         * transaction and dispatches after commit through a transaction callback;
         * the relay only covers the crash window. {@code polling} persists inside
         * the business transaction and never dispatches on publish — the relay
         * (watchdog + delivery retry scheduler) delivers committed rows, so no
         * transaction adapter is required, at the cost of delivery latency.
         * <p>
         * {@code polling} requires {@code lifecycle.enabled=true} and
         * {@code lifecycle.retry.delivery.enabled=true} (startup fails fast
         * otherwise) and ignores the {@code transactional} flag: persist-only
         * publishing never registers transaction callbacks. Publish futures in
         * polling mode complete with the fact of persistence — before commit
         * and before delivery.
         */
        private OutboxMode outboxMode = OutboxMode.IMMEDIATE;

        /**
         * Startup validation of declared event channels against configured channels.
         * <p>
         * When enabled, every event type known to the {@code EventHandlerRegistry}
         * is checked: {@code @Event} annotation channels are read reflectively
         * without instantiation; types implementing {@code Event} are validated
         * only when they are concrete classes with a public no-arg constructor;
         * types whose channels cannot be read are skipped with a debug log and
         * never fail startup. A missing channel is otherwise reported only when
         * the first event of that type is published.
         * <ul>
         *   <li>{@code off} — no validation</li>
         *   <li>{@code warn} (default) — log a warning listing every problem</li>
         *   <li>{@code fail} — abort startup with
         *       {@code EventPublisherConfigException}</li>
         * </ul>
         */
        private ChannelValidation channelValidation = ChannelValidation.WARN;
        private LoggingConfig logging = new LoggingConfig();
        private RetryConfig retry = new RetryConfig();
        private LifecyclePublisherConfig lifecycle = new LifecyclePublisherConfig();
        private DbExecutorConfig dbExecutor = new DbExecutorConfig();
        private List<ChannelConfig> channels = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isTransactional() {
            return transactional;
        }

        public void setTransactional(boolean transactional) {
            this.transactional = transactional;
        }

        public boolean isOutboxEnabled() {
            return outboxEnabled;
        }

        public void setOutboxEnabled(boolean outboxEnabled) {
            this.outboxEnabled = outboxEnabled;
        }

        public OutboxMode getOutboxMode() {
            return outboxMode;
        }

        public void setOutboxMode(OutboxMode outboxMode) {
            this.outboxMode = outboxMode;
        }

        public ChannelValidation getChannelValidation() {
            return channelValidation;
        }

        public void setChannelValidation(ChannelValidation channelValidation) {
            this.channelValidation = channelValidation;
        }

        public LoggingConfig getLogging() {
            return logging;
        }

        public void setLogging(LoggingConfig logging) {
            this.logging = logging;
        }

        public RetryConfig getRetry() {
            return retry;
        }

        public void setRetry(RetryConfig retry) {
            this.retry = retry;
        }

        public LifecyclePublisherConfig getLifecycle() {
            return lifecycle;
        }

        public void setLifecycle(LifecyclePublisherConfig lifecycle) {
            this.lifecycle = lifecycle;
        }

        public DbExecutorConfig getDbExecutor() {
            return dbExecutor;
        }

        public void setDbExecutor(DbExecutorConfig dbExecutor) {
            this.dbExecutor = dbExecutor;
        }

        public List<ChannelConfig> getChannels() {
            return channels;
        }

        public void setChannels(List<ChannelConfig> channels) {
            this.channels = channels;
        }
    }

    /**
     * Shared executor configuration for blocking publisher-side database work.
     * <p>
     * The same limit covers lifecycle-store updates and after-commit
     * transactional/outbox dispatch. Keep it close to the JDBC connection pool
     * size ({@code maximumPoolSize}): a much larger value only queues virtual
     * threads on the pool, while a much smaller value leaves connections idle.
     * For multi-instance deployments also respect the database's total
     * connection limit.
     * <p>
     * The value is read once at startup; it is not hot-reloaded.
     */
    public static class DbExecutorConfig {

        /**
         * Maximum number of concurrent blocking publisher database tasks.
         */
        private int parallelism = BlockingTaskExecutor.DEFAULT_PARALLELISM;

        public int getParallelism() {
            return parallelism;
        }

        /**
         * Sets the maximum number of concurrent blocking publisher database tasks.
         *
         * @param parallelism positive concurrency limit
         * @throws IllegalArgumentException when {@code parallelism} is less than 1
         */
        public void setParallelism(int parallelism) {
            if (parallelism < 1) {
                throw new IllegalArgumentException(
                        "event-flow.publisher.db-executor.parallelism must be >= 1, got " + parallelism);
            }
            this.parallelism = parallelism;
        }

        @Override
        public String toString() {
            return "DbExecutorConfig{" +
                    "parallelism=" + parallelism +
                    '}';
        }
    }

    /**
     * Lifecycle-aware publisher configuration for event lifecycle tracking.
     * <p>
     * When enabled, events are persisted to an {@code EventStore} according to their
     * {@code EventLifecycle} level:
     * <ul>
     *   <li>{@code PERSISTED} — saved with {@code UNDEFINED} status, no further tracking</li>
     *   <li>{@code MANAGED} — saved with {@code NEW} status, full lifecycle tracking
     *       via acknowledgment events</li>
     * </ul>
     * <p>
     * Requires a {@code DataSource} bean to be present for the {@code "db"} store type.
     */
    public static class LifecyclePublisherConfig {
        private boolean enabled = false;
        private String serviceName = "";
        private StoreConfig store = new StoreConfig();
        private PublisherRetryConfig retry = new PublisherRetryConfig();
        private CleanupConfig cleanup = new CleanupConfig();
        private AckDbBatchingConfig ackDbBatching = new AckDbBatchingConfig();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getServiceName() {
            return serviceName;
        }

        public void setServiceName(String serviceName) {
            this.serviceName = serviceName;
        }

        public StoreConfig getStore() {
            return store;
        }

        public void setStore(StoreConfig store) {
            this.store = store;
        }

        public PublisherRetryConfig getRetry() {
            return retry;
        }

        public void setRetry(PublisherRetryConfig retry) {
            this.retry = retry;
        }

        public CleanupConfig getCleanup() {
            return cleanup;
        }

        public void setCleanup(CleanupConfig cleanup) {
            this.cleanup = cleanup;
        }

        public AckDbBatchingConfig getAckDbBatching() {
            return ackDbBatching;
        }

        public void setAckDbBatching(AckDbBatchingConfig ackDbBatching) {
            this.ackDbBatching = ackDbBatching;
        }

        @Override
        public String toString() {
            return "LifecyclePublisherConfig{" +
                    "enabled=" + enabled +
                    ", serviceName='" + serviceName + '\'' +
                    ", store=" + store +
                    ", retry=" + retry +
                    ", cleanup=" + cleanup +
                    ", ackDbBatching=" + ackDbBatching +
                    '}';
        }

        /**
         * Event store configuration.
         */
        public static class StoreConfig {
            /**
             * Store type identifier. Built-in values: {@code "db"}, {@code "in-memory"}.
             * Custom types are supported by defining a custom {@code @Bean EventStore}
             * — the framework auto-discovers it and returns it when the type matches.
             */
            private String type = "db";

            /**
             * Name of the database table for event storage (only for {@code type: "db"}).
             */
            private String tableName = "event_store";

            /**
             * Automatically create the table on startup (only for {@code type: "db"}).
             * Set to false in production and manage schema via Flyway/Liquibase.
             */
            private boolean autoInitSchema = false;

            /**
             * Strategy for the lifecycle fresh-insert path:
             * <ul>
             *   <li>{@code auto} (default) — use an atomic insert-or-ignore when the
             *       database supports it, otherwise fall back to select-first</li>
             *   <li>{@code select-first} — always check for an existing row before
             *       inserting (legacy path)</li>
             * </ul>
             */
            private String insertStrategy = "auto";

            public String getType() {
                return type;
            }

            public void setType(String type) {
                this.type = type;
            }

            public String getTableName() {
                return tableName;
            }

            public void setTableName(String tableName) {
                this.tableName = tableName;
            }

            public boolean isAutoInitSchema() {
                return autoInitSchema;
            }

            public void setAutoInitSchema(boolean autoInitSchema) {
                this.autoInitSchema = autoInitSchema;
            }

            public String getInsertStrategy() {
                return insertStrategy;
            }

            public void setInsertStrategy(String insertStrategy) {
                this.insertStrategy = insertStrategy;
            }

            @Override
            public String toString() {
                return "StoreConfig{" +
                        "type='" + type + '\'' +
                        ", tableName='" + tableName + '\'' +
                        ", autoInitSchema=" + autoInitSchema +
                        ", insertStrategy='" + insertStrategy + '\'' +
                        '}';
            }
        }

        /**
         * Cleanup configuration for lifecycle event tracking.
         * <p>
         * Controls automatic deletion of old terminal events (HANDLED, UNDEFINED)
         * from the event store. Events older than {@code maxAge} are deleted
         * in batches of {@code batchSize} with a pause between batches to
         * reduce database load.
         * <p>
         * Only terminal events that are no longer needed for retry or tracking
         * are cleaned up. {@code FAILED} events are preserved for manual inspection.
         */
        public static class CleanupConfig {
            /**
             * Enable the periodic cleanup scheduler.
             */
            private boolean enabled = false;

            /**
             * How often the cleanup cycle runs.
             */
            private Duration interval = Duration.ofMinutes(60);

            /**
             * Events older than this duration are eligible for deletion.
             */
            private Duration maxAge = Duration.ofDays(7);

            /**
             * Maximum number of events to delete in a single batch.
             */
            private int batchSize = 1000;

            /**
             * Pause between consecutive batches to spread database load.
             */
            private Duration pauseBetweenBatches = Duration.ofMillis(100);

            /**
             * Retention for dead-lettered events. Must be longer than {@code maxAge}.
             */
            private Duration deadLetterMaxAge = Duration.ofDays(30);

            public boolean isEnabled() {
                return enabled;
            }

            public void setEnabled(boolean enabled) {
                this.enabled = enabled;
            }

            public Duration getInterval() {
                return interval;
            }

            public void setInterval(Duration interval) {
                this.interval = interval;
            }

            public Duration getMaxAge() {
                return maxAge;
            }

            public void setMaxAge(Duration maxAge) {
                this.maxAge = maxAge;
            }

            public int getBatchSize() {
                return batchSize;
            }

            public void setBatchSize(int batchSize) {
                this.batchSize = batchSize;
            }

            public Duration getPauseBetweenBatches() {
                return pauseBetweenBatches;
            }

            public Duration getDeadLetterMaxAge() {
                return deadLetterMaxAge;
            }

            public void setDeadLetterMaxAge(Duration deadLetterMaxAge) {
                this.deadLetterMaxAge = deadLetterMaxAge;
            }

            public void setPauseBetweenBatches(Duration pauseBetweenBatches) {
                this.pauseBetweenBatches = pauseBetweenBatches;
            }

            @Override
            public String toString() {
                return "CleanupConfig{" +
                        "enabled=" + enabled +
                        ", interval=" + interval +
                        ", maxAge=" + maxAge +
                        ", batchSize=" + batchSize +
                        ", pauseBetweenBatches=" + pauseBetweenBatches +
                        '}';
            }
        }

        /**
         * Batched persistence of lifecycle database writes.
         * <p>
         * Coalesces {@code SuccessAck}/{@code AcceptedAck} transitions and the
         * post-publish {@code UPDATE PUBLISHED} into one transaction and one
         * JDBC batch. Disabled by default; the batcher is only created when the
         * active repository is JDBC and the database returns reliable
         * per-statement batch update counts.
         */
        public static class AckDbBatchingConfig {
            /**
             * Enable batched lifecycle-write persistence (enabled by default).
             */
            private boolean enabled = true;

            /**
             * Maximum number of ack writes per JDBC batch.
             */
            private int maxBatchSize = 100;

            /**
             * Maximum delay before a partially filled batch is flushed.
             */
            private Duration flushInterval = Duration.ofMillis(10);

            /**
             * Per-worker queue capacity used for backpressure.
             */
            private int queueCapacity = 10_000;

            /**
             * Number of sharded workers; writes for one event id always land on
             * the same worker.
             */
            private int workers = 1;

            public boolean isEnabled() {
                return enabled;
            }

            public void setEnabled(boolean enabled) {
                this.enabled = enabled;
            }

            public int getMaxBatchSize() {
                return maxBatchSize;
            }

            public void setMaxBatchSize(int maxBatchSize) {
                this.maxBatchSize = maxBatchSize;
            }

            public Duration getFlushInterval() {
                return flushInterval;
            }

            public void setFlushInterval(Duration flushInterval) {
                this.flushInterval = flushInterval;
            }

            public int getQueueCapacity() {
                return queueCapacity;
            }

            public void setQueueCapacity(int queueCapacity) {
                this.queueCapacity = queueCapacity;
            }

            public int getWorkers() {
                return workers;
            }

            public void setWorkers(int workers) {
                this.workers = workers;
            }

            @Override
            public String toString() {
                return "AckDbBatchingConfig{" +
                        "enabled=" + enabled +
                        ", maxBatchSize=" + maxBatchSize +
                        ", flushInterval=" + flushInterval +
                        ", queueCapacity=" + queueCapacity +
                        ", workers=" + workers +
                        '}';
            }
        }
    }

    /**
     * Logging configuration for event publishing.
     */
    public static class LoggingConfig {
        private boolean enabled = false;
        /**
         * Maximum number of payload characters written to the structured log.
         * <p>
         * <b>Privacy:</b> the payload is event data and may contain personal or
         * sensitive information (PII). The library does not mask fields — it only
         * truncates the payload to this length. Use {@code excluded-events} or
         * {@code log-levels} to suppress sensitive event types, or disable
         * structured logging for them.
         */
        private int maxPayloadLength = 500;
        /**
         * List of event simple class names to exclude from logging.
         * Default: AcceptedAck, NoHandlerAck, SuccessAck, FailureAck
         * (lifecycle acknowledgment events).
         */
        private List<String> excludedEvents = new ArrayList<>(
                List.of("AcceptedAck", "NoHandlerAck", "SuccessAck", "FailureAck"));
        /**
         * Per-event log level overriding {@link #defaultLevel} for matching event types.
         * Key: payload simple class name or fully-qualified class name (e.g., "HeartbeatEvent"
         * or "io.example.HeartbeatEvent"). Fully-qualified keys are validated at startup;
         * invalid entries fail fast with an IllegalArgumentException.
         * Value: same semantics as {@link #defaultLevel}:
         *   - ERROR: log only failures
         *   - WARN:  log failures and partial success
         *   - INFO:  natural status-based levels (INFO=success, WARN=partial, ERROR=failure)
         *   - DEBUG/TRACE: emit successful outcomes at that level instead of INFO
         * Warn and error outcomes are never downgraded below their natural level.
         */
        private Map<String, String> logLevels = new HashMap<>();
        /**
         * Default log level for events without a per-event {@code log-levels} entry.
         * <p>
         * Combined semantics:
         * <ul>
         *   <li>{@code TRACE}/{@code DEBUG} — successful outcomes are emitted at this level
         *       instead of {@code INFO}, so they are only visible when the logger allows it;</li>
         *   <li>{@code INFO} — natural {@code INFO}/{@code WARN}/{@code ERROR} mapping (default);</li>
         *   <li>{@code WARN} — suppresses successful outcomes;</li>
         *   <li>{@code ERROR} — suppresses successful and partial outcomes.</li>
         * </ul>
         * Warn and error outcomes are never downgraded below their natural level.
         * Invalid values fail fast with an {@link IllegalArgumentException} at startup.
         */
        private String defaultLevel = "INFO";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getMaxPayloadLength() {
            return maxPayloadLength;
        }

        public void setMaxPayloadLength(int maxPayloadLength) {
            this.maxPayloadLength = maxPayloadLength;
        }

        public List<String> getExcludedEvents() {
            return excludedEvents;
        }

        public void setExcludedEvents(List<String> excludedEvents) {
            this.excludedEvents = excludedEvents;
        }

        public Map<String, String> getLogLevels() {
            return logLevels;
        }

        public void setLogLevels(Map<String, String> logLevels) {
            this.logLevels = logLevels;
        }

        public String getDefaultLevel() {
            return defaultLevel;
        }

        public void setDefaultLevel(String defaultLevel) {
            this.defaultLevel = defaultLevel;
        }
    }

    /**
     * Immediate in-memory retry configuration for event publishing.
     * <p>
     * Retries transport failures within the current process with exponential
     * backoff. This is a best-effort layer: it does not persist retry state and
     * does not wait for acknowledgments. If the process restarts, pending
     * retries are lost.
     * <p>
     * Use it when lifecycle tracking is disabled and only short transport
     * glitches need to be smoothed over. For durable delivery retries that
     * survive restarts and cover lost acknowledgments, use
     * {@code event-flow.publisher.lifecycle.retry.delivery}.
     */
    public static class RetryConfig {
        private boolean enabled = false;
        private int maxAttempts = 3;
        private Duration initialDelay = Duration.ofMillis(100);
        private double multiplier = 2.0;
        /**
         * Symmetric jitter fraction in {@code [0, 1]} applied to the immediate
         * publisher retry backoff; {@code 0} disables jitter.
         */
        private double jitter = 0.15;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }
    }

    /**
     * Channel configuration for event publishing.
     */
    public static class ChannelConfig {
        private String name = "internal";
        /**
         * List of transport configurations.
         * Transport name identifies the type (e.g., "local-queue", "kafka").
         */
        private List<TransportConfig> transports = new ArrayList<>();

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public List<TransportConfig> getTransports() {
            return transports;
        }

        public void setTransports(List<TransportConfig> transports) {
            this.transports = transports;
        }
    }

    /**
     * Dispatcher configuration settings.
     */
    public static class DispatcherConfig {
        private boolean enabled = false;
        /**
         * Package(s) to scan for @EventListener annotated beans.
         */
        private String listenerPackages = "";
        private ThreadPoolConfig threadPool = new ThreadPoolConfig();
        private List<TransportConfig> transports = new ArrayList<>();
        private IdempotentConfig idempotent = new IdempotentConfig();
        private LoggingConfig logging = new LoggingConfig();
        private DeserializationConfig deserialization = new DeserializationConfig();
        private LifecycleConfig lifecycle = new LifecycleConfig();
        /**
         * Processing-retry policy: local and durable budget, backoff and named policies.
         */
        private ProcessingRetryConfig processingRetry = new ProcessingRetryConfig();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getListenerPackages() {
            return listenerPackages;
        }

        public void setListenerPackages(String listenerPackages) {
            this.listenerPackages = listenerPackages;
        }

        public ThreadPoolConfig getThreadPool() {
            return threadPool;
        }

        public void setThreadPool(ThreadPoolConfig threadPool) {
            this.threadPool = threadPool;
        }

        public List<TransportConfig> getTransports() {
            return transports;
        }

        public void setTransports(List<TransportConfig> transports) {
            this.transports = transports;
        }

        public IdempotentConfig getIdempotent() {
            return idempotent;
        }

        public void setIdempotent(IdempotentConfig idempotent) {
            this.idempotent = idempotent;
        }

        public LoggingConfig getLogging() {
            return logging;
        }

        public void setLogging(LoggingConfig logging) {
            this.logging = logging;
        }

        public DeserializationConfig getDeserialization() {
            return deserialization;
        }

        public void setDeserialization(DeserializationConfig deserialization) {
            this.deserialization = deserialization;
        }

        public LifecycleConfig getLifecycle() {
            return lifecycle;
        }

        public void setLifecycle(LifecycleConfig lifecycle) {
            this.lifecycle = lifecycle;
        }

        public ProcessingRetryConfig getProcessingRetry() {
            return processingRetry;
        }

        public void setProcessingRetry(ProcessingRetryConfig processingRetry) {
            this.processingRetry = processingRetry;
        }
    }

    /**
     * Lifecycle configuration for the dispatcher.
     * <p>
     * When enabled, the dispatcher publishes {@code SuccessAck} or
     * {@code FailureAck} acknowledgment events back to the source channels
     * after handler execution, enabling the publisher to track event lifecycle.
     * <p>
     * Processing retries are configured separately under
     * {@code event-flow.dispatcher.processing-retry}.
     */
    public static class LifecycleConfig {
        private boolean enabled = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        @Override
        public String toString() {
            return "LifecycleConfig{" +
                    "enabled=" + enabled +
                    '}';
        }
    }

    /**
     * Idempotent configuration for dispatcher.
     */
    public static class IdempotentConfig {
        private boolean enabled = false;
        private Duration ttl = Duration.ofMinutes(10);
        private long maxSize = 10_000;
        /**
         * Whether duplicate deliveries ignored by the idempotent dispatcher are
         * logged at WARN. Enabled by default (same as the core builder) so that
         * dispatch skips are visible during incident analysis; set to
         * {@code false} for high-volume channels where duplicates are expected.
         */
        private boolean warnOnDuplicate = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getTtl() {
            return ttl;
        }

        public void setTtl(Duration ttl) {
            this.ttl = ttl;
        }

        public long getMaxSize() {
            return maxSize;
        }

        public void setMaxSize(long maxSize) {
            this.maxSize = maxSize;
        }

        public boolean isWarnOnDuplicate() {
            return warnOnDuplicate;
        }

        public void setWarnOnDuplicate(boolean warnOnDuplicate) {
            this.warnOnDuplicate = warnOnDuplicate;
        }
    }

    /**
     * Concurrency and overload configuration for the dispatcher.
     */
    public static class ThreadPoolConfig {
        /**
         * Maximum number of concurrent handler executions.
         * Provides backpressure when using virtual thread executors.
         * When 0 (default), no limit is applied.
         * <p>
         * <b>Recommended values:</b>
         * <ul>
         *   <li>I/O-bound handlers (DB, HTTP): 20-100</li>
         *   <li>CPU-bound handlers: number of CPU cores</li>
         *   <li>Mixed workload: 50-200</li>
         * </ul>
         */
        private int concurrencyLimit = 0;

        /**
         * Overload policy applied when the concurrency limit is exhausted on a
         * transport dispatch:
         * <ul>
         *   <li>{@code block} (default) — the transport poll loop waits for a
         *       slot (real backpressure, zero loss);</li>
         *   <li>{@code reject} — never blocks the poll loop; a rejected event
         *       goes to the durable retry with lifecycle tracking enabled, and
         *       is lost for that handler without it (opt-in).</li>
         * </ul>
         * Requires {@code concurrency-limit > 0} — REJECT with no limit fails
         * the context startup.
         */
        private String overloadPolicy = "block";

        public int getConcurrencyLimit() {
            return concurrencyLimit;
        }

        public void setConcurrencyLimit(int concurrencyLimit) {
            this.concurrencyLimit = concurrencyLimit;
        }

        public String getOverloadPolicy() {
            return overloadPolicy;
        }

        public void setOverloadPolicy(String overloadPolicy) {
            this.overloadPolicy = overloadPolicy;
        }
    }

    /**
     * Transport configuration.
     * Name identifies the transport type (e.g., "local-queue", "kafka").
     */
    public static class TransportConfig {
        private String name = "local-queue";
        private int capacity = 1000;
        private String topics;
        private String servers;

        /**
         * Incoming Kafka only: Kafka consumer group id ({@code group.id}).
         * <p>
         * Consumers that share a group split the topic partitions between them
         * (competing consumers): each record is processed by exactly one member.
         * Use a distinct group per logical service so every service receives
         * every event. A group without committed offsets starts from the
         * configured {@code auto.offset.reset} policy (earliest), so changing the
         * id can re-deliver records.
         */
        private String consumerGroup = "event-flow-group";

        /**
         * Incoming Kafka only: upper bound for a single offset commit via
         * {@code commitSync} (default 5 seconds).
         * <p>
         * A timed-out commit is not lost: the contiguous frontier is retained and
         * retried on a later cycle, but the records may be re-delivered after a
         * restart. Keep the timeout well below {@code max.poll.interval.ms} so a
         * slow broker cannot block the consume loop long enough to trigger
         * rebalances.
         */
        private Duration commitTimeout = KafkaOffsetCommitter.DEFAULT_COMMIT_TIMEOUT;

        /**
         * Incoming Kafka only: per-partition in-flight record limit (default
         * 5000).
         * <p>
         * In-flight records are those whose handler processing future has not
         * completed yet. When a partition reaches this count it is paused (no new
         * records are polled) and resumes after the count drops, bounding how many
         * records are processed concurrently per partition.
         */
        private int maxInFlightRecordsPerPartition =
                KafkaInTransport.DEFAULT_MAX_IN_FLIGHT_RECORDS_PER_PARTITION;

        /**
         * Incoming Kafka only: hard per-partition buffer cap (default 10000).
         * <p>
         * Buffered records are tracked records whose offsets are not committed
         * yet; this includes in-flight records and completed-but-not-yet-committed
         * ones, so the cap bounds per-partition memory. It must be at least
         * {@link #maxInFlightRecordsPerPartition}. When reached, the partition is
         * paused and resumes once commits prune the buffer.
         */
        private int maxBufferedRecordsPerPartition =
                KafkaInTransport.DEFAULT_MAX_BUFFERED_RECORDS_PER_PARTITION;
        /**
         * Serialization format for event transport.
         * Supported values: "json" (default), "msgpack"
         */
        private String serialization = "json";

        /**
         * Kafka record key strategy for outgoing Kafka transports.
         * Determines which Kafka partition receives the event.
         * Supported values:
         * - "none" (default): no key, Kafka round-robin
         * - "process-id": key is the event's processId (all events of a process → one partition)
         * - "event-type": key is the event type class name (all events of a type → one partition)
         * - "metadata:&lt;name&gt;": key is the named value from the Envelope metadata
         * - "bean:&lt;beanName&gt;": key resolved by a user-defined {@code EventKeyResolver} Spring bean
         */
        private String key = "none";

        /**
         * Extra Kafka client properties passed through to the underlying
         * {@code KafkaConsumer} / {@code KafkaProducer} (both directions).
         * <p>
         * Values set here are merged on top of the defaults the library derives
         * from {@code servers}, {@code consumer-group} and the serializers, and
         * therefore take precedence over them. {@code bootstrap.servers} and
         * {@code group.id} stay authoritative under their own keys.
         * <p>
         * This is the supported place for security and tuning settings that have
         * no dedicated property, for example:
         * <ul>
         *   <li>{@code security.protocol: SASL_SSL}</li>
         *   <li>{@code sasl.mechanism: SCRAM-SHA-512}</li>
         *   <li>{@code sasl.jaas.config: ...}</li>
         *   <li>{@code ssl.truststore.location: /etc/kafka/truststore.p12}</li>
         *   <li>{@code max.request.size: 2097152}</li>
         * </ul>
         * <p>
         * Keys use the native Kafka dotted form ({@code sasl.jaas.config}), not
         * kebab-case: they are handed to the Kafka client verbatim.
         *
         * @since 2.0.0
         */
        private Map<String, String> properties = new LinkedHashMap<>();

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public int getCapacity() {
            return capacity;
        }

        public void setCapacity(int capacity) {
            this.capacity = capacity;
        }

        public String getTopics() {
            return topics;
        }

        public void setTopics(String topics) {
            this.topics = topics;
        }

        public String getServers() {
            return servers;
        }

        public void setServers(String servers) {
            this.servers = servers;
        }

        public String getConsumerGroup() {
            return consumerGroup;
        }

        public void setConsumerGroup(String consumerGroup) {
            this.consumerGroup = consumerGroup;
        }

        public Duration getCommitTimeout() {
            return commitTimeout;
        }

        public void setCommitTimeout(Duration commitTimeout) {
            this.commitTimeout = commitTimeout;
        }

        public int getMaxInFlightRecordsPerPartition() {
            return maxInFlightRecordsPerPartition;
        }

        public void setMaxInFlightRecordsPerPartition(int maxInFlightRecordsPerPartition) {
            this.maxInFlightRecordsPerPartition = maxInFlightRecordsPerPartition;
        }

        public int getMaxBufferedRecordsPerPartition() {
            return maxBufferedRecordsPerPartition;
        }

        public void setMaxBufferedRecordsPerPartition(int maxBufferedRecordsPerPartition) {
            this.maxBufferedRecordsPerPartition = maxBufferedRecordsPerPartition;
        }

        public String getSerialization() {
            return serialization;
        }

        public void setSerialization(String serialization) {
            this.serialization = serialization;
        }

        public String getKey() {
            return key;
        }

        public void setKey(String key) {
            this.key = key;
        }

        public Map<String, String> getProperties() {
            return properties;
        }

        public void setProperties(Map<String, String> properties) {
            this.properties = properties;
        }
    }

    /**
     * Deserialization configuration for event security.
     */
    public static class DeserializationConfig {
        /**
         * List of allowed event packages for deserialization.
         * Events from these packages can be safely deserialized.
         * Default: io.github.vovten.eventflow
         */
        private List<String> allowedEventPackages = new ArrayList<>(List.of("io.github.vovten.eventflow"));

        public List<String> getAllowedEventPackages() {
            return allowedEventPackages;
        }

        public void setAllowedEventPackages(List<String> allowedEventPackages) {
            this.allowedEventPackages = allowedEventPackages;
        }
    }

    /**
     * Durable retry configuration owned by the publisher.
     * <p>
     * The shared settings ({@code interval}, {@code ackTimeout}, {@code batchSize},
     * {@code tableName}) are used by both the delivery and the durable processing
     * schedulers. The {@code delivery} and {@code processing} blocks configure
     * each domain independently.
     */
    public static class PublisherRetryConfig {

        /**
         * Delay between delivery/processing retry cycles.
         */
        private Duration interval = Duration.ofSeconds(30);

        /**
         * Maximum time to wait for an acknowledgment.
         * <p>
         * Used for the {@code AcceptedAck} of a delivery retry and for the final
         * ack of a durable processing retry.
         */
        private Duration ackTimeout = Duration.ofMinutes(5);

        /**
         * Age after which a NEW event is considered stuck (dispatch did not complete after commit).
         * Used by watchdog recovery; keep conservative to avoid racing normal after-commit dispatch.
         */
        private Duration newEventTimeout = Duration.ofSeconds(60);

        /**
         * Maximum number of retry rows handled per cycle.
         */
        private int batchSize = 100;

        /**
         * Maximum number of attempts for a transient payload failure (unknown
         * type id, missing class, linkage error) before the event is
         * dead-lettered. Malformed payloads are dead-lettered immediately.
         */
        private int payloadRetryThreshold = 3;

        /**
         * Durable retry table name shared by both retry domains.
         */
        private String tableName = "event_retry";

        private DeliveryConfig delivery = new DeliveryConfig();
        private ProcessingConfig processing = new ProcessingConfig();
        private ManualFlagConfig manualFlag = new ManualFlagConfig();

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(Duration interval) {
            this.interval = interval;
        }

        public Duration getAckTimeout() {
            return ackTimeout;
        }

        public void setAckTimeout(Duration ackTimeout) {
            this.ackTimeout = ackTimeout;
        }

        public Duration getNewEventTimeout() {
            return newEventTimeout;
        }

        public void setNewEventTimeout(Duration newEventTimeout) {
            this.newEventTimeout = newEventTimeout;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public int getPayloadRetryThreshold() {
            return payloadRetryThreshold;
        }

        public void setPayloadRetryThreshold(int payloadRetryThreshold) {
            this.payloadRetryThreshold = payloadRetryThreshold;
        }

        public String getTableName() {
            return tableName;
        }

        public void setTableName(String tableName) {
            this.tableName = tableName;
        }

        public DeliveryConfig getDelivery() {
            return delivery;
        }

        public void setDelivery(DeliveryConfig delivery) {
            this.delivery = delivery;
        }

        public ProcessingConfig getProcessing() {
            return processing;
        }

        public void setProcessing(ProcessingConfig processing) {
            this.processing = processing;
        }

        public ManualFlagConfig getManualFlag() {
            return manualFlag;
        }

        public void setManualFlag(ManualFlagConfig manualFlag) {
            this.manualFlag = manualFlag;
        }
    }

    /**
     * Bridge from the legacy manual retry flag to durable retry rows.
     * <p>
     * The bridge scans {@code event_store.retry = TRUE} events and creates or
     * revives the matching {@code event_retry} row. It is active when at least
     * one retry domain is enabled.
     */
    public static class ManualFlagConfig {

        /**
         * Enable the bridge.
         */
        private boolean enabled = true;

        /**
         * Delay between bridge cycles. Defaults to {@code retry.interval}.
         */
        private Duration interval;

        /**
         * Maximum number of flagged events handled per cycle.
         * Defaults to {@code retry.batch-size}.
         */
        private Integer batchSize;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(Duration interval) {
            this.interval = interval;
        }

        public Integer getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(Integer batchSize) {
            this.batchSize = batchSize;
        }
    }

    /**
     * Delivery retry configuration (publisher-side).
     */
    public static class DeliveryConfig {

        /**
         * Enable durable delivery retries.
         */
        private boolean enabled = false;

        /**
         * Maximum number of delivery retries after the first publish.
         */
        private int maxRetries = 3;

        /**
         * Base delay before the first durable delivery retry.
         */
        private Duration retryDelay = Duration.ofSeconds(30);

        /**
         * Exponential backoff multiplier applied to each subsequent scheduler retry.
         */
        private double multiplier = 2.0;

        /**
         * Jitter fraction in {@code [0, 1]} applied to scheduler backoff;
         * {@code 1.0} means full jitter.
         */
        private double jitter = 0.5;

        /**
         * Upper bound for the computed delivery backoff delay.
         */
        private Duration maxRetryDelay = Duration.ofMinutes(10);

        /**
         * Whether publish success requires an explicit {@code AcceptedAck}.
         * Set to {@code false} during a mixed-fleet migration.
         */
        private boolean requireAcceptedAck = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getMaxRetries() {
            return maxRetries;
        }

        public void setMaxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
        }

        public Duration getRetryDelay() {
            return retryDelay;
        }

        public void setRetryDelay(Duration retryDelay) {
            this.retryDelay = retryDelay;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }

        public Duration getMaxRetryDelay() {
            return maxRetryDelay;
        }

        public void setMaxRetryDelay(Duration maxRetryDelay) {
            this.maxRetryDelay = maxRetryDelay;
        }

        public boolean isRequireAcceptedAck() {
            return requireAcceptedAck;
        }

        public void setRequireAcceptedAck(boolean requireAcceptedAck) {
            this.requireAcceptedAck = requireAcceptedAck;
        }
    }

    /**
     * Durable processing retry configuration (publisher-side).
     * <p>
     * The publisher does not own the listener policy. It executes the retry
     * decision carried by {@code FailureAck} and enforces only its own global
     * safety cap.
     */
    public static class ProcessingConfig {

        /**
         * Enable durable processing retries on the publisher side.
         */
        private boolean enabled = false;

        /**
         * Global hard cap for processing attempts, independent of listener policies.
         */
        private int maxAttempts = 100;

        /**
         * Fallback delay when a {@code FailureAck} does not carry a relative delay.
         */
        private Duration defaultDelay = Duration.ofSeconds(30);

        /**
         * Upper clamp for a consumer-provided retry delay.
         */
        private Duration maxDelay = Duration.ofMinutes(10);

        /**
         * Exponential backoff multiplier applied to each subsequent scheduler retry.
         */
        private double multiplier = 2.0;

        /**
         * Jitter fraction in {@code [0, 1]} applied to scheduler backoff;
         * {@code 1.0} means full jitter.
         */
        private double jitter = 0.5;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getDefaultDelay() {
            return defaultDelay;
        }

        public void setDefaultDelay(Duration defaultDelay) {
            this.defaultDelay = defaultDelay;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }
    }

    /**
     * Processing-retry policy for the dispatcher.
     * <p>
     * The top-level settings form the default policy. A policy splits its retry
     * budget between the local and durable layers: the first
     * {@code localMaxRetries} retries run in-process, the remaining
     * {@code totalRetries - localMaxRetries} retries are executed by the durable
     * processing scheduler.
     */
    public static class ProcessingRetryConfig {

        /**
         * Enable processing retries (local and durable).
         */
        private boolean enabled = false;

        /**
         * Absolute cap for local retry attempts, independent of listener policies.
         */
        private int localRetryCap = 10;

        /**
         * Total retries after the first attempt (local + durable).
         */
        private int totalRetries = 15;

        /**
         * Retries performed locally before durable re-publication.
         * {@code 0} means durable-only, {@code totalRetries} means local-only.
         */
        private int localMaxRetries = 3;

        /**
         * Delay before the first retry.
         */
        private Duration initialDelay = Duration.ofSeconds(3);

        /**
         * Exponential backoff multiplier applied to each subsequent retry.
         */
        private double multiplier = 2.0;

        /**
         * Upper bound for the computed backoff delay.
         */
        private Duration maxDelay = Duration.ofMinutes(10);

        /**
         * Jitter fraction in {@code [0, 1]}; {@code 1.0} means full jitter.
         */
        private double jitter = 0.5;

        /**
         * Exception types that are retryable. Empty means any exception.
         */
        private List<String> retryOn = new ArrayList<>();

        /**
         * Exception types that are never retryable. Wins over {@link #retryOn}.
         */
        private List<String> noRetryOn = new ArrayList<>();

        /**
         * Named policy overrides by policy name.
         */
        private Map<String, RetryPolicyOverrideConfig> policies = new HashMap<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getLocalRetryCap() {
            return localRetryCap;
        }

        public void setLocalRetryCap(int localRetryCap) {
            this.localRetryCap = localRetryCap;
        }

        public int getTotalRetries() {
            return totalRetries;
        }

        public void setTotalRetries(int totalRetries) {
            this.totalRetries = totalRetries;
        }

        public int getLocalMaxRetries() {
            return localMaxRetries;
        }

        public void setLocalMaxRetries(int localMaxRetries) {
            this.localMaxRetries = localMaxRetries;
        }

        public Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }

        public List<String> getRetryOn() {
            return retryOn;
        }

        public void setRetryOn(List<String> retryOn) {
            this.retryOn = retryOn;
        }

        public List<String> getNoRetryOn() {
            return noRetryOn;
        }

        public void setNoRetryOn(List<String> noRetryOn) {
            this.noRetryOn = noRetryOn;
        }

        public Map<String, RetryPolicyOverrideConfig> getPolicies() {
            return policies;
        }

        public void setPolicies(Map<String, RetryPolicyOverrideConfig> policies) {
            this.policies = policies;
        }

        /**
         * Whether any configured policy needs the durable processing layer.
         * <p>
         * The durable layer is used when the local retry budget is smaller than
         * the total retry budget. Code-declared policies may also request durable
         * retries; the delivery boundary is required for those as well.
         *
         * @return {@code true} when durable processing retries are needed
         */
        public boolean requiresDurable() {
            if (!enabled) {
                return false;
            }
            if (localMaxRetries < totalRetries) {
                return true;
            }
            return policies.values().stream().anyMatch(this::overrideRequiresDurable);
        }

        private boolean overrideRequiresDurable(RetryPolicyOverrideConfig override) {
            int effectiveMax = override.getTotalRetries() != null
                    ? override.getTotalRetries() : totalRetries;
            int effectiveLocal = override.getLocalMaxRetries() != null
                    ? override.getLocalMaxRetries() : localMaxRetries;
            return effectiveLocal < effectiveMax;
        }
    }

    /**
     * Partial override of a named processing-retry policy.
     */
    public static class RetryPolicyOverrideConfig {

        private Integer totalRetries;
        private Integer localMaxRetries;
        private Duration initialDelay;
        private Double multiplier;
        private Duration maxDelay;
        private Double jitter;
        private List<String> retryOn;
        private List<String> noRetryOn;

        public Integer getTotalRetries() {
            return totalRetries;
        }

        public void setTotalRetries(Integer totalRetries) {
            this.totalRetries = totalRetries;
        }

        public Integer getLocalMaxRetries() {
            return localMaxRetries;
        }

        public void setLocalMaxRetries(Integer localMaxRetries) {
            this.localMaxRetries = localMaxRetries;
        }

        public Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public Double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(Double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public Double getJitter() {
            return jitter;
        }

        public void setJitter(Double jitter) {
            this.jitter = jitter;
        }

        public List<String> getRetryOn() {
            return retryOn;
        }

        public void setRetryOn(List<String> retryOn) {
            this.retryOn = retryOn;
        }

        public List<String> getNoRetryOn() {
            return noRetryOn;
        }

        public void setNoRetryOn(List<String> noRetryOn) {
            this.noRetryOn = noRetryOn;
        }
    }

    /**
     * Startup behaviour when a declared event channel has no configured bean.
     *
     * @since 2.0.0
     */
    public enum ChannelValidation {
        /**
         * Skip validation entirely.
         */
        OFF,
        /**
         * Log every problem as a warning and continue starting.
         */
        WARN,
        /**
         * Abort startup with {@code EventPublisherConfigException}.
         */
        FAIL
    }
}
