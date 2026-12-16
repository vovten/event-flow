package io.github.vovten.eventflow.dispatcher;

import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.retry.local.RetryDelayScheduler;
import io.github.vovten.eventflow.transport.InTransport;
import io.github.vovten.eventflow.logging.EventLogUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Semaphore;

/**
 * Fluent builder for creating configured {@link EventDispatcher} instances.
 * <p>
 * Allows flexible composition of different dispatcher features:
 * <ul>
 *   <li>Unified dispatcher with multiple transports</li>
 *   <li>Idempotent event processing</li>
 *   <li>Custom decorators</li>
 * </ul>
 * <p>
 * <b>Usage examples:</b>
 * <pre>{@code
 * // Simple dispatcher without decorators
 * EventDispatcher dispatcher = EventDispatcherBuilder.create()
 *     .executor(executorService)
 *     .handlerRegistry(registry)
 *     .transports(transports)
 *     .build();
 * dispatcher.start(dispatcher::dispatch);
 *
 * // Dispatcher with concurrency limit (for virtual threads)
 * EventDispatcher dispatcher = EventDispatcherBuilder.create()
 *     .executor(Executors.newVirtualThreadPerTaskExecutor())
 *     .handlerRegistry(registry)
 *     .transports(transports)
 *     .concurrencyLimit(50)
 *     .build();
 * dispatcher.start(dispatcher::dispatch);
 *
 * // Dispatcher with idempotent processing (default settings)
 * EventDispatcher dispatcher = EventDispatcherBuilder.create()
 *     .executor(executorService)
 *     .handlerRegistry(registry)
 *     .transports(transports)
 *     .idempotent()
 *     .build();
 * dispatcher.start(dispatcher::dispatch);
 *
 * // Dispatcher with custom idempotent settings
 * EventDispatcher dispatcher = EventDispatcherBuilder.create()
 *     .executor(executorService)
 *     .handlerRegistry(registry)
 *     .transports(transports)
 *     .idempotent(Duration.ofMinutes(30), 50_000, true)
 *     .build();
 * dispatcher.start(dispatcher::dispatch);
 *
 * // Dispatcher with custom decorator
 * EventDispatcher dispatcher = EventDispatcherBuilder.create()
 *     .executor(executorService)
 *     .handlerRegistry(registry)
 *     .transports(transports)
 *     .withDecorator(dispatcher -> new MetricsEventDispatcher(dispatcher, metricsRegistry))
 *     .build();
 * dispatcher.start(dispatcher::dispatch);
 *
 * // Explicit decorator chain (full control over order)
 * EventDispatcher dispatcher = EventDispatcherBuilder.create()
 *     .executor(executorService)
 *     .handlerRegistry(registry)
 *     .transports(transports)
 *     .chain()
 *     .add(IdempotentEventDispatcher::new)
 *     .add(d -> new MetricsEventDispatcher(d, metricsRegistry))
 *     .add(LoggingEventDispatcher::new)
 *     .build();
 * dispatcher.start(dispatcher::dispatch);
 * }</pre>
 * <p>
 * <b>Order of decorators (standard mode):</b>
 * The builder applies decorators in the following order (from innermost to outermost):
 * <ol>
 *   <li>Base {@link UnifiedEventDispatcher}</li>
 *   <li>{@link IdempotentEventDispatcher} (if enabled)</li>
 *   <li>Custom decorators (applied in order added)</li>
 *   <li>{@link LoggingEventDispatcher} (if enabled)</li>
 * </ol>
 * <p>
 * <b>Event flow (standard mode):</b>
 * <pre>{@code
 * Transport → [CustomDecorators] → LoggingEventDispatcher → IdempotentEventDispatcher → UnifiedEventDispatcher → Handlers
 * }</pre>
 * <p>
 * <b>Explicit chain mode:</b>
 * Use {@link #chain()} for full control over decorator order. Decorators are applied
 * in the exact order they are added via {@link Chain#add(DecoratorFunction)}.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public final class EventDispatcherBuilder {

    private static final Logger log = LoggerFactory.getLogger(EventDispatcherBuilder.class);
    private static final int DEFAULT_LOCAL_RETRY_CAP = 10;

    private ExecutorService executorService;
    private EventHandlerRegistry handlerRegistry;
    private final List<InTransport> transports = new ArrayList<>();
    private Integer concurrencyLimit = null;
    private DispatcherOverloadPolicy overloadPolicy = DispatcherOverloadPolicy.BLOCK;
    private RetryDelayScheduler retryDelayScheduler = RetryDelayScheduler.defaultScheduler();
    private int localRetryCap = DEFAULT_LOCAL_RETRY_CAP;
    private boolean idempotent = false;
    private Duration idempotentTtl = Duration.ofMinutes(10);
    private long idempotentMaxSize = 10_000;
    private boolean idempotentWarnOnDuplicate = true;
    private boolean loggable = false;
    private int logMaxPayloadLength = 500;
    private Set<String> logExcludedEventTypes = Collections.emptySet();
    private Map<String, String> logLevels = Collections.emptyMap();
    private String logDefaultLevel = "INFO";
    private final List<DecoratorFunction> decorators = new ArrayList<>();

    private EventDispatcherBuilder() {
    }

    /**
     * Start building a new EventDispatcher.
     *
     * @return builder instance
     */
    public static EventDispatcherBuilder create() {
        return new EventDispatcherBuilder();
    }

    /**
     * Set the executor service for async handler execution.
     *
     * @param executorService executor service
     * @return this builder
     */
    public EventDispatcherBuilder executor(ExecutorService executorService) {
        this.executorService = executorService;
        return this;
    }

    /**
     * Set the handler registry.
     *
     * @param handlerRegistry handler registry
     * @return this builder
     */
    public EventDispatcherBuilder handlerRegistry(EventHandlerRegistry handlerRegistry) {
        this.handlerRegistry = handlerRegistry;
        return this;
    }

    /**
     * Set the list of transports.
     *
     * @param transports list of transports
     * @return this builder
     */
    public EventDispatcherBuilder transports(List<InTransport> transports) {
        this.transports.clear();
        this.transports.addAll(transports);
        return this;
    }

    /**
     * Add transports to the configuration.
     *
     * @param transports transports to add
     * @return this builder
     */
    public EventDispatcherBuilder addTransports(List<InTransport> transports) {
        this.transports.addAll(transports);
        return this;
    }

    /**
     * Add transports to the configuration.
     *
     * @param transports transports to add
     * @return this builder
     */
    public EventDispatcherBuilder addTransports(InTransport... transports) {
        this.transports.addAll(List.of(transports));
        return this;
    }

    /**
     * Set concurrency limit for handler execution.
     * <p>
     * When using virtual threads, the executor never rejects tasks. Without a limit,
     * a burst of events can spawn thousands of concurrent handler executions,
     * potentially overwhelming downstream systems (databases, HTTP services).
     * <p>
     * The limit acts as a semaphore acquired <b>before</b> the handler task is
     * submitted for transport-initiated dispatches
     * ({@code dispatch(event, EventDispatcher.DispatchOrigin.TRANSPORT)}): when all
     * slots are occupied, the transport poll loop blocks until a slot is released,
     * which pushes the backpressure to the event source. Framework-internal
     * re-publications (retry schedulers, outbox/transactional after-commit) and
     * retry attempts acquire the permit inside the submitted task and never block
     * their calling threads. Plain {@code dispatch(event)} calls are treated as
     * internal.
     * <p>
     * <b>When to use:</b>
     * <ul>
     *   <li>Virtual thread executors with I/O-bound handlers</li>
     *   <li>Protecting downstream systems from overload</li>
     *   <li>Controlling memory usage during event bursts</li>
     * </ul>
     * <p>
     * <b>Recommended values:</b>
     * <ul>
     *   <li>I/O-bound handlers (DB, HTTP): 20-100</li>
     *   <li>CPU-bound handlers: number of CPU cores</li>
     *   <li>Mixed workload: 50-200</li>
     * </ul>
     *
     * @param maxConcurrent maximum number of concurrent handler executions
     * @return this builder
     * @throws IllegalArgumentException if maxConcurrent &lt;= 0
     */
    public EventDispatcherBuilder concurrencyLimit(int maxConcurrent) {
        if (maxConcurrent <= 0) {
            throw new IllegalArgumentException("Concurrency limit must be positive: " + maxConcurrent);
        }
        this.concurrencyLimit = maxConcurrent;
        return this;
    }

    /**
     * Set the overload policy applied when the concurrency limit is exhausted
     * on a transport-initiated dispatch.
     * <p>
     * {@link DispatcherOverloadPolicy#BLOCK} (default) blocks the transport
     * poll loop until a slot is released — real backpressure, zero loss.
     * {@link DispatcherOverloadPolicy#REJECT} never blocks the poll loop: an
     * exhausted limit immediately fails the dispatch with an {@code OVERLOAD}
     * marker, handing the event to the durable retry (with lifecycle tracking).
     * REJECT is recommended for Kafka transports.
     * <p>
     * REJECT requires a concurrency limit — building without one fails.
     *
     * @param overloadPolicy the overload policy (must not be null)
     * @return this builder
     */
    public EventDispatcherBuilder overloadPolicy(DispatcherOverloadPolicy overloadPolicy) {
        this.overloadPolicy = Objects.requireNonNull(overloadPolicy, "overloadPolicy must not be null");
        return this;
    }

    /**
     * Set the scheduler used between local retry attempts.
     *
     * @param retryDelayScheduler non-blocking delay scheduler
     * @return this builder
     */
    public EventDispatcherBuilder retryDelayScheduler(RetryDelayScheduler retryDelayScheduler) {
        this.retryDelayScheduler = retryDelayScheduler;
        return this;
    }

    /**
     * Set the absolute cap for local retry attempts.
     *
     * @param localRetryCap maximum local attempts (must be positive)
     * @return this builder
     * @throws IllegalArgumentException if {@code localRetryCap <= 0}
     */
    public EventDispatcherBuilder localRetryCap(int localRetryCap) {
        if (localRetryCap <= 0) {
            throw new IllegalArgumentException("localRetryCap must be positive");
        }
        this.localRetryCap = localRetryCap;
        return this;
    }

    /**
     * Enable idempotent event processing with default settings:
     * <ul>
     *   <li>TTL: 10 minutes</li>
     *   <li>Max size: 10,000 entries</li>
     *   <li>Warn on duplicate: true</li>
     * </ul>
     *
     * @return this builder
     */
    public EventDispatcherBuilder idempotent() {
        this.idempotent = true;
        return this;
    }

    /**
     * Enable idempotent event processing with custom settings.
     *
     * @param ttl time-to-live for cached event UIDs
     * @param maxSize maximum number of entries in the cache
     * @param warnOnDuplicate whether to log warnings on duplicate events
     * @return this builder
     */
    public EventDispatcherBuilder idempotent(Duration ttl, long maxSize, boolean warnOnDuplicate) {
        this.idempotent = true;
        this.idempotentTtl = ttl;
        this.idempotentMaxSize = maxSize;
        this.idempotentWarnOnDuplicate = warnOnDuplicate;
        return this;
    }

    /**
     * Add a custom decorator to the dispatcher chain.
     * Decorators are applied in the order they are added.
     *
     * @param decorator function that transforms an EventDispatcher into a decorated one
     * @return this builder
     */
    public EventDispatcherBuilder withDecorator(DecoratorFunction decorator) {
        this.decorators.add(decorator);
        return this;
    }

    /**
     * Enable logging decorator with default max payload length (500).
     *
     * @return this builder
     */
    public EventDispatcherBuilder loggable() {
        this.loggable = true;
        return this;
    }

    /**
     * Enable logging decorator with custom max payload length.
     *
     * @param maxPayloadLength maximum length of payload in log output
     * @return this builder
     */
    public EventDispatcherBuilder loggable(int maxPayloadLength) {
        return loggable(maxPayloadLength, Collections.emptySet());
    }

    /**
     * Enable logging decorator with custom max payload length and excluded event types.
     *
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @return this builder
     */
    public EventDispatcherBuilder loggable(int maxPayloadLength, Set<String> excludedEvents) {
        this.loggable = true;
        this.logMaxPayloadLength = maxPayloadLength;
        this.logExcludedEventTypes = excludedEvents;
        return this;
    }

    /**
     * Enable logging decorator with custom max payload length, excluded event types,
     * and per-event log levels.
     *
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @param logLevels     per-event log level (payload simple class name → level),
     *                      overriding the default level for matching events
     * @return this builder
     */
    public EventDispatcherBuilder loggable(int maxPayloadLength, Set<String> excludedEvents,
                                           Map<String, String> logLevels) {
        this.loggable = true;
        this.logMaxPayloadLength = maxPayloadLength;
        this.logExcludedEventTypes = excludedEvents;
        this.logLevels = logLevels;
        return this;
    }

    /**
     * Set the default log level for events without a per-event {@code log-levels} entry.
     * Calling this method also enables logging (same as {@link #loggable()}).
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
     *
     * @param level one of {@code TRACE}, {@code DEBUG}, {@code INFO}, {@code WARN}, {@code ERROR}
     * @return this builder
     * @throws IllegalArgumentException if the level is {@code null} or not a known log level
     * @since 2.0.0
     */
    public EventDispatcherBuilder defaultLogLevel(String level) {
        EventLogUtils.validateLogLevelValue(level, "dispatcher builder");
        this.logDefaultLevel = level;
        this.loggable = true;
        return this;
    }

    /**
     * Build the EventDispatcher instance with all configured features.
     *
     * @return configured EventDispatcher
     * @throws IllegalStateException if required parameters are not set
     */
    public EventDispatcher build() {
        if (executorService == null) {
            throw new IllegalStateException("ExecutorService must be configured");
        }
        if (handlerRegistry == null) {
            throw new IllegalStateException("EventHandlerRegistry must be configured");
        }
        if (overloadPolicy == DispatcherOverloadPolicy.REJECT && concurrencyLimit == null) {
            throw new IllegalStateException(
                    "REJECT overload policy requires a concurrency limit; set concurrencyLimit(n)");
        }
        Semaphore semaphore = concurrencyLimit != null ? new Semaphore(concurrencyLimit) : null;
        EventDispatcher dispatcher = new UnifiedEventDispatcher(
                executorService, handlerRegistry, transports, semaphore,
                retryDelayScheduler, localRetryCap, overloadPolicy
        );
        // Apply idempotent decorator
        if (idempotent) {
            dispatcher = new IdempotentEventDispatcher(
                    dispatcher,
                    idempotentTtl,
                    idempotentMaxSize,
                    idempotentWarnOnDuplicate
            );
            log.debug("Applied idempotent decorator with ttl={}, maxSize={}, warnOnDuplicate={}",
                    idempotentTtl, idempotentMaxSize, idempotentWarnOnDuplicate);
        }
        // Apply custom decorators
        for (DecoratorFunction decorator : decorators) {
            dispatcher = decorator.apply(dispatcher);
            log.debug("Applied custom decorator: {}", decorator.getClass().getSimpleName());
        }
        // Apply logging decorator
        if (loggable) {
            dispatcher = new LoggingEventDispatcher(dispatcher, logMaxPayloadLength,
                    logExcludedEventTypes, logLevels, logDefaultLevel);
            log.debug("Applied logging decorator with maxPayloadLength={}, excludedEvents={}",
                    logMaxPayloadLength, logExcludedEventTypes);
        }
        if (concurrencyLimit != null) {
            log.info("Concurrency limit applied: max {} concurrent handler executions", concurrencyLimit);
        }
        return dispatcher;
    }

    /**
     * Build and return the dispatcher, logging the final configuration.
     *
     * @return configured EventDispatcher
     */
    public EventDispatcher buildAndLog() {
        EventDispatcher dispatcher = build();
        String concurrencyInfo = concurrencyLimit != null ? "limit=" + concurrencyLimit : "unlimited";
        log.info("Built EventDispatcher with configuration: transports={}, idempotent={}, logging={}, customDecorators={}, concurrency={}",
                transports.size(),
                idempotent ? "enabled" : "disabled",
                loggable ? "enabled" : "disabled",
                decorators.size(),
                concurrencyInfo
        );
        return dispatcher;
    }

    /**
     * Switch to explicit decorator chain mode.
     * <p>
     * Unlike the standard builder which applies decorators in a fixed order
     * ({@code Unified → Idempotent → custom → Logging}), the chain mode lets you
     * specify decorators in the exact order you want.
     * <p>
     * <b>Note:</b> Only {@code executorService}, {@code handlerRegistry},
     * {@code transports}, and {@code concurrencyLimit} from the parent builder
     * are carried over into the chain. Idempotent, logging, and custom decorators
     * configured via the parent builder are ignored — you must add them explicitly
     * via {@link Chain#add(DecoratorFunction)}.
     * <p>
     * <b>Usage example:</b>
     * <pre>{@code
     * EventDispatcher dispatcher = EventDispatcherBuilder.create()
     *     .executor(executorService)
     *     .handlerRegistry(registry)
     *     .transports(transports)
     *     .chain()
     *     .add(IdempotentEventDispatcher::new)
     *     .add(myCustomDecorator)
     *     .add(LoggingEventDispatcher::new)
     *     .build();
     * }</pre>
     *
     * @return a new {@link Chain} with the builder's base configuration
     */
    public Chain chain() {
        Chain chain = new Chain();
        chain.executorService = this.executorService;
        chain.handlerRegistry = this.handlerRegistry;
        chain.transports.addAll(this.transports);
        chain.concurrencyLimit = this.concurrencyLimit;
        chain.overloadPolicy = this.overloadPolicy;
        chain.retryDelayScheduler = this.retryDelayScheduler;
        chain.localRetryCap = this.localRetryCap;
        return chain;
    }

    /**
     * Explicit decorator chain builder.
     * <p>
     * Unlike the parent {@link EventDispatcherBuilder}, this builder does not impose
     * a fixed order for built-in decorators. Instead, you add decorators via
     * {@link #add(DecoratorFunction)} in the exact order they should wrap the base
     * dispatcher. The base {@link UnifiedEventDispatcher} is always innermost.
     * <p>
     * <b>Thread-safety:</b> This class is not thread-safe. Build a new instance
     * for each dispatcher configuration.
     */
    public static final class Chain {

        private static final Logger log = LoggerFactory.getLogger(Chain.class);

        private ExecutorService executorService;
        private EventHandlerRegistry handlerRegistry;
        private final List<InTransport> transports = new ArrayList<>();
        private Integer concurrencyLimit = null;
        private DispatcherOverloadPolicy overloadPolicy = DispatcherOverloadPolicy.BLOCK;
        private RetryDelayScheduler retryDelayScheduler = RetryDelayScheduler.defaultScheduler();
        private int localRetryCap = DEFAULT_LOCAL_RETRY_CAP;
        private final List<DecoratorFunction> decorators = new ArrayList<>();

        private Chain() {
        }

        /**
         * Add a decorator to the chain.
         * Decorators are applied in the order they are added,
         * from innermost (closest to UnifiedEventDispatcher) to outermost.
         *
         * @param decorator the decorator function
         * @return this chain
         */
        public Chain add(DecoratorFunction decorator) {
            this.decorators.add(decorator);
            return this;
        }

        /**
         * Build the EventDispatcher with the configured decorator chain.
         *
         * @return configured EventDispatcher
         * @throws IllegalStateException if required parameters are not set
         */
        public EventDispatcher build() {
            if (executorService == null) {
                throw new IllegalStateException("ExecutorService must be configured");
            }
            if (handlerRegistry == null) {
                throw new IllegalStateException("EventHandlerRegistry must be configured");
            }
            Semaphore semaphore = concurrencyLimit != null ? new Semaphore(concurrencyLimit) : null;
            EventDispatcher dispatcher = new UnifiedEventDispatcher(
                    executorService, handlerRegistry, transports, semaphore,
                    retryDelayScheduler, localRetryCap, overloadPolicy
            );
            for (DecoratorFunction decorator : decorators) {
                dispatcher = decorator.apply(dispatcher);
                log.debug("Applied decorator: {}", decorator.getClass().getSimpleName());
            }
            if (concurrencyLimit != null) {
                log.info("Concurrency limit applied: max {} concurrent handler executions", concurrencyLimit);
            }
            return dispatcher;
        }
    }

    /**
     * Functional interface for custom decorators.
     */
    @FunctionalInterface
    public interface DecoratorFunction {
        /**
         * Applies decorator to the given dispatcher.
         *
         * @param dispatcher event dispatcher to decorate
         * @return decorated event dispatcher
         */
        EventDispatcher apply(EventDispatcher dispatcher);
    }
}
