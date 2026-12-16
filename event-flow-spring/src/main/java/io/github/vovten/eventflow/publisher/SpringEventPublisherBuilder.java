package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import io.github.vovten.eventflow.util.BlockingTaskExecutor;
import io.github.vovten.eventflow.util.DbExecutors;
import io.github.vovten.eventflow.logging.EventLogUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Spring-aware fluent builder for creating configured {@link EventPublisher} instances.
 * <p>
 * Extends the core {@link EventPublisherBuilder} with Spring-specific features:
 * <ul>
 *   <li>Transactional publishing (defer until after transaction commit)</li>
 *   <li>Integration with Spring transaction management</li>
 * </ul>
 * <p>
 * <b>Usage examples:</b>
 * <pre>{@code
 * // Simple transactional publisher
 * EventPublisher publisher = SpringEventPublisherBuilder.create(channel1, channel2)
 *     .transactional()
 *     .build();
 *
 * // Transactional publisher with retry
 * EventPublisher publisher = SpringEventPublisherBuilder.create(channels)
 *     .transactional()
 *     .retryable(3, Duration.ofMillis(100), 2.0)
 *     .build();
 * }</pre>
 * <p>
 * <b>Order of decorators:</b>
 * The builder applies decorators in the following order (from innermost to outermost):
 * <ol>
 *   <li>Base {@link ChannelEventPublisher}</li>
 *   <li>Custom decorators (applied in order added)</li>
 *   <li>{@link RetryEventPublisher} (if enabled)</li>
 *   <li>{@link LoggingEventPublisher} (if enabled)</li>
 *   <li>{@link TransactionalEventPublisher} (if enabled) — always outermost</li>
 *   <li>{@link PersistOnlyEventPublisher} ({@link OutboxMode#POLLING}) — replaces the
 *       transactional decorator: persists in the business transaction, the relay delivers</li>
 * </ol>
 * <p>
 * <b>Important: Transactional publishing limitations</b>
 * <p>
 * See {@link TransactionalEventPublisher} for important notes about thread safety
 * and transaction boundaries. Do not use blocking operations like {@code .join()}
 * or {@code .get()} inside {@code @Transactional} methods.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 * @see EventPublisherBuilder
 * @see TransactionalEventPublisher
 */
public final class SpringEventPublisherBuilder extends EventPublisherBuilder<SpringEventPublisherBuilder> {

    private static final Logger log = LoggerFactory.getLogger(SpringEventPublisherBuilder.class);

    private boolean transactional = false;
    private boolean outboxEnabled = true;

    /**
     * Spring-side outbox mode. Deliberately shadows the core builder's
     * same-named field: Spring decoration reads this field in
     * {@link #decorate(EventPublisher)}, while the core field stays unset so
     * {@code applyOutboxDecoration} never double-wraps a Spring-built chain.
     * The core {@code transactional(TransactionSupport)} entry point is
     * overridden below to throw, closing the only other path into core state.
     */
    private OutboxMode outboxMode = OutboxMode.IMMEDIATE;
    private boolean loggable = false;
    private int logMaxPayloadLength = 500;
    private Set<String> logExcludedEventTypes = Collections.emptySet();
    private Map<String, String> logLevels = Collections.emptyMap();
    private String logDefaultLevel = "INFO";
    private BlockingTaskExecutor dbTaskExecutor;

    /**
     * Start building a new SpringEventPublisher.
     *
     * @return builder instance
     */
    public static SpringEventPublisherBuilder create() {
        return new SpringEventPublisherBuilder();
    }

    /**
     * Start building publisher with the given channels.
     *
     * @param channels event channels to configure
     * @return builder instance
     */
    public static SpringEventPublisherBuilder create(EventChannel... channels) {
        return new SpringEventPublisherBuilder().addChannels(channels);
    }

    /**
     * Start building publisher with the given channels.
     *
     * @param channels list of event channels
     * @return builder instance
     */
    public static SpringEventPublisherBuilder create(List<EventChannel> channels) {
        return new SpringEventPublisherBuilder().addChannels(channels);
    }

    /**
     * Add more channels to the configuration.
     *
     * @param channels channels to add
     * @return this builder
     */
    public SpringEventPublisherBuilder addChannels(EventChannel... channels) {
        super.addChannels(channels);
        return this;
    }

    /**
     * Add more channels to the configuration.
     *
     * @param channels channels to add
     * @return this builder
     */
    public SpringEventPublisherBuilder addChannels(List<EventChannel> channels) {
        super.addChannels(channels);
        return this;
    }

    /**
     * Enable transactional publishing.
     * Events will be published only after the current transaction commits.
     * Uses Spring's {@link TransactionalEventPublisher}.
     *
     * @return this builder
     */
    public SpringEventPublisherBuilder transactional() {
        this.transactional = true;
        return this;
    }

    /**
     * Not supported on the Spring builder: transactional outbox decoration is
     * configured declaratively through the {@code event-flow.publisher.*}
     * properties and applied by {@link #decorate(EventPublisher)}. Calling the
     * core API here would fill core builder state and wrap the chain a second
     * time.
     *
     * @param transactionSupport the (ignored) transaction adapter
     * @return never returns normally
     * @throws UnsupportedOperationException always
     */
    @Override
    public SpringEventPublisherBuilder transactional(TransactionSupport transactionSupport) {
        throw new UnsupportedOperationException(
                "transactional(TransactionSupport) is not supported on SpringEventPublisherBuilder: "
                        + "configure transactional outbox via event-flow.publisher.* properties "
                        + "(transactional, outbox-enabled, outbox-mode) instead");
    }

    /**
     * Not supported on the Spring builder: the after-commit dispatch executor
     * comes from {@link #dbTaskExecutor(BlockingTaskExecutor)} — the single
     * control for all publisher database tasks. The core field would stay
     * unread: Spring decoration resolves the dispatch executor in
     * {@link #decorate(EventPublisher)}, so setting it here would silently
     * do nothing.
     *
     * @param outboxDeferredExecutor the (ignored) dispatch executor
     * @return never returns normally
     * @throws UnsupportedOperationException always
     */
    @Override
    public SpringEventPublisherBuilder outboxDeferredExecutor(Executor outboxDeferredExecutor) {
        throw new UnsupportedOperationException(
                "outboxDeferredExecutor is not supported on SpringEventPublisherBuilder: "
                        + "use dbTaskExecutor(BlockingTaskExecutor) instead — it bounds "
                        + "lifecycle-store updates and after-commit dispatch together");
    }

    /**
     * Enables or disables outbox mode when both transactional and lifecycle-aware publishing are enabled.
     * <p>
     * Default is {@code true}.
     *
     * @param enabled {@code true} to persist lifecycle intent in the business transaction and dispatch after commit
     * @return this builder
     */
    public SpringEventPublisherBuilder outboxEnabled(boolean enabled) {
        this.outboxEnabled = enabled;
        return this;
    }

    /**
     * Sets the transactional outbox delivery strategy.
     * <p>
     * {@link OutboxMode#POLLING} wraps the lifecycle chain in
     * {@link PersistOnlyEventPublisher}: publishing persists the intent inside
     * the business transaction and the relay delivers committed rows — no
     * transaction callback is used. Default is {@link OutboxMode#IMMEDIATE}
     * (dispatch after commit).
     *
     * @param mode the outbox delivery strategy (must not be null)
     * @return this builder
     * @since 2.0.0
     */
    public SpringEventPublisherBuilder outboxMode(OutboxMode mode) {
        this.outboxMode = Objects.requireNonNull(mode, "outboxMode must not be null");
        return this;
    }

    /**
     * Sets the shared executor used for blocking publisher-side database work.
     * <p>
     * The executor is used both for lifecycle-store updates and for
     * after-commit transactional/outbox dispatch. Its concurrency limit is the
     * single control for all publisher database tasks; see
     * {@link BlockingTaskExecutor}. When not set, the default shared executor
     * from {@link DbExecutors} is used.
     *
     * @param dbTaskExecutor shared executor for blocking publisher database tasks,
     *                       or {@code null} to use the default
     * @return this builder
     * @since 2.0.0
     */
    public SpringEventPublisherBuilder dbTaskExecutor(BlockingTaskExecutor dbTaskExecutor) {
        this.dbTaskExecutor = dbTaskExecutor;
        storeUpdater(dbTaskExecutor != null
                ? dbTaskExecutor.named("event-flow-store-updater")
                : DbExecutors.executor("event-flow-store-updater"));
        return this;
    }

    /**
     * Enable logging of published events at INFO level.
     *
     * @param maxPayloadLength maximum length of payload in log output
     * @return this builder
     */
    public SpringEventPublisherBuilder loggable(int maxPayloadLength) {
        return loggable(maxPayloadLength, Collections.emptySet());
    }

    /**
     * Enable logging of published events with custom max payload length and excluded event types.
     *
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @return this builder
     */
    public SpringEventPublisherBuilder loggable(int maxPayloadLength, Set<String> excludedEvents) {
        this.loggable = true;
        this.logMaxPayloadLength = maxPayloadLength;
        this.logExcludedEventTypes = excludedEvents;
        return this;
    }

    /**
     * Enable logging of published events with custom max payload length, excluded event types,
     * and per-event log levels.
     *
     * @param maxPayloadLength   maximum length of payload in log output
     * @param excludedEvents set of event simple class names to exclude from logging
     * @param logLevels     per-event log level (payload simple class name → level),
     *                      overriding the default level for matching events
     * @return this builder
     */
    public SpringEventPublisherBuilder loggable(int maxPayloadLength, Set<String> excludedEvents,
                                                Map<String, String> logLevels) {
        this.loggable = true;
        this.logMaxPayloadLength = maxPayloadLength;
        this.logExcludedEventTypes = excludedEvents;
        this.logLevels = logLevels;
        return this;
    }

    /**
     * Enable logging of published events at INFO level with default max payload length.
     *
     * @return this builder
     */
    public SpringEventPublisherBuilder loggable() {
        return loggable(500);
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
    public SpringEventPublisherBuilder defaultLogLevel(String level) {
        EventLogUtils.validateLogLevelValue(level, "publisher builder");
        this.logDefaultLevel = level;
        this.loggable = true;
        return this;
    }

    @Override
    protected EventPublisher decorateBeforeLifecycle(EventPublisher publisher) {
        EventPublisher result = publisher;
        // For transactional+lifecycle outbox (both modes), keep logging on the dispatch
        // chain so actual deliveries are logged; the persist-only POLLING chain routes
        // its dispatches through the same place.
        if (loggingOnDispatchChain()) {
            log.debug("Applying logging decorator before lifecycle for outbox dispatch chain (maxPayloadLength={}, excludedEvents={})",
                    logMaxPayloadLength, logExcludedEventTypes);
            result = new LoggingEventPublisher(result, logMaxPayloadLength, logExcludedEventTypes,
                    logLevels, logDefaultLevel);
        }
        return result;
    }

    @Override
    protected EventPublisher decorate(EventPublisher publisher) {
        EventPublisher result = publisher;

        if (loggable && !loggingOnDispatchChain()) {
            log.debug("Applying logging decorator with maxPayloadLength={}, excludedEvents={}",
                    logMaxPayloadLength, logExcludedEventTypes);
            result = new LoggingEventPublisher(result, logMaxPayloadLength, logExcludedEventTypes,
                    logLevels, logDefaultLevel);
        }

        if (outboxMode == OutboxMode.POLLING && outboxEnabled && getLifecyclePublisher() != null) {
            log.debug("Applying persist-only outbox decorator (the relay delivers committed rows)");
            result = new PersistOnlyEventPublisher(getLifecyclePublisher());
        } else if (transactional) {
            EventLifecyclePublisher lifecyclePublisher = getLifecyclePublisher();
            if (outboxEnabled && lifecyclePublisher != null) {
                log.debug("Applying outbox transactional decorator (persist in TX, dispatch after commit)");
                result = new OutboxTransactionalEventPublisher(result, lifecyclePublisher,
                        deferredExecutor("event-flow-outbox-publisher"), SpringTransactionSupport.INSTANCE);
            } else {
                log.debug("Applying transactional decorator");
                result = new TransactionalEventPublisher(result,
                        deferredExecutor("event-flow-transactional-publisher"), SpringTransactionSupport.INSTANCE);
            }
        }

        return result;
    }

    /**
     * Whether logging belongs on the dispatch chain (inside the lifecycle wrapper)
     * instead of wrapping the application-facing publisher. Both outbox modes move
     * delivery away from the {@code publish()} call site — IMMEDIATE to the
     * after-commit callback, POLLING to the relay — so logging at the call site
     * would report persists or scheduling as publications. The dispatch chain logs
     * what actually reaches the transports.
     *
     * @return {@code true} when the logging decorator wraps the pre-lifecycle chain
     */
    private boolean loggingOnDispatchChain() {
        return loggable && outboxEnabled && isLifecycleConfigured()
                && (transactional || outboxMode == OutboxMode.POLLING);
    }

    private Executor deferredExecutor(String threadPrefix) {
        return dbTaskExecutor != null
                ? dbTaskExecutor.named(threadPrefix)
                : DbExecutors.executor(threadPrefix);
    }

    /**
     * Build and return the publisher, logging the final configuration.
     *
     * @return configured EventPublisher
     */
    @Override
    public EventPublisher buildAndLog() {
        EventPublisher publisher = build();
        log.info("Built SpringEventPublisher with configuration: channels={}, transactional={}, outboxMode={}, loggable={}, retry={}",
                getChannelsSize(),
                transactional,
                outboxMode,
                loggable,
                getRetryConfig() != null ? "enabled" : "disabled"
        );
        return publisher;
    }

    public boolean isLoggable() {
        return loggable;
    }
}