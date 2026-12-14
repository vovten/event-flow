package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherConfig;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherOptions;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import io.github.vovten.eventflow.util.DbExecutors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;

/**
 * Fluent builder for creating configured {@link EventPublisher} instances.
 * <p>
 * Allows flexible composition of different publisher features:
 * <ul>
 *   <li>Channel configuration</li>
 *   <li>Retry with exponential backoff</li>
 *   <li>Custom decorators</li>
 * </ul>
 * <p>
 * <b>Usage examples:</b>
 * <pre>{@code
 * // Simple publisher with channels only
 * EventPublisher publisher = EventPublisherBuilder.create(channel1, channel2)
 *     .build();
 *
 * // Publisher with retry support
 * EventPublisher publisher = EventPublisherBuilder.create(channels)
 *     .retryable(3, Duration.ofMillis(100), 2.0)
 *     .build();
 *
 * // Complete configuration with custom decorator
 * EventPublisher publisher = EventPublisherBuilder.create(channels)
 *     .retryable(5, Duration.ofSeconds(1), 1.5)
 *     .withDecorator(pub -> new MetricsEventPublisher(pub, metricsRegistry))
 *     .build();
 * }</pre>
 * <p>
 * <b>Order of decorators:</b>
 * The builder applies decorators in the following order (from innermost to outermost):
 * <ol>
 *   <li>Base {@link ChannelEventPublisher}</li>
 *   <li>Custom decorators (applied in order added)</li>
 *   <li>{@link RetryEventPublisher} (if enabled)</li>
 *   <li>Subclass decorations via {@link #decorate(EventPublisher)} — always outermost</li>
 * </ol>
 * <p>
 * <b>Note:</b> For transactional publishing (defer until after transaction commit),
 * use the Spring integration module (event-flow-spring) which provides
 * {@code SpringEventPublisherBuilder} with {@code transactional()} support.
 *
 * @param <T> the concrete builder type (CRTP pattern for fluent interface)
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class EventPublisherBuilder<T extends EventPublisherBuilder<T>> {

    private static final Logger log = LoggerFactory.getLogger(EventPublisherBuilder.class);

    private RetryConfig retryConfig;
    private EventStore persistentStore;
    private String persistentService;
    private LifecycleRepository persistentRepository;
    private EventLifecyclePublisherOptions persistentOptions;
    private final List<EventChannel> channels = new ArrayList<>();
    private final List<DecoratorFunction> decorators = new ArrayList<>();
    private EventLifecyclePublisher lifecyclePublisher;
    private EventLifecyclePublisher.InsertStrategy insertStrategy = EventLifecyclePublisher.InsertStrategy.AUTO;
    private LifecycleResolver lifecycleResolver = LifecycleResolver.standard();
    private Executor storeUpdater;
    private AckWriteBatcher publishResultBatcher;
    private TransactionSupport transactionSupport;
    private OutboxMode outboxMode;
    private Executor outboxDeferredExecutor;
    private PublishFailureListener publishFailureListener;

    protected EventPublisherBuilder() {
    }

    /**
     * Start building a new EventPublisher.
     *
     * @return builder instance
     */
    public static EventPublisherBuilder<?> create() {
        return new EventPublisherBuilder<>();
    }

    /**
     * Start building publisher with the given channels.
     *
     * @param channels event channels to configure
     * @return builder instance
     */
    public static EventPublisherBuilder<?> create(EventChannel... channels) {
        return new EventPublisherBuilder<>().addChannels(channels);
    }

    /**
     * Start building publisher with the given channels.
     *
     * @param channels list of event channels
     * @return builder instance
     */
    public static EventPublisherBuilder<?> create(List<EventChannel> channels) {
        return new EventPublisherBuilder<>().addChannels(channels);
    }

    /**
     * Add more channels to the configuration.
     *
     * @param channels channels to add
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T addChannels(EventChannel... channels) {
        this.channels.addAll(List.of(channels));
        return (T) this;
    }

    /**
     * Add more channels to the configuration.
     *
     * @param channels channels to add
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T addChannels(List<EventChannel> channels) {
        this.channels.addAll(channels);
        return (T) this;
    }

    /**
     * Enable retry with default settings:
     * <ul>
     *   <li>max retries: 3</li>
     *   <li>initial delay: 100ms</li>
     *   <li>multiplier: 2.0</li>
     * </ul>
     *
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T retryable() {
        this.retryConfig = new RetryConfig(3, Duration.ofMillis(100), 2.0, 0.0);
        return (T) this;
    }

    /**
     * Enable retry with custom settings.
     *
     * @param maxRetries maximum number of retry attempts
     * @param initialDelay initial delay between retries
     * @param multiplier backoff multiplier
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T retryable(int maxRetries, Duration initialDelay, double multiplier) {
        this.retryConfig = new RetryConfig(maxRetries, initialDelay, multiplier, 0.0);
        return (T) this;
    }

    /**
     * Enable retry with custom settings, including symmetric jitter.
     *
     * @param maxRetries   maximum number of retry attempts
     * @param initialDelay initial delay between retries
     * @param multiplier   backoff multiplier
     * @param jitter       symmetric jitter fraction in {@code [0, 1]}
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T retryable(int maxRetries, Duration initialDelay, double multiplier, double jitter) {
        this.retryConfig = new RetryConfig(maxRetries, initialDelay, multiplier, jitter);
        return (T) this;
    }

    /**
     * Enable lifecycle-aware event publishing.
     * <p>
     * When enabled, every published event is persisted to the {@link EventStore}
     * and its lifecycle status is managed according to the event's
     * {@link io.github.vovten.eventflow.lifecycle.EventLifecycle} level:
     * <ul>
     *   <li>{@code PERSISTED} — saved with UNDEFINED status, no further tracking</li>
     *   <li>{@code MANAGED} — saved with NEW status, full lifecycle tracking</li>
     * </ul>
     * Failed events are eligible for a durable retry executed by
     * {@link io.github.vovten.eventflow.lifecycle.retry.DeliveryRetryScheduler} or
     * {@link io.github.vovten.eventflow.lifecycle.retry.ProcessingRetryScheduler} when
     * retry routing is configured.
     *
     * @param eventStore the event store for persistence
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T lifecycleAware(EventStore eventStore) {
        this.persistentStore = eventStore;
        return (T) this;
    }

    /**
     * Enable lifecycle-aware publishing with durable delivery retries.
     *
     * @param eventStore          the event store for persistence
     * @param lifecycleRepository transactional lifecycle facade for delivery retries
     * @param options             publisher retry options
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T lifecycleAware(EventStore eventStore,
                            LifecycleRepository lifecycleRepository,
                            EventLifecyclePublisherOptions options) {
        this.persistentStore = eventStore;
        this.persistentRepository = lifecycleRepository;
        this.persistentOptions = options;
        return (T) this;
    }

    /**
     * Enables transactional outbox publishing with after-commit dispatch
     * ({@link OutboxMode#IMMEDIATE}).
     * <p>
     * The intent is persisted inside the business transaction and dispatched
     * through {@code TransactionSupport} callbacks after commit. Requires
     * lifecycle-aware configuration via {@link #lifecycleAware(EventStore)};
     * building without it fails fast. Calling this method implies
     * {@link OutboxMode#IMMEDIATE} unless {@link #outboxMode(OutboxMode)} set
     * another strategy explicitly.
     * <p>
     * <b>Note:</b> intended for core/non-Spring users and framework integrations.
     * Spring applications configure the same machinery declaratively through
     * {@code event-flow.publisher.transactional}, {@code outbox-enabled} and
     * {@code outbox-mode} properties — mixing both APIs on one builder wraps the
     * chain twice and is not supported.
     *
     * @param transactionSupport adapter observing the caller's transaction model
     *                           (must not be null)
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T transactional(TransactionSupport transactionSupport) {
        this.transactionSupport = Objects.requireNonNull(transactionSupport, "transactionSupport must not be null");
        return (T) this;
    }

    /**
     * Selects the transactional outbox delivery strategy explicitly.
     * <p>
     * {@link OutboxMode#POLLING} needs no {@code TransactionSupport}: publishing
     * persists the intent and the relay delivers committed rows.
     * {@link OutboxMode#IMMEDIATE} requires {@link #transactional(TransactionSupport)}
     * — building without it fails fast. Without any outbox call the builder keeps
     * its plain behavior (persist-and-dispatch in one call, no transaction coupling).
     * <p>
     * With {@link OutboxMode#POLLING} delivery belongs to the relay: retry
     * schedulers must be wired to a dispatch-capable publisher (the lifecycle
     * chain) — never to the persist-only publisher this mode builds, whose
     * re-publication would re-persist rows instead of delivering them.
     *
     * @param outboxMode the delivery strategy (must not be null)
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T outboxMode(OutboxMode outboxMode) {
        this.outboxMode = Objects.requireNonNull(outboxMode, "outboxMode must not be null");
        return (T) this;
    }

    /**
     * Sets the executor used for after-commit dispatch in
     * {@link OutboxMode#IMMEDIATE} outbox mode.
     * <p>
     * After-commit dispatch performs blocking publisher-side database work
     * (lifecycle-store updates): bound this executor near the JDBC pool size
     * to avoid exhausting connections under load. When not set (or {@code null}),
     * a default {@link DbExecutors} executor is used.
     *
     * @param outboxDeferredExecutor executor for after-commit dispatch, or null for the default
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T outboxDeferredExecutor(Executor outboxDeferredExecutor) {
        this.outboxDeferredExecutor = outboxDeferredExecutor;
        return (T) this;
    }

    /**
     * Sets the publish-failure listener for lifecycle-aware publishing.
     * <p>
     * The listener receives exactly one notification per failed publish attempt
     * (PERSISTED and MANAGED, including partial and retry publications); when not
     * set, failures are not reported. Intended for observability wiring — for
     * example, a Micrometer counter in Spring applications.
     *
     * @param publishFailureListener the listener, or null for no-op
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T publishFailureListener(PublishFailureListener publishFailureListener) {
        this.publishFailureListener = publishFailureListener;
        return (T) this;
    }

    /**
     * Sets the service name for ack filtering.
     * <p>
     * When set, events published through the persistent publisher will be stamped
     * with this service name in their metadata, allowing acknowledgment events
     * to be filtered by the originating service.
     *
     * @param service the service name
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T service(String service) {
        this.persistentService = service;
        return (T) this;
    }

    /**
     * Sets the insert strategy for the lifecycle persistence phase.
     * <p>
     * {@link EventLifecyclePublisher.InsertStrategy#AUTO} uses an atomic
     * insert-or-ignore when the configured {@link EventStore} supports it;
     * {@link EventLifecyclePublisher.InsertStrategy#SELECT_FIRST} forces the
     * find-first path. Has no effect when lifecycle-aware publishing is
     * not configured.
     *
     * @param insertStrategy insert strategy (must not be null)
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T insertStrategy(EventLifecyclePublisher.InsertStrategy insertStrategy) {
        this.insertStrategy = Objects.requireNonNull(insertStrategy, "insertStrategy must not be null");
        return (T) this;
    }

    /**
     * Sets the lifecycle resolver used by lifecycle-aware publishing.
     * <p>
     * Defaults to {@link LifecycleResolver#standard()}. Override to change how
     * an event's {@link io.github.vovten.eventflow.lifecycle.EventLifecycle} is
     * resolved — for example, to make {@code MANAGED} the default instead of
     * {@code PERSISTED}. Has no effect when lifecycle-aware publishing is not
     * configured.
     * <p>
     * The same resolver should also be supplied to the dispatcher
     * ({@code EventLifecycleDispatcher}) so that acknowledgment generation agrees
     * with the persistence decision.
     *
     * @param lifecycleResolver lifecycle resolver (must not be null)
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T lifecycleResolver(LifecycleResolver lifecycleResolver) {
        this.lifecycleResolver = Objects.requireNonNull(lifecycleResolver, "lifecycleResolver must not be null");
        return (T) this;
    }

    /**
     * Sets the executor that runs blocking lifecycle-store updates after a
     * publish completes.
     * <p>
     * Transports may complete their publish future on an IO thread (Kafka
     * producer callback, Netty event loop), so the executor must run store
     * updates elsewhere. Defaults to the shared bounded executor from
     * {@link DbExecutors}. Has no effect when lifecycle-aware publishing is not
     * configured.
     *
     * @param storeUpdater executor for blocking lifecycle-store updates (must not be null)
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T storeUpdater(Executor storeUpdater) {
        this.storeUpdater = Objects.requireNonNull(storeUpdater, "storeUpdater must not be null");
        return (T) this;
    }

    /**
     * Sets the batcher used for post-publish status updates.
     * <p>
     * When set, a successful lifecycle-managed publish submits a
     * {@code PublishedWrite} instead of updating the store on the store updater
     * thread. Has no effect when lifecycle-aware publishing is not configured.
     *
     * @param publishResultBatcher batcher for publish-result writes, or null to
     *                             keep per-event updates
     * @return this builder
     * @since 2.0.0
     */
    @SuppressWarnings("unchecked")
    public T publishResultBatcher(AckWriteBatcher publishResultBatcher) {
        this.publishResultBatcher = publishResultBatcher;
        return (T) this;
    }

    /**
     * Add a custom decorator to the publisher chain.
     * Decorators are applied in the order they are added.
     *
     * @param decorator function that transforms an EventPublisher into a decorated one
     * @return this builder
     */
    @SuppressWarnings("unchecked")
    public T withDecorator(DecoratorFunction decorator) {
        this.decorators.add(decorator);
        return (T) this;
    }

    /**
     * Build the EventPublisher instance with all configured features.
     *
     * @return configured EventPublisher
     * @throws IllegalStateException if no channels configured
     */
    public EventPublisher build() {
        if (channels.isEmpty()) {
            throw new IllegalStateException("At least one channel must be configured");
        }

        // Start with base publisher
        EventPublisher publisher = new ChannelEventPublisher(channels);

        // Apply custom decorators (innermost first)
        for (DecoratorFunction decorator : decorators) {
            publisher = decorator.apply(publisher);
            log.debug("Applied custom decorator: {}", decorator.getClass().getSimpleName());
        }

        // Apply retry if configured
        if (retryConfig != null) {
            publisher = new RetryEventPublisher(
                    publisher,
                    retryConfig.maxRetries,
                    retryConfig.initialDelay,
                    retryConfig.multiplier,
                    retryConfig.maxDelay,
                    retryConfig.jitter
            );
            log.debug("Applied retry decorator with maxRetries={}, initialDelay={}, multiplier={}, jitter={}",
                    retryConfig.maxRetries, retryConfig.initialDelay, retryConfig.multiplier,
                    retryConfig.jitter);
        }

        // Allow subclasses to decorate dispatch chain before lifecycle wrapping.
        publisher = decorateBeforeLifecycle(publisher);

        // Apply lifecycle-aware publisher if configured (wraps retry, so save/status update happens once)
        if (persistentStore != null) {
            Executor updater = storeUpdater != null
                    ? storeUpdater
                    : DbExecutors.executor("event-flow-store-updater");
            EventLifecyclePublisher lifecycle = new EventLifecyclePublisher(
                    EventLifecyclePublisherConfig.builder()
                            .origin(publisher)
                            .eventStore(persistentStore)
                            .service(persistentService)
                            .lifecycleResolver(lifecycleResolver)
                            .lifecycleRepository(persistentRepository)
                            .options(persistentOptions)
                            .insertStrategy(insertStrategy)
                            .storeUpdater(updater)
                            .publishResultBatcher(publishResultBatcher)
                            .publishFailureListener(publishFailureListener)
                            .build());
            log.debug("Applied{} EventLifecyclePublisher decorator (insertStrategy={}, resolver={})",
                    persistentRepository != null ? " retry-aware" : "",
                    insertStrategy, lifecycleResolver.getClass().getSimpleName());
            this.lifecyclePublisher = lifecycle;
            publisher = lifecycle;
        }

        // Apply transactional outbox decoration after lifecycle wrapping and before
        // subclass decorations: logging -> lifecycle -> outbox mode -> decorate().
        publisher = applyOutboxDecoration(publisher);

        // Allow subclasses to add additional decorations (e.g., transactional, logging) — always outermost
        publisher = decorate(publisher);
        return publisher;
    }

    /**
     * Wraps the built chain with the transactional outbox decorator when outbox
     * publishing was requested via {@link #transactional(TransactionSupport)} or
     * {@link #outboxMode(OutboxMode)}. Runs after lifecycle wrapping so both modes
     * dispatch exclusively through the lifecycle phases; subclass decorations stay
     * outermost. {@code transactional(support)} implies IMMEDIATE; an explicit
     * {@link #outboxMode(OutboxMode)} always wins.
     *
     * @param publisher the chain built up to now (lifecycle-wrapped when configured)
     * @return the decorated publisher
     * @throws IllegalStateException when outbox is requested without lifecycle-aware
     *         configuration, or IMMEDIATE mode lacks an explicit
     *         {@code TransactionSupport}
     */
    private EventPublisher applyOutboxDecoration(EventPublisher publisher) {
        if (transactionSupport == null && outboxMode == null) {
            return publisher;
        }
        if (persistentStore == null) {
            throw new IllegalStateException(
                    "Transactional outbox requires lifecycle-aware publishing: "
                            + "configure a store via lifecycleAware(...) before enabling outbox modes");
        }
        OutboxMode mode = outboxMode != null ? outboxMode : OutboxMode.IMMEDIATE;
        if (mode == OutboxMode.IMMEDIATE) {
            if (transactionSupport == null) {
                throw new IllegalStateException(
                        "OutboxMode.IMMEDIATE requires an explicit TransactionSupport: "
                                + "call transactional(support) or use OutboxMode.POLLING, which needs no adapter");
            }
            log.debug("Applying IMMEDIATE outbox decorator (persist in TX, dispatch after commit)");
            Executor outboxExecutor = outboxDeferredExecutor != null
                    ? outboxDeferredExecutor
                    : DbExecutors.executor("event-flow-outbox-publisher");
            return new OutboxTransactionalEventPublisher(publisher, lifecyclePublisher,
                    outboxExecutor, transactionSupport);
        }
        log.debug("Applying POLLING outbox decorator (the relay delivers committed rows)");
        return new PersistOnlyEventPublisher(lifecyclePublisher);
    }

    /**
     * Hook for subclasses to add additional decorations.
     * <p>
     * Default implementation returns the publisher unchanged.
     *
     * @param publisher the current publisher in the chain
     * @return decorated publisher (may be the same instance or a new one)
     */
    protected EventPublisher decorate(EventPublisher publisher) {
        return publisher;
    }

    /**
     * Hook for subclasses to decorate the dispatch chain before lifecycle-aware publishing is applied.
     * <p>
     * Used by Spring outbox wiring to keep logging/decorators around dispatch while allowing
     * lifecycle persistence to happen earlier (in business transaction).
     *
     * @param publisher the current publisher in the chain
     * @return decorated publisher (may be the same instance or a new one)
     */
    protected EventPublisher decorateBeforeLifecycle(EventPublisher publisher) {
        return publisher;
    }

    /**
     * Returns lifecycle publisher created by this builder, if lifecycle-aware mode is enabled.
     * <p>
     * Intended for framework integrations (e.g. Spring outbox wiring) that need access to
     * lifecycle phase methods.
     *
     * @return lifecycle publisher instance, or {@code null} when lifecycle-aware mode is not configured
     */
    protected EventLifecyclePublisher getLifecyclePublisher() {
        return lifecyclePublisher;
    }

    /**
     * Returns true when lifecycle-aware publishing is configured for this builder.
     *
     * @return {@code true} when lifecycle store configuration is present
     */
    protected boolean isLifecycleConfigured() {
        return persistentStore != null;
    }

    /**
     * Build and return the publisher, logging the final configuration.
     *
     * @return configured EventPublisher
     */
    public EventPublisher buildAndLog() {
        EventPublisher publisher = build();
        log.info("Built EventPublisher with configuration: channels={}, retry={}, lifecycle={}, customDecorators={}",
                channels.size(),
                retryConfig != null ? "enabled" : "disabled",
                persistentStore != null ? "enabled" : "disabled",
                decorators.size()
        );
        return publisher;
    }

    protected int getChannelsSize() {
        return channels.size();
    }

    RetryConfig getRetryConfig() {
        return retryConfig;
    }

    /**
     * Functional interface for custom decorators.
     */
    @FunctionalInterface
    public interface DecoratorFunction {
        /**
         * Applies decorator to the given publisher.
         *
         * @param publisher event publisher to decorate
         * @return decorated event publisher
         */
        EventPublisher apply(EventPublisher publisher);
    }

    /**
     * Internal configuration class for retry settings.
     */
    private static class RetryConfig {
        private static final Duration DEFAULT_MAX_DELAY = Duration.ofSeconds(10);

        final int maxRetries;
        final Duration initialDelay;
        final double multiplier;
        final double jitter;
        final Duration maxDelay;

        RetryConfig(int maxRetries, Duration initialDelay, double multiplier, double jitter) {
            this(maxRetries, initialDelay, multiplier, jitter, DEFAULT_MAX_DELAY);
        }

        RetryConfig(int maxRetries, Duration initialDelay, double multiplier,
                    double jitter, Duration maxDelay) {
            this.maxRetries = maxRetries;
            this.initialDelay = initialDelay;
            this.multiplier = multiplier;
            this.jitter = jitter;
            this.maxDelay = maxDelay;
        }
    }
}
