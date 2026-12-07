package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisherOptions;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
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
     *   <li>{@code PERSISTED} — saved with UNDEFINED status; a failed publication
     *       is marked FAILED with the error details, no automatic retry</li>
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
        if (retryConfig != null && persistentRepository != null && persistentOptions != null) {
            throw new IllegalStateException(
                    "In-memory publisher retry cannot be combined with durable lifecycle "
                            + "delivery retries: the retry campaign would outlive the watchdog "
                            + "and claim timeouts and cause duplicate publish campaigns. "
                            + "Disable retryable or use lifecycleAware without a retry repository.");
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
            EventLifecyclePublisher lifecycle;
            if (persistentRepository != null && persistentOptions != null) {
                lifecycle = new EventLifecyclePublisher(publisher, persistentStore,
                        persistentService, lifecycleResolver, persistentRepository, persistentOptions,
                        insertStrategy, updater, publishResultBatcher);
                log.debug("Applied retry-aware EventLifecyclePublisher decorator (insertStrategy={}, resolver={})",
                        insertStrategy, lifecycleResolver.getClass().getSimpleName());
            } else {
                lifecycle = new EventLifecyclePublisher(publisher, persistentStore, persistentService,
                        lifecycleResolver, null, null, insertStrategy, updater, publishResultBatcher);
                log.debug("Applied EventLifecyclePublisher decorator (insertStrategy={}, resolver={})",
                        insertStrategy, lifecycleResolver.getClass().getSimpleName());
            }
            this.lifecyclePublisher = lifecycle;
            publisher = lifecycle;
        }

        // Allow subclasses to add additional decorations (e.g., transactional, logging) — always outermost
        publisher = decorate(publisher);
        return publisher;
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
