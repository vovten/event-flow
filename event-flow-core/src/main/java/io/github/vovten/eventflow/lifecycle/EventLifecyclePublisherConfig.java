package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.lifecycle.store.EventStore;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.util.DbExecutors;

import java.util.Objects;
import java.util.concurrent.Executor;

/**
 * Immutable parameter object for {@link EventLifecyclePublisher}.
 * <p>
 * Replaces the eleven telescoping constructors of the publisher with one
 * canonical argument. Being a {@code record}, it gets {@code equals},
 * {@code hashCode} and {@code toString} for free, is never mutated after
 * construction and validates every invariant in exactly one place — its
 * canonical constructor.
 * <p>
 * Two invariants are enforced here rather than in the publisher:
 * <ul>
 *   <li>{@code lifecycleRepository} and {@code options} are both set or both
 *       absent: durable retry routing needs the repository, and the repository
 *       is only useful with its retry options;</li>
 *   <li>{@code service} must not be blank when durable retry routing is
 *       enabled, because retry ownership is keyed by the service name.</li>
 * </ul>
 * <p>
 * Use {@link #builder()} to construct instances; there is no public
 * all-arguments constructor by design, since ten positional parameters are
 * exactly the defect this type removes.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record EventLifecyclePublisherConfig(EventPublisher origin,
                                            EventStore eventStore,
                                            String service,
                                            LifecycleResolver lifecycleResolver,
                                            LifecycleRepository lifecycleRepository,
                                            EventLifecyclePublisherOptions options,
                                            EventLifecyclePublisher.InsertStrategy insertStrategy,
                                            Executor storeUpdater,
                                            AckWriteBatcher publishResultBatcher,
                                            PublishFailureListener publishFailureListener) {

    /**
     * Validates the configuration invariants.
     *
     * @throws NullPointerException     if a mandatory component is null
     * @throws IllegalArgumentException if the repository/options pair or the
     *                                  service name violates the retry invariant
     */
    public EventLifecyclePublisherConfig {
        Objects.requireNonNull(origin, "origin must not be null");
        Objects.requireNonNull(eventStore, "eventStore must not be null");
        Objects.requireNonNull(lifecycleResolver, "lifecycleResolver must not be null");
        Objects.requireNonNull(insertStrategy, "insertStrategy must not be null");
        Objects.requireNonNull(storeUpdater, "storeUpdater must not be null");
        if ((lifecycleRepository == null) != (options == null)) {
            throw new IllegalArgumentException(
                    "lifecycleRepository and options must be either both set or both null");
        }
        if (lifecycleRepository != null && (service == null || service.isBlank())) {
            throw new IllegalArgumentException("service must not be blank when retry routing is enabled");
        }
    }

    /**
     * Derives the retry routing variant from the repository/options pair.
     * <p>
     * The pair itself stays the public shape of the configuration; this method
     * converts validated absence or presence into the sealed data type the
     * collaborators consume, so no {@code != null} branching survives downstream.
     *
     * @return {@link RetryRouting.Durable} when a repository is configured,
     *         {@link RetryRouting.None} otherwise
     */
    RetryRouting retryRouting() {
        return lifecycleRepository != null
                ? new RetryRouting.Durable(lifecycleRepository, options)
                : new RetryRouting.None();
    }

    /**
     * Returns the failure listener, substituting the no-op instance for absence.
     *
     * @return the configured listener, or {@link PublishFailureListener#none()}
     */
    PublishFailureListener effectiveListener() {
        return publishFailureListener != null ? publishFailureListener : PublishFailureListener.none();
    }

    /**
     * Creates a builder pre-populated with the defaults used by the shortest
     * publisher constructors.
     *
     * @return a new mutable builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Mutable builder for {@link EventLifecyclePublisherConfig}.
     * <p>
     * Defaults mirror the legacy constructor chain: standard lifecycle resolver,
     * {@link EventLifecyclePublisher.InsertStrategy#AUTO}, the shared store-update
     * executor and no optional collaborators.
     *
     * @author Vladimir Aleshkov
     * @since 2.0.0
     */
    public static final class Builder {

        private EventPublisher origin;
        private EventStore eventStore;
        private String service;
        private LifecycleResolver lifecycleResolver = LifecycleResolver.standard();
        private LifecycleRepository lifecycleRepository;
        private EventLifecyclePublisherOptions options;
        private EventLifecyclePublisher.InsertStrategy insertStrategy = EventLifecyclePublisher.InsertStrategy.AUTO;
        private Executor storeUpdater = DbExecutors.executor("event-flow-store-updater");
        private AckWriteBatcher publishResultBatcher;
        private PublishFailureListener publishFailureListener;

        private Builder() {
        }

        /**
         * Sets the decorated publisher.
         *
         * @param value the underlying publisher
         * @return this builder
         */
        public Builder origin(EventPublisher value) {
            this.origin = value;
            return this;
        }

        /**
         * Sets the event store used for persistence and lifecycle tracking.
         *
         * @param value the event store
         * @return this builder
         */
        public Builder eventStore(EventStore value) {
            this.eventStore = value;
            return this;
        }

        /**
         * Sets the service identity used for ack filtering and retry ownership.
         *
         * @param value the service name, or null/blank to disable
         * @return this builder
         */
        public Builder service(String value) {
            this.service = value;
            return this;
        }

        /**
         * Sets the lifecycle resolver strategy.
         *
         * @param value the resolver, defaults to {@link LifecycleResolver#standard()}
         * @return this builder
         */
        public Builder lifecycleResolver(LifecycleResolver value) {
            this.lifecycleResolver = value;
            return this;
        }

        /**
         * Enables durable retry routing.
         *
         * @param value the transactional lifecycle facade
         * @return this builder
         */
        public Builder lifecycleRepository(LifecycleRepository value) {
            this.lifecycleRepository = value;
            return this;
        }

        /**
         * Sets the publisher retry options; must accompany a repository.
         *
         * @param value the retry options
         * @return this builder
         */
        public Builder options(EventLifecyclePublisherOptions value) {
            this.options = value;
            return this;
        }

        /**
         * Sets the insert strategy for the fresh-insert path.
         *
         * @param value the insert strategy, defaults to
         *              {@link EventLifecyclePublisher.InsertStrategy#AUTO}
         * @return this builder
         */
        public Builder insertStrategy(EventLifecyclePublisher.InsertStrategy value) {
            this.insertStrategy = value;
            return this;
        }

        /**
         * Sets the executor used for blocking lifecycle-store updates.
         *
         * @param value the executor, defaults to the shared bounded executor
         * @return this builder
         */
        public Builder storeUpdater(Executor value) {
            this.storeUpdater = value;
            return this;
        }

        /**
         * Sets the optional batcher for post-publish status updates.
         *
         * @param value the batcher, or null to update the store directly
         * @return this builder
         */
        public Builder publishResultBatcher(AckWriteBatcher value) {
            this.publishResultBatcher = value;
            return this;
        }

        /**
         * Sets the optional publish-failure listener.
         *
         * @param value the listener, or null for the no-op behaviour
         * @return this builder
         */
        public Builder publishFailureListener(PublishFailureListener value) {
            this.publishFailureListener = value;
            return this;
        }

        /**
         * Builds and validates the configuration.
         *
         * @return an immutable configuration
         * @throws NullPointerException     if a mandatory component is missing
         * @throws IllegalArgumentException if an invariant is violated
         */
        public EventLifecyclePublisherConfig build() {
            return new EventLifecyclePublisherConfig(origin, eventStore, service, lifecycleResolver,
                    lifecycleRepository, options, insertStrategy, storeUpdater,
                    publishResultBatcher, publishFailureListener);
        }
    }
}
