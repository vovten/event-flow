package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;

/**
 * Presence of durable delivery retry as data: {@link None} (no repository, no
 * options) or {@link Durable} (a {@link LifecycleRepository} plus its
 * publisher options). The {@code DeliveryRetryCoordinator} reads this sealed
 * type and routes each publish outcome; it carries no behaviour of its own, so
 * the routing policy lives in exactly one place.
 * <p>
 * Both {@link Durable} components are non-null by construction: the publisher
 * assembles this variant only when a repository is present, and the
 * repository/options "both or neither" invariant is validated at the publisher
 * boundary (and, later, in the configuration object).
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
sealed interface RetryRouting {

    /**
     * No durable retry routing: publish results are recorded directly in the
     * event store.
     */
    record None() implements RetryRouting {
    }

    /**
     * Durable retry routing through a transactional lifecycle repository.
     *
     * @param repository the transactional lifecycle facade (non-null by construction)
     * @param options    publisher retry options (non-null by construction)
     */
    record Durable(LifecycleRepository repository, EventLifecyclePublisherOptions options)
            implements RetryRouting {
    }
}