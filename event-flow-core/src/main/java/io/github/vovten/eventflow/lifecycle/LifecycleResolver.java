package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.EventMetadataResolver;

/**
 * Resolves the {@link EventLifecycle} level for a given event.
 * <p>
 * Strategy-interface that encapsulates lifecycle resolution logic.
 * </p>
 * <p>
 * Standard resolution order (via {@link #standard()}):
 * <ol>
 *   <li>{@link io.github.vovten.eventflow.event.annotation.Event @Event} annotation on the event class
 *       (or on the payload class for {@link Envelope})</li>
 *   <li>{@link Event#lifecycle()} default method on the event interface</li>
 *   <li>{@link EventLifecycle#PERSISTED} as fallback for POJO payloads</li>
 * </ol>
 * <p>
 * The standard resolver is <b>not</b> a second policy: it delegates to
 * {@link EventMetadataResolver#resolveLifecycle(Object)}, the same method that
 * {@link Envelope#lifecycle()} uses. An {@link Envelope} needs no special case
 * here because its own {@code lifecycle()} already unwraps the payload and
 * applies exactly the same order.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
@FunctionalInterface
public interface LifecycleResolver {

    /**
     * Resolves the lifecycle level for the given event.
     *
     * @param event the event to resolve lifecycle for (must not be null)
     * @return the resolved lifecycle level (never null)
     */
    EventLifecycle resolve(Event event);

    /**
     * Returns the standard lifecycle resolver that checks the
     * {@link io.github.vovten.eventflow.event.annotation.Event @Event} annotation first, then falls back to
     * {@link Event#lifecycle()}, and finally to {@link EventLifecycle#PERSISTED}.
     *
     * @return standard lifecycle resolver
     */
    static LifecycleResolver standard() {
        return EventMetadataResolver::resolveLifecycle;
    }
}
