package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;

import java.util.List;
import java.util.Objects;

/**
 * Single source of truth for resolving event metadata (channels and lifecycle)
 * from a concrete event <em>instance</em>.
 * <b>Resolution order</b> for both channels and lifecycle:
 * <ol>
 *   <li>explicitly supplied value (if any);</li>
 *   <li>{@link io.github.vovten.eventflow.event.annotation.Event @Event} annotation on the payload class;</li>
 *   <li>{@link Event#channels()} / {@link Event#lifecycle()} when the payload implements {@link Event};</li>
 *   <li>framework default ({@link InternalEventChannel} / {@link EventLifecycle#PERSISTED}).</li>
 * </ol>
 * <p>
 * The annotation always wins over the interface methods. Type-level inspection
 * that does not require an instance — startup validation, conflict diagnostics —
 * lives in {@link EventTypeIntrospection}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 * @see EventTypeIntrospection
 */
public final class EventMetadataResolver {

    private EventMetadataResolver() {
    }

    /**
     * Resolves the <em>effective</em> lifecycle level for a payload.
     * <p>
     * "Effective" means what the framework will actually apply — annotation
     * first, then {@link Event#lifecycle()}, then the default. This is the
     * single policy used both by {@link Envelope#lifecycle()} and by
     * {@link io.github.vovten.eventflow.lifecycle.LifecycleResolver#standard()},
     * so the declared and the applied level cannot drift apart.
     *
     * @param payload the event payload (must not be null)
     * @return the resolved lifecycle level, never null
     */
    public static EventLifecycle resolveLifecycle(Object payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        var annotation = payload.getClass().getAnnotation(io.github.vovten.eventflow.event.annotation.Event.class);
        if (annotation != null) {
            return annotation.lifecycle();
        }
        if (payload instanceof Event event) {
            return event.lifecycle();
        }
        return EventLifecycle.PERSISTED;
    }

    /**
     * Resolves channels for a payload when no explicit channels are given.
     *
     * @param payload the event payload (must not be null)
     * @return immutable, non-null list of channel classes
     */
    public static List<Class<? extends EventChannel>> resolveChannels(Object payload) {
        return resolveChannels(payload, null);
    }

    /**
     * Resolves the <em>effective</em> channels for a payload, honouring an
     * explicit override first.
     * <p>
     * An explicit list (for example, channels restored from the event store)
     * takes precedence: it records the routing decision that was made when the
     * event was first accepted, which must survive a retry unchanged.
     *
     * @param payload  the event payload (must not be null)
     * @param explicit explicitly supplied channels, may be null or empty
     * @return immutable, non-null list of channel classes
     */
    public static List<Class<? extends EventChannel>> resolveChannels(
            Object payload, List<Class<? extends EventChannel>> explicit) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (explicit != null && !explicit.isEmpty()) {
            return List.copyOf(explicit);
        }
        var annotation = payload.getClass().getAnnotation(io.github.vovten.eventflow.event.annotation.Event.class);
        if (annotation != null) {
            return List.of(annotation.channels());
        }
        if (payload instanceof Event event) {
            return List.copyOf(event.channels());
        }
        return List.of(InternalEventChannel.class);
    }
}
