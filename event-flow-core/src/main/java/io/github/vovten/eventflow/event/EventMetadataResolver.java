package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Single source of truth for resolving event metadata (channels and lifecycle)
 * from an event payload.
 * <b>Resolution order</b> for both channels and lifecycle:
 * <ol>
 *   <li>explicitly supplied value (if any);</li>
 *   <li>{@link io.github.vovten.eventflow.event.annotation.Event @Event} annotation on the payload class;</li>
 *   <li>{@link Event#channels()} / {@link Event#lifecycle()} when the payload implements {@link Event};</li>
 *   <li>framework default ({@link InternalEventChannel} / {@link EventLifecycle#PERSISTED}).</li>
 * </ol>
 * <p>
 * <b>Conflict detection:</b> a class carrying both the {@code @Event} annotation
 * and implementing {@link Event} is ambiguous — the annotation silently wins and
 * ignores the interface methods. {@link #describeConflict(Class)} renders a
 * human-readable description used for startup diagnostics.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class EventMetadataResolver {

    private EventMetadataResolver() {
    }

    /**
     * Resolves the lifecycle level for a payload.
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
     * Resolves channels, honouring an explicit override first.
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

    /**
     * Returns {@code true} when the given type both implements {@link Event}
     * and carries the {@code @Event} annotation.
     * <p>
     * Such a type is ambiguous: the annotation silently overrides the
     * interface methods, which is rarely what the author intended.
     *
     * @param eventType the event class to check (may be null)
     * @return {@code true} when both declarations are present
     */
    public static boolean hasConflict(Class<?> eventType) {
        if (eventType == null) {
            return false;
        }
        return Event.class.isAssignableFrom(eventType)
                && eventType.isAnnotationPresent(io.github.vovten.eventflow.event.annotation.Event.class);
    }

    /**
     * Builds a human-readable description of an ambiguous event class, showing
     * what the interface declares versus what the annotation will actually apply.
     * Returns {@code null} when there is no conflict.
     *
     * @param eventType the event class to describe
     * @return the description, or {@code null} when there is no conflict
     */
    public static String describeConflict(Class<?> eventType) {
        if (!hasConflict(eventType)) {
            return null;
        }
        var annotation = eventType.getAnnotation(io.github.vovten.eventflow.event.annotation.Event.class);
        EventLifecycle declaredLifecycle;
        List<Class<? extends EventChannel>> declaredChannels;
        try {
            Event probe = (Event) eventType.getDeclaredConstructor().newInstance();
            declaredLifecycle = probe.lifecycle();
            declaredChannels = probe.channels();
        } catch (ReflectiveOperationException e) {
            return "Class '" + eventType.getName() + "' has both @Event annotation and implements Event. "
                    + "The annotation takes precedence; interface methods lifecycle()/channels() are ignored.";
        }
        return "Class '" + eventType.getName() + "' has both @Event annotation and implements Event. "
                + "The annotation wins: lifecycle=" + annotation.lifecycle()
                + " (interface declares " + declaredLifecycle + "), channels="
                + Arrays.toString(annotation.channels())
                + " (interface declares " + declaredChannels + "). "
                + "Use either the annotation or the interface, not both.";
    }
}
