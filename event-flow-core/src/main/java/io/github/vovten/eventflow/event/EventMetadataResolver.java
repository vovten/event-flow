package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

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
     * Resolves channels for an event <em>type</em>, reading what can be read
     * without instantiation:
     * <ol>
     *   <li>{@code @Event} annotation — read reflectively, no instance needed;</li>
     *   <li>{@link Event} implementors — a concrete class with a <b>public</b>
     *       no-arg constructor is instantiated to read {@link Event#channels()};</li>
     *   <li>plain payloads without annotation or interface — the framework default
     *       ({@link InternalEventChannel}), deterministic without instantiation.</li>
     * </ol>
     * <p>
     * Interfaces, abstract classes and {@link Event} implementors without a public
     * no-arg constructor are reported as unreadable (empty {@link Optional}): the
     * caller skips them instead of failing. This keeps startup validation working
     * for records and builder-style event types. Only the public no-arg
     * constructor ({@link Class#getConstructor()}) is used — never
     * {@code setAccessible(true)}.
     *
     * @param eventType the event class (may be null)
     * @return resolved channels, or empty when the type is unreadable without
     *         instantiation
     * @since 2.0.0
     */
    public static Optional<List<Class<? extends EventChannel>>> resolveChannelsForType(Class<?> eventType) {
        if (eventType == null) {
            return Optional.empty();
        }
        var annotation = eventType.getAnnotation(io.github.vovten.eventflow.event.annotation.Event.class);
        if (annotation != null) {
            return Optional.of(List.of(annotation.channels()));
        }
        if (!Event.class.isAssignableFrom(eventType)) {
            return Optional.of(List.of(InternalEventChannel.class));
        }
        if (eventType.isInterface() || Modifier.isAbstract(eventType.getModifiers())) {
            return Optional.empty();
        }
        try {
            Event instance = (Event) eventType.getConstructor().newInstance();
            return Optional.of(List.copyOf(instance.channels()));
        } catch (ReflectiveOperationException | RuntimeException e) {
            return Optional.empty();
        }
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
