package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;

import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Inspects an event <em>type</em> without an instance: reads what a class
 * declares about its channels and diagnoses contradictory declarations.
 * <p>
 * This is the type-level counterpart of {@link EventMetadataResolver}, which
 * works on instances. The split is deliberate: instance-level resolution is
 * the hot path used on every publish, while the methods here are used by
 * startup validation only, need reflection, and may instantiate a probe object.
 * Keeping them apart keeps the hot path free of reflection and keeps each
 * class focused on a single decision.
 * <p>
 * <b>Relationship to the runtime contract:</b> what is read here must match
 * what {@link EventMetadataResolver} would resolve from a real instance.
 * In particular, the {@link io.github.vovten.eventflow.event.annotation.Event @Event}
 * annotation wins over the {@link Event} interface methods, exactly as at runtime.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 * @see EventMetadataResolver
 */
public final class EventTypeIntrospection {

    private EventTypeIntrospection() {
    }

    /**
     * Resolves channels for an event <em>type</em>, reading what can be read
     * without instantiating the type:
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
