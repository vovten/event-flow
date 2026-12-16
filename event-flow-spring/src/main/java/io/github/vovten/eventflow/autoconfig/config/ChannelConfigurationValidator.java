package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties.ChannelValidation;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.EventTypeIntrospection;
import io.github.vovten.eventflow.publisher.EventPublisherConfigException;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Validates, at startup, that every channel declared by a known event type has a
 * matching {@link EventChannel} bean configured.
 * <p>
 * Without this check a missing channel surfaces only when the first event of that
 * type is published — long after deployment, possibly in production. Failing fast
 * turns a runtime routing error into an immediate configuration error.
 * <p>
 * The validator also reports event types that declare both {@code @Event} and
 * implement {@link io.github.vovten.eventflow.event.Event} (the annotation silently
 * wins), and types whose declared channels list is empty.
 * <p>
 * Discovery is limited to the event types the {@link EventHandlerRegistry} knows
 * about — the types someone actually consumes. An event type nobody handles cannot
 * be validated here, because the framework never learns of its existence.
 * <p>
 * Channels are read without instantiation wherever possible: {@code @Event}
 * annotation values are read reflectively; {@link io.github.vovten.eventflow.event.Event}
 * implementors are instantiated only when they are concrete classes with a public
 * no-arg constructor. Types that cannot be read that way (records without
 * {@code @Event}, abstract or interface declarations, payloads without a public
 * no-arg constructor) are skipped with a debug log and never fail startup.
 * <p>
 * The {@code off} mode is handled here, not by bean suppression: the validator is
 * always created and returns immediately from {@link #afterSingletonsInstantiated()}.
 * The handler registry is resolved lazily in the same callback, so validating never
 * force-initializes registry beans during bean creation.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public class ChannelConfigurationValidator implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(ChannelConfigurationValidator.class);

    private final Collection<EventChannel> channels;
    private final Supplier<EventHandlerRegistry> handlerRegistrySupplier;
    private final ChannelValidation mode;

    /**
     * Creates the validator.
     *
     * @param channels                configured channel beans
     * @param handlerRegistrySupplier lazy supplier of the registry used to discover
     *                                known event types; may be {@code null}, in which
     *                                case validation is skipped
     * @param mode                    {@code OFF} skips validation, {@code WARN} logs
     *                                problems, {@code FAIL} aborts startup
     */
    public ChannelConfigurationValidator(Collection<EventChannel> channels,
                                         Supplier<EventHandlerRegistry> handlerRegistrySupplier,
                                         ChannelValidation mode) {
        this.channels = channels == null ? List.of() : List.copyOf(channels);
        this.handlerRegistrySupplier = handlerRegistrySupplier;
        this.mode = Objects.requireNonNull(mode, "mode must not be null");
    }

    @Override
    public void afterSingletonsInstantiated() {
        if (mode == ChannelValidation.OFF) {
            log.debug("Skipping channel validation: disabled via event-flow.publisher.channel-validation");
            return;
        }
        EventHandlerRegistry handlerRegistry =
                handlerRegistrySupplier == null ? null : handlerRegistrySupplier.get();
        if (handlerRegistry == null) {
            log.debug("Skipping channel validation: no EventHandlerRegistry in this context");
            return;
        }
        Set<Class<? extends EventChannel>> configured = channels.stream()
                .map(EventChannel::getClass)
                .collect(Collectors.toUnmodifiableSet());
        Set<Class<?>> eventTypes = handlerRegistry.knownEventTypes();
        if (eventTypes.isEmpty()) {
            log.debug("Skipping channel validation: no known event types registered");
            return;
        }

        List<String> problems = new ArrayList<>();
        for (Class<?> eventType : eventTypes) {
            collectProblems(eventType, configured, problems);
        }
        if (problems.isEmpty()) {
            log.debug("Channel configuration validated for {} event type(s) against {} channel(s)",
                    eventTypes.size(), configured.size());
            return;
        }

        String report = "Event channel configuration problems detected:\n  - "
                + String.join("\n  - ", problems);
        if (mode == ChannelValidation.FAIL) {
            throw new EventPublisherConfigException(report);
        }
        log.warn(report);
    }

    private void collectProblems(Class<?> eventType,
                                 Set<Class<? extends EventChannel>> configured,
                                 List<String> problems) {
        String conflict = EventTypeIntrospection.describeConflict(eventType);
        if (conflict != null) {
            problems.add(conflict);
        }
        if (!isValidationCandidate(eventType)) {
            log.debug("Skipped channel validation for type {}: not a concrete event class",
                    eventType.getName());
            return;
        }
        Optional<List<Class<? extends EventChannel>>> declared =
                EventTypeIntrospection.resolveChannelsForType(eventType);
        if (declared.isEmpty()) {
            log.debug("Skipped channel validation for type {}: "
                    + "channels are not readable without instantiation", eventType.getName());
            return;
        }
        List<Class<? extends EventChannel>> declaredChannels = declared.get();
        if (declaredChannels.isEmpty()) {
            problems.add("Event type '" + eventType.getName()
                    + "' declares no channels; at least one channel is required");
            return;
        }
        List<String> missing = declaredChannels.stream()
                .filter(channelType -> !configured.contains(channelType))
                .map(Class::getSimpleName)
                .toList();
        if (!missing.isEmpty()) {
            problems.add("Event type '" + eventType.getName() + "' requires channel(s) "
                    + missing + " that are not configured. Configured: "
                    + configured.stream().map(Class::getSimpleName).toList());
        }
    }

    /**
     * Channel validation applies to concrete classes only: interfaces (including
     * {@link io.github.vovten.eventflow.event.Event} itself), primitives, arrays and
     * annotations are skipped — a declaration on them is either covered by the
     * annotation/interface rules above or not routable at all.
     *
     * @param eventType the candidate event type
     * @return {@code true} when channel validation can be attempted for the type
     */
    private static boolean isValidationCandidate(Class<?> eventType) {
        return eventType != null
                && !eventType.isInterface()
                && !eventType.isPrimitive()
                && !eventType.isArray()
                && !eventType.isAnnotation();
    }
}