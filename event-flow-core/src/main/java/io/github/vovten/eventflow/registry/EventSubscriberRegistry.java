package io.github.vovten.eventflow.registry;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.EventHandler;
import io.github.vovten.eventflow.EventSubscriber;
import io.github.vovten.eventflow.retry.policy.ListenerRetryPolicyResolver;
import io.github.vovten.eventflow.retry.policy.ResolvedRetryPolicy;
import io.github.vovten.eventflow.retry.policy.RetryPolicyRegistry;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Registry that discovers and manages event subscribers implementing the {@link EventSubscriber} interface.
 * <p>
 * This registry provides a type-safe approach to event listening by requiring subscribers
 * to explicitly implement the {@code EventSubscriber} interface. This makes subscriber
 * capabilities clear from the class definition and enables IDE support for discovery.
 * <p>
 * <b>Key features:</b>
 * <ul>
 *   <li>Interface-based subscriber discovery — explicit contract</li>
 *   <li>Support for multiple event types per subscriber</li>
 *   <li>Support for generic Event.class subscribers</li>
 *   <li>Type-safe event handling</li>
 * </ul>
 * <p>
 * <b>Subscriber implementation example:</b>
 * <pre>{@code
 * public class OrderCreatedSubscriber implements EventSubscriber {
 *
 *     @Override
 *     public List<Class<?>> events() {
 *         return List.of(OrderCreatedEvent.class);
 *     }
 *
 *     @Override
 *     public void onEvent(Event event) {
 *         OrderCreatedEvent orderEvent = (OrderCreatedEvent) event;
 *         System.out.println("Order created: " + orderEvent.getOrderId());
 *     }
 * }
 *
 * // Register subscriber
 * EventHandlerRegistry registry = new EventSubscriberRegistry();
 * registry.register(new OrderCreatedSubscriber());
 * }</pre>
 * <p>
 * <b>Multiple event types:</b>
 * A single subscriber can handle multiple event types:
 * <pre>{@code
 * public class MultiEventSubscriber implements EventSubscriber {
 *
 *     @Override
 *     public List<Class<?>> events() {
 *         return List.of(
 *             OrderCreatedEvent.class,
 *             OrderUpdatedEvent.class,
 *             OrderCancelledEvent.class
 *         );
 *     }
 *
 *     @Override
 *     public void onEvent(Event event) {
 *         // Handle all order events
 *     }
 * }
 * }</pre>
 * <p>
 * <b>Generic subscribers:</b>
 * Subscribers that return {@code Event.class} from {@code events()} will receive
 * all events, regardless of their specific type.
 * <p>
 * <b>Comparison with annotation-based registry:</b>
 * <ul>
 *   <li><b>Interface-based:</b> Explicit contract, IDE support, type-safe</li>
 *   <li><b>Annotation-based:</b> Less boilerplate, flexible method naming</li>
 * </ul>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 * @see EventSubscriber
 * @see Event
 * @see EventListenerRegistry
 */
public class EventSubscriberRegistry implements EventHandlerRegistry {

    /**
     * Map of event types to subscribers.
     * Key: Event class (can be any class, not just Event implementations)
     * Value: List of EventSubscriber instances
     * <p>
     * Thread-safe: uses ConcurrentHashMap + CopyOnWriteArrayList for read-heavy workload.
     */
    private final Map<Class<?>, List<EventSubscriber>> eventSubscribers;

    /**
     * Resolved retry policy per registered subscriber.
     */
    private final Map<EventSubscriber, ResolvedRetryPolicy> subscriberRetryPolicies;

    /**
     * Resolves named retry policies for subscribers.
     */
    private final ListenerRetryPolicyResolver retryPolicies;

    /**
     * Creates a new interface-based event subscriber registry with an isolated
     * policy registry and the shipped default policy.
     * Thread-safe for concurrent register/unregister/dispatch operations.
     */
    public EventSubscriberRegistry() {
        this(new ListenerRetryPolicyResolver(new RetryPolicyRegistry(), ResolvedRetryPolicy.defaults()));
    }

    /**
     * Creates a new registry using the given retry-policy resolver.
     *
     * @param retryPolicies the shared resolver (must not be null)
     */
    public EventSubscriberRegistry(ListenerRetryPolicyResolver retryPolicies) {
        this.eventSubscribers = new ConcurrentHashMap<>();
        this.subscriberRetryPolicies = new ConcurrentHashMap<>();
        this.retryPolicies = Objects.requireNonNull(retryPolicies, "retryPolicies must not be null");
    }

    /**
     * Creates a new registry using the given policy registry and default policy.
     *
     * @param retryPolicyRegistry the shared named policy registry (must not be null)
     * @param defaultRetryPolicy  the default policy (must not be null)
     */
    public EventSubscriberRegistry(RetryPolicyRegistry retryPolicyRegistry,
                                   ResolvedRetryPolicy defaultRetryPolicy) {
        this(new ListenerRetryPolicyResolver(retryPolicyRegistry, defaultRetryPolicy));
    }

    /**
     * Get all subscribers for the specified event type.
     * <p>
     * This method returns:
     * <ol>
     *   <li>Subscribers registered for the exact event class</li>
     *   <li>Subscribers registered for generic Event.class (if any)</li>
     * </ol>
     *
     * @param event the event to find subscribers for
     * @return list of subscribers for this event type
     */
    @Override
    public List<EventHandler> getHandlers(Event event) {
        List<EventHandler> handlers = new ArrayList<>();
        Class<?> eventType = resolveEventType(event);
        Class<?> actualClass = event.getClass();
        addAllSubscribers(handlers, eventType);

        if (!actualClass.equals(eventType)) {
            addAllSubscribers(handlers, actualClass);
        }
        addAllSubscribers(handlers, Event.class);
        return handlers;
    }

    /**
     * Add all subscribers registered for the given type to the handler list,
     * skipping any that are already present (to avoid duplicates).
     *
     * @param handlers the target handler list (modified in-place)
     * @param type     the event type to look up subscribers for
     */
    private void addAllSubscribers(List<EventHandler> handlers, Class<?> type) {
        List<EventSubscriber> subscribers = eventSubscribers.get(type);
        if (subscribers == null) {
            return;
        }
        for (EventSubscriber subscriber : subscribers) {
            if (!handlers.contains(subscriber)) {
                handlers.add(subscriber);
            }
        }
    }

    /**
     * Resolve the effective event type for handler lookup.
     * If the event is an Envelope, resolve to the payload type.
     * Otherwise, use the event's class.
     *
     * @param event the event to resolve
     * @return the resolved event type class
     */
    private static Class<?> resolveEventType(Event event) {
        if (event instanceof Envelope<?> envelope) {
            return envelope.payload().getClass();
        }
        return event.getClass();
    }

    /**
     * Get the number of registered event types.
     * <p>
     * Note: This counts unique event types, not individual subscriber instances.
     *
     * @return number of registered event types
     */
    @Override
    public int handlerCount() {
        return eventSubscribers.size();
    }

    /**
     * {@inheritDoc}
     *
     * @since 2.0.0
     */
    @Override
    public Set<Class<?>> knownEventTypes() {
        return Set.copyOf(eventSubscribers.keySet());
    }

    /**
     * Register an EventSubscriber instance.
     * <p>
     * The subscriber is registered for all event types returned by
     * {@link EventSubscriber#events()}.
     * <p>
     * Objects that do not implement EventSubscriber are silently ignored.
     *
     * @param eventSubscriber the subscriber to register
     */
    @Override
    public void register(Object eventSubscriber) {
        if (eventSubscriber instanceof EventSubscriber subscriber) {
            registerSubscriber(subscriber);
        }
    }

    /**
     * Unregister an EventSubscriber instance.
     *
     * @param eventSubscriber the subscriber to unregister
     * @return true if the subscriber was found and removed, false otherwise
     */
    @Override
    public boolean unregister(Object eventSubscriber) {
        if (!(eventSubscriber instanceof EventSubscriber subscriber)) {
            return false;
        }
        boolean removed = false;
        for (List<EventSubscriber> subscribers : eventSubscribers.values()) {
            if (subscribers.remove(subscriber)) {
                removed = true;
            }
        }
        if (removed) {
            subscriberRetryPolicies.remove(subscriber);
        }
        return removed;
    }

    /**
     * Check if an object is registered as an EventSubscriber.
     *
     * @param eventSubscriber the subscriber to check
     * @return true if registered, false otherwise
     */
    @Override
    public boolean isRegistered(Object eventSubscriber) {
        if (!(eventSubscriber instanceof EventSubscriber)) {
            return false;
        }
        return eventSubscribers.values().stream()
                .anyMatch(subscribers -> subscribers.contains(eventSubscriber));
    }

    /**
     * Merging is not supported for this registry implementation.
     *
     * @param registry the registry to merge
     * @throws UnsupportedOperationException always thrown
     */
    @Override
    public void merge(EventHandlerRegistry registry) {
        throw new UnsupportedOperationException("Merging registries is not supported");
    }

    /**
     * Register an EventSubscriber for all its declared event types.
     * <p>
     * The subscriber is added to the list for each event type it declares interest in.
     * Duplicate registrations are ignored.
     *
     * @param subscriber the subscriber to register
     */
    protected void registerSubscriber(EventSubscriber subscriber) {
        // Resolve first: an unknown reference must fail before the subscriber is stored.
        ResolvedRetryPolicy retryPolicy = retryPolicies.resolveReference(subscriber.retryPolicy());
        subscriberRetryPolicies.put(subscriber, retryPolicy);

        // Defensive copy to prevent external modification of subscriber.events()
        List<Class<?>> eventTypes = List.copyOf(subscriber.events());

        for (Class<?> event : eventTypes) {
            var subscribers = eventSubscribers.computeIfAbsent(event, k -> new CopyOnWriteArrayList<>());
            if (!subscribers.contains(subscriber)) {
                subscribers.add(subscriber);
            }
        }
    }

    @Override
    public ResolvedRetryPolicy retryPolicyFor(EventHandler handler) {
        if (handler instanceof EventSubscriber subscriber) {
            return subscriberRetryPolicies.getOrDefault(subscriber, retryPolicies.defaultPolicy());
        }
        return EventHandlerRegistry.super.retryPolicyFor(handler);
    }

    @Override
    public String name() {
        return "interface";
    }
}
