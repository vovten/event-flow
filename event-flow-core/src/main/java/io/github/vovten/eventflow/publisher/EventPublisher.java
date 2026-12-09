package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.event.DefaultEventBuilder;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.EventBuilder;
import io.github.vovten.eventflow.transport.SendResults;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Core interface for publishing events.
 * <p>
 * Implementations handle event delivery to configured channels (internal queues, external brokers).
 * Publishing is always asynchronous to avoid blocking the caller.
 * <p>
 * <b>Do not block on the returned future inside a transaction.</b>
 * Transactional and outbox decorators complete the future only after the
 * enclosing transaction commits. Calling {@link CompletableFuture#join()} or
 * {@code get()} from within that transaction deadlocks: the method cannot
 * return until the future completes, and the future cannot complete until the
 * transaction commits. Use {@code thenAccept}/{@code whenComplete} callbacks,
 * or await the result outside the transaction.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public interface EventPublisher {

    /**
     * Publish the event asynchronously.
     * <p>
     * The returned future completes with the transport delivery result. A
     * lifecycle-tracking decorator may persist or batch the event state on a
     * separate thread, so the stored status is not guaranteed to reflect the
     * outcome when the future completes. Use lifecycle acknowledgments (or read
     * the store again) when the persisted state matters. When a transactional
     * or outbox decorator is active, this future completes only after the
     * transaction commits — see the type-level note on blocking.
     *
     * @param event the event to publish
     * @return CompletableFuture that completes with SendResults
     */
    CompletableFuture<SendResults> publish(Event event);

    /**
     * Publish any Object as an event wrapped in an {@link Envelope} with auto-generated metadata.
     * <p>
     * Allows publishing plain Java objects (POJO/record) directly without any annotations.
     * The payload is automatically wrapped in an Envelope with:
     * <ul>
     *   <li>eventId - randomly generated UUID</li>
     *   <li>processId - null (use {@link #prepare(Object)} or {@link #publish(UUID, Object)} to set)</li>
     *   <li>occurredAt - current timestamp</li>
     * </ul>
     *
     * @param <T>     the payload type (any Object)
     * @param payload the object to publish as an event
     * @return CompletableFuture that completes with SendResults
     */
    default <T> CompletableFuture<SendResults> publish(T payload) {
        return publish(Envelope.of(payload));
    }

    /**
     * Publish any Object as an event with a specific processId.
     * <p>
     * Convenience method that wraps the payload in an {@link Envelope} with
     * the given processId, auto-generated eventId, and current timestamp.
     * Equivalent to {@code publish(Envelope.builder(payload).processId(processId).build())}.
     * <p>
     * Example:
     * <pre>{@code
     * UUID sagaId = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
     * publisher.publish(sagaId, new OrderCreated(orderId, email));
     * }</pre>
     *
     * @param <T>       the payload type (any Object)
     * @param processId the process identifier (e.g., saga ID) for correlation
     * @param payload   the object to publish as an event
     * @return CompletableFuture that completes with SendResults
     */
    default <T> CompletableFuture<SendResults> publish(UUID processId, T payload) {
        return publish(Envelope.builder(payload).processId(processId).build());
    }

    /**
     * Create an event builder for fine-grained control over envelope metadata.
     * <p>
     * Example:
     * <pre>{@code
     * publisher.prepare(new OrderCreated(orderId, email))
     *     .withProcessId(processId)
     *     .withMetadata("source", "web-api")
     *     .publish();
     * }</pre>
     *
     * @param <T>     the payload type
     * @param payload the domain object to wrap
     * @return new EventBuilder instance
     */
    default <T> EventBuilder<T> prepare(T payload) {
        return new DefaultEventBuilder<>(this, payload);
    }
}