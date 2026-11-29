package io.github.vovten.eventflow.metrics;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.LifecycleAckEvent;

import java.util.function.IntSupplier;

/**
 * Optional observability facade for event-flow internals.
 * <p>
 * The library calls this interface from hot paths (local-queue transports,
 * lifecycle publisher) to expose queue and publish-failure counters. The
 * implementation is chosen at wiring time:
 * <ul>
 *   <li>{@link #NOOP} — used when no metrics backend is configured; every
 *       call is a no-op, so the library never requires an instrumentation
 *       dependency;</li>
 *   <li>{@link MicrometerEventFlowMetrics} — used when a
 *       {@code io.micrometer.core.instrument.MeterRegistry} bean is available
 *       (e.g. Spring Boot Actuator).</li>
 * </ul>
 * <p>
 * <b>Metrics contract</b> (names and tags are part of the public API):
 * <ul>
 *   <li>{@code event-flow.queue.size} — gauge, single value per shared deque;
 *       tags: {@code transport}. The out- and in-transport sides of a
 *       local-queue with the same transport name share one deque, so the
 *       gauge deliberately has no {@code side} tag;</li>
 *   <li>{@code event-flow.queue.enqueued} — counter of successful queue
 *       offers; tags: {@code kind}, {@code side}, {@code transport};</li>
 *   <li>{@code event-flow.queue.rejected} — counter of rejected offers
 *       (full queue); tags: {@code kind}, {@code side}, {@code transport}.
 *       A rejected ack means the delivery confirmation is lost — see
 *       {@code kind=ack};</li>
 *   <li>{@code event-flow.publish.failed} — counter of events the lifecycle
 *       publisher marked {@code FAILED} after a publish outcome; tag:
 *       {@code transport} (the destination that reported the failure, or
 *       {@code unknown} when no destination is known);</li>
 *   <li>{@code event-flow.ack.publish.failed} — counter of lifecycle ack
 *       publications that failed; tag: {@code transport}.</li>
 * </ul>
 * <p>
 * Tag values: {@code kind} is {@link #KIND_BUSINESS} or {@link #KIND_ACK}
 * (resolved via {@link #kindOf(Event)}); {@code side} is
 * {@link #SIDE_PUBLISHER} or {@link #SIDE_DISPATCHER}.
 *
 * @author Fedya GLM
 * @since 1.4.0
 */
public interface EventFlowMetrics {

    /**
     * Value of the {@code kind} tag for business events.
     */
    String KIND_BUSINESS = "business";

    /**
     * Value of the {@code kind} tag for lifecycle ack events.
     */
    String KIND_ACK = "ack";

    /**
     * Value of the {@code side} tag for the publisher (out-transport) side.
     */
    String SIDE_PUBLISHER = "publisher";

    /**
     * Value of the {@code side} tag for the dispatcher (in-transport) side.
     */
    String SIDE_DISPATCHER = "dispatcher";

    /**
     * Transport tag value used when a failed publish carries no destination
     * information (e.g. the underlying publisher completed exceptionally).
     */
    String TRANSPORT_UNKNOWN = "unknown";

    /** No-op implementation used when no metrics backend is wired. */
    EventFlowMetrics NOOP = new EventFlowMetrics() {
    };

    /**
     * Counts a successful offer into a local queue.
     *
     * @param kind      event kind, see {@link #kindOf(Event)}
     * @param side      queue side, {@link #SIDE_PUBLISHER} or {@link #SIDE_DISPATCHER}
     * @param transport transport name the queue belongs to
     */
    default void queueEnqueued(String kind, String side, String transport) {
    }

    /**
     * Counts a rejected offer into a full local queue. For
     * {@code kind=ack} this means a lifecycle confirmation was lost.
     *
     * @param kind      event kind, see {@link #kindOf(Event)}
     * @param side      queue side, {@link #SIDE_PUBLISHER} or {@link #SIDE_DISPATCHER}
     * @param transport transport name the queue belongs to
     */
    default void queueRejected(String kind, String side, String transport) {
    }

    /**
     * Counts an event the lifecycle publisher marked {@code FAILED} due to a
     * publish outcome.
     *
     * @param transport destination that reported the failure, or
     *                  {@link #TRANSPORT_UNKNOWN}
     */
    default void publishFailed(String transport) {
    }

    /**
     * Counts a lifecycle ack publication that failed.
     *
     * @param transport transport the ack was published to, or
     *                  {@link #TRANSPORT_UNKNOWN}
     */
    default void ackPublishFailed(String transport) {
    }

    /**
     * Registers the {@code event-flow.queue.size} gauge backed by the given
     * supplier. Called once per queue when the provider creates it.
     *
     * @param transport    transport name the queue belongs to
     * @param sizeSupplier live supplier of the queue size
     */
    default void registerQueueSize(String transport, IntSupplier sizeSupplier) {
    }

    /**
     * Resolves the {@code kind} tag value for an event.
     *
     * @param event the event being offered or published
     * @return {@link #KIND_ACK} for lifecycle ack events, {@link #KIND_BUSINESS} otherwise
     */
    static String kindOf(Event event) {
        return event instanceof LifecycleAckEvent ? KIND_ACK : KIND_BUSINESS;
    }
}
