package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;

import java.util.List;

/**
 * A batch of internal lifecycle acknowledgments.
 * <p>
 * Publishing every {@code AcceptedAck}/{@code SuccessAck} as a separate queue
 * entry doubles the queue traffic of the business events and lets
 * acknowledgments occupy most of the local-queue capacity. This technical event
 * groups acknowledgments produced in a short window into one queue entry; the
 * {@link AckHandler} unwraps it and processes every acknowledgment with the
 * original semantics.
 * <p>
 * Only acknowledgments routed to the internal channel are batched. Acks that
 * must travel back to an external transport are published individually.
 *
 * @param acks the acknowledgments in this batch (must not be empty)
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record AckBatchEvent(List<LifecycleAckEvent> acks) implements Event {

    /**
     * Creates a batch and defensively copies the acknowledgment list.
     *
     * @param acks acknowledgments in publish order
     */
    public AckBatchEvent {
        acks = List.copyOf(acks);
        if (acks.isEmpty()) {
            throw new IllegalArgumentException("acks must not be empty");
        }
    }

    @Override
    public Class<?> type() {
        return AckBatchEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.NONE;
    }
}
