package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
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
 * Acknowledgments are grouped by their source channels, so a batch can travel
 * back to the internal local-queue or to an external transport (Kafka) exactly
 * like the individual acks would.
 *
 * @param acks     the acknowledgments in this batch (must not be empty)
 * @param channels the source channels of the acknowledgments
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public record AckBatchEvent(List<LifecycleAckEvent> acks,
                            List<Class<? extends EventChannel>> channels) implements Event {

    /**
     * Creates a batch and defensively copies both lists.
     *
     * @param acks     acknowledgments in publish order
     * @param channels source channels of the acknowledgments
     */
    public AckBatchEvent {
        acks = List.copyOf(acks);
        channels = List.copyOf(channels);
        if (acks.isEmpty()) {
            throw new IllegalArgumentException("acks must not be empty");
        }
        if (channels.isEmpty()) {
            throw new IllegalArgumentException("channels must not be empty");
        }
    }

    /**
     * Creates an internal-channel batch.
     *
     * @param acks acknowledgments in publish order
     */
    public AckBatchEvent(List<LifecycleAckEvent> acks) {
        this(acks, List.of(InternalEventChannel.class));
    }

    @Override
    public Class<?> type() {
        return AckBatchEvent.class;
    }

    @Override
    public EventLifecycle lifecycle() {
        return EventLifecycle.NONE;
    }

    @Override
    public List<Class<? extends EventChannel>> channels() {
        return channels;
    }
}
