package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.transport.SendResults;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Default implementation of {@link EventBuilder}.
 *
 * @param <T> the payload type
 * @since 1.1.0
 */
public final class DefaultEventBuilder<T> implements EventBuilder<T> {

    private final EventPublisher publisher;
    private final T payload;
    private UUID eventId;
    private UUID processId;
    private Instant occurredAt;
    private final Map<String, String> metadata;
    private List<Class<? extends EventChannel>> channels;

    public DefaultEventBuilder(EventPublisher publisher, T payload) {
        this.publisher = Objects.requireNonNull(publisher, "publisher must not be null");
        this.payload = Objects.requireNonNull(payload, "payload must not be null");
        this.occurredAt = Instant.now();
        this.metadata = new HashMap<>();
    }

    @Override
    public EventBuilder<T> withEventId(UUID eventId) {
        this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
        return this;
    }

    @Override
    public EventBuilder<T> withProcessId(UUID processId) {
        this.processId = Objects.requireNonNull(processId, "processId must not be null");
        return this;
    }

    @Override
    public EventBuilder<T> withOccurredAt(Instant occurredAt) {
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        return this;
    }

    @Override
    public EventBuilder<T> withMetadata(String key, String value) {
        Objects.requireNonNull(key, "metadata key must not be null");
        // Fail fast: Map.copyOf at publish time would throw an NPE without
        // pointing at the offending key.
        Objects.requireNonNull(value, "metadata value for key '" + key + "' must not be null");
        this.metadata.put(key, value);
        return this;
    }

    @Override
    public EventBuilder<T> withMetadata(Map<String, String> metadata) {
        Objects.requireNonNull(metadata, "metadata map must not be null");
        // Snapshot first: validating the caller's map and then copying it would
        // race with concurrent mutation, and a null could slip in between the
        // validation and putAll.
        Map<String, String> snapshot = new HashMap<>(metadata);
        for (Map.Entry<String, String> entry : snapshot.entrySet()) {
            Objects.requireNonNull(entry.getKey(), "metadata key must not be null");
            Objects.requireNonNull(entry.getValue(),
                    "metadata value for key '" + entry.getKey() + "' must not be null");
        }
        this.metadata.putAll(snapshot);
        return this;
    }

    @Override
    public EventBuilder<T> withChannels(List<Class<? extends EventChannel>> channels) {
        if (channels == null || channels.isEmpty()) {
            throw new IllegalArgumentException("At least one channel must be specified");
        }
        this.channels = channels;
        return this;
    }

    @Override
    public CompletableFuture<SendResults> publish() {
        Envelope<T> envelope = new Envelope<>(
                eventId != null ? eventId : UUID.randomUUID(),
                processId,
                occurredAt,
                payload,
                Map.copyOf(metadata),
                channels
        );
        return publisher.publish(envelope);
    }
}