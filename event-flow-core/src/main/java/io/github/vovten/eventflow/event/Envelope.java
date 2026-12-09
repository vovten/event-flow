package io.github.vovten.eventflow.event;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Envelope wrapper for events that adds technical metadata.
 * <p>
 * Automatically captures: eventId (UUID), occurredAt (Instant).
 * processId is optional and can be set via {@link Builder} or the constructor.
 * Additional metadata can be added via {@link #metadata()}.
 * <p>
 * The envelope implements {@link Event} interface, so it passes through
 * existing transport infrastructure without modifications.
 *
 * @param <T> the type of the wrapped payload
 * @author Vladimir Aleshkov
 * @since 1.1.0
 */
public final class Envelope<T> implements TraceableEvent {

    /**
     * Unique event identifier.
     */
    private final UUID eventId;
    /**
     * Process identifier for correlation (e.g., saga ID), may be null.
     */
    private final UUID processId;
    /**
     * Timestamp when the event occurred.
     */
    private final Instant occurredAt;
    /**
     * Additional metadata entries.
     */
    private final Map<String, String> metadata;

    /**
     * Wrapped event payload.
     */
    @JsonTypeInfo(use = JsonTypeInfo.Id.CLASS)
    private final T payload;

    /**
     * Resolved routing channels
     */
    @JsonIgnore
    private final transient List<Class<? extends EventChannel>> channels;

    @JsonCreator
    public Envelope(
            @JsonProperty("eventId") UUID eventId,
            @JsonProperty("processId") UUID processId,
            @JsonProperty("occurredAt") Instant occurredAt,
            @JsonProperty("payload") T payload,
            @JsonProperty("metadata") Map<String, String> metadata) {
        this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
        this.processId = processId;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        this.payload = requirePayload(payload);
        this.metadata = metadata != null ? Map.copyOf(metadata) : Map.of();
        this.channels = EventMetadataResolver.resolveChannels(payload);
    }

    /**
     * Creates an envelope with explicitly routed channels.
     * <p>
     * The given channels take priority over the payload's {@link Event} annotation.
     * A null or empty list falls back to payload-based resolution. Used by the
     * retry scheduler to reconstruct an envelope whose channels were stored
     * separately in the event store.
     *
     * @param eventId        the unique event identifier
     * @param processId      the process identifier, may be null
     * @param occurredAt     the timestamp when the event occurred
     * @param payload        the wrapped event payload
     * @param metadata       additional metadata, may be null
     * @param channels       explicit channel classes, may be null or empty
     */
    public Envelope(
            UUID eventId,
            UUID processId,
            Instant occurredAt,
            T payload,
            Map<String, String> metadata,
            List<Class<? extends EventChannel>> channels) {
        this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
        this.processId = processId;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
        this.payload = requirePayload(payload);
        this.metadata = metadata != null ? Map.copyOf(metadata) : Map.of();
        this.channels = EventMetadataResolver.resolveChannels(payload, channels);
    }

    /**
     * Create envelope with auto-generated eventId, null processId, and current timestamp.
     * Channels are resolved from payload's {@link Event} annotation, or default to internal.
     *
     * @param <T>     the payload type
     * @param payload the event to wrap
     * @return new envelope instance
     */
    public static <T> Envelope<T> of(T payload) {
        return new Envelope<>(
                UUID.randomUUID(),
                null,
                Instant.now(),
                payload,
                Map.of(),
                null
        );
    }

    /**
     * Create envelope with auto-generated eventId, null processId, and specified channels.
     * Channels take priority over payload's {@link Event} annotation.
     *
     * @param <T>      the payload type
     * @param payload  the domain event to wrap
     * @param channels channel classes for routing
     * @return new envelope instance
     * @throws IllegalArgumentException if channels array is empty
     */
    @SafeVarargs
    public static <T> Envelope<T> of(T payload, Class<? extends EventChannel>... channels) {
        Objects.requireNonNull(channels, "channels must not be null");
        if (channels.length == 0) {
            throw new IllegalArgumentException("At least one channel must be specified");
        }
        return new Envelope<>(
                UUID.randomUUID(),
                null,
                Instant.now(),
                payload,
                Map.of(),
                List.of(channels)
        );
    }

    /**
     * Starts building an envelope around the given payload.
     * <p>
     * Preferred over the {@code of(...)} overloads when more than one piece of
     * technical metadata must be set: argument order in {@code of(...)} is easy
     * to confuse, and positional overloads cannot be told apart when the payload
     * itself is a {@link UUID}.
     * <pre>{@code
     * Envelope.builder(payload)
     *         .eventId(orderId)
     *         .processId(sagaId)
     *         .channels(ExternalEventChannel.class)
     *         .build();
     * }</pre>
     *
     * @param payload the event to wrap (must not be null)
     * @param <T>     the payload type
     * @return a new builder
     */
    public static <T> Builder<T> builder(T payload) {
        return new Builder<>(payload);
    }

    /**
     * @return the unique event identifier
     */
    @JsonGetter("eventId")
    @Override
    public UUID eventId() {
        return eventId;
    }

    /**
     * @return the process identifier for correlation (e.g., saga ID)
     */
    @JsonGetter("processId")
    @Override
    public UUID processId() {
        return processId;
    }

    /**
     * @return the timestamp when the event occurred
     */
    @JsonGetter("occurredAt")
    @Override
    public Instant occurredAt() {
        return occurredAt;
    }

    /**
     * @return the wrapped event payload
     */
    @JsonGetter("payload")
    public T payload() {
        return payload;
    }

    /**
     * @return additional metadata associated with the event
     */
    @JsonGetter("metadata")
    public Map<String, String> metadata() {
        return metadata;
    }

    /**
     * Returns a new {@code Envelope} with the same properties plus an additional
     * metadata entry. The explicit {@code channels} (if any) are preserved.
     *
     * @param key   metadata key
     * @param value metadata value
     * @return a new envelope with the merged metadata
     */
    public Envelope<T> withAdditionalMetadata(String key, String value) {
        Map<String, String> newMetadata = new HashMap<>(this.metadata);
        newMetadata.put(key, value);
        return new Envelope<>(
                this.eventId, this.processId, this.occurredAt, this.payload,
                newMetadata, this.channels
        );
    }

    /**
     * @return the actual type of the wrapped payload
     */
    @Override
    public Class<?> type() {
        return payload.getClass();
    }

    /**
     * @return the resolved channels for this envelope, determined at construction
     *         time (explicit channels → annotation → interface override → internal)
     */
    @Override
    public List<Class<? extends EventChannel>> channels() {
        return channels;
    }

    /**
     * Resolves the lifecycle level for this envelope.
     * <p>
     * Resolution priority:
     * <ol>
     *   <li>{@link Event @Event} annotation on the payload class</li>
     *   <li>{@link Event#lifecycle()} default method (if payload implements Event)</li>
     *   <li>{@link EventLifecycle#PERSISTED} as fallback for POJO payloads</li>
     * </ol>
     *
     * @return resolved lifecycle level
     */
    @Override
    public EventLifecycle lifecycle() {
        return LifecycleResolver.standard().resolve(this);
    }

    /**
     * Two envelopes are equal when their {@code eventId} is equal.
     * <p>
     * This is deliberate event-identity semantics used by idempotency and
     * deduplication: the payload, metadata and channel routing are not part of
     * the identity. Two envelopes with the same {@code eventId} but different
     * payloads are therefore considered the same event.
     *
     * @param o the object to compare
     * @return true when the event ids match
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Envelope<?> envelope = (Envelope<?>) o;
        return eventId.equals(envelope.eventId);
    }

    @Override
    public int hashCode() {
        return eventId.hashCode();
    }

    @Override
    public String toString() {
        return String.format("Envelope{eventId=%s, processId=%s, occurredAt=%s, payload=%s}",
                eventId, processId, occurredAt, payload);
    }

    /**
     * Validates the payload: it must be non-null and must not be another
     * {@link Envelope}, to prevent nested envelopes.
     *
     * @param payload the payload to validate
     * @param <T>     the payload type
     * @return the validated payload
     * @throws IllegalArgumentException if the payload is another {@link Envelope}
     */
    private static <T> T requirePayload(T payload) {
        Objects.requireNonNull(payload, "payload must not be null");
        if (payload instanceof Envelope<?>) {
            throw new IllegalArgumentException("payload must not be an Envelope");
        }
        return payload;
    }

    /**
     * Fluent builder for {@link Envelope}.
     * <p>
     * Unset values get the same defaults as {@link #of(Object)}: a random eventId,
     * no processId, the current timestamp, empty metadata and payload-resolved channels.
     *
     * @param <T> the type of the wrapped payload
     */
    public static final class Builder<T> {

        private final T payload;
        private UUID eventId;
        private UUID processId;
        private Instant occurredAt;
        private final Map<String, String> metadata = new HashMap<>();
        private List<Class<? extends EventChannel>> channels;

        private Builder(T payload) {
            this.payload = Objects.requireNonNull(payload, "payload must not be null");
        }

        /**
         * @param eventId explicit event identifier; random when not set
         * @return this builder
         */
        public Builder<T> eventId(UUID eventId) {
            this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
            return this;
        }

        /**
         * @param processId correlation / saga identifier
         * @return this builder
         */
        public Builder<T> processId(UUID processId) {
            this.processId = processId;
            return this;
        }

        /**
         * @param occurredAt occurrence timestamp; now when not set
         * @return this builder
         */
        public Builder<T> occurredAt(Instant occurredAt) {
            this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
            return this;
        }

        /**
         * Adds a single metadata entry.
         *
         * @param key   metadata key (must not be null)
         * @param value metadata value (must not be null)
         * @return this builder
         */
        public Builder<T> metadata(String key, String value) {
            Objects.requireNonNull(key, "metadata key must not be null");
            Objects.requireNonNull(value, "metadata value must not be null");
            this.metadata.put(key, value);
            return this;
        }

        /**
         * Adds all given metadata entries.
         *
         * @param entries metadata entries, may be null
         * @return this builder
         */
        public Builder<T> metadata(Map<String, String> entries) {
            if (entries != null) {
                entries.forEach(this::metadata);
            }
            return this;
        }

        /**
         * Sets explicit channels, overriding the payload's {@code @Event} annotation.
         *
         * @param channels channel classes (must not be null or empty)
         * @return this builder
         * @throws IllegalArgumentException if no channel is given
         */
        @SafeVarargs
        public final Builder<T> channels(Class<? extends EventChannel>... channels) {
            Objects.requireNonNull(channels, "channels must not be null");
            if (channels.length == 0) {
                throw new IllegalArgumentException("At least one channel must be specified");
            }
            this.channels = List.of(channels);
            return this;
        }

        /**
         * Sets explicit channels, overriding the payload's {@code @Event} annotation.
         *
         * @param channels channel classes (must not be null or empty)
         * @return this builder
         * @throws IllegalArgumentException if the list is empty
         */
        public Builder<T> channels(List<Class<? extends EventChannel>> channels) {
            Objects.requireNonNull(channels, "channels must not be null");
            if (channels.isEmpty()) {
                throw new IllegalArgumentException("At least one channel must be specified");
            }
            this.channels = List.copyOf(channels);
            return this;
        }

        /**
         * Builds the envelope.
         *
         * @return a new envelope instance
         */
        public Envelope<T> build() {
            return new Envelope<>(
                    eventId != null ? eventId : UUID.randomUUID(),
                    processId,
                    occurredAt != null ? occurredAt : Instant.now(),
                    payload,
                    metadata,
                    channels);
        }
    }
}