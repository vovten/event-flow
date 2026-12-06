package io.github.vovten.eventflow.support;

import com.fasterxml.jackson.annotation.JsonAlias;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.github.vovten.eventflow.event.TraceableEvent;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Test-only replacement for the removed {@code AbstractTraceableEvent}.
 * <p>
 * Keeps the same identifier/timestamp contract so existing test events keep
 * their identity through serialization, without exposing a production base
 * class that is superseded by {@code Envelope}.
 */
public abstract class AbstractTestEvent implements TraceableEvent {

    private final UUID eventId;
    private final UUID processId;
    private final Instant occurredAt;

    protected AbstractTestEvent() {
        this.eventId = UUID.randomUUID();
        this.processId = null;
        this.occurredAt = Instant.now();
    }

    protected AbstractTestEvent(UUID processId) {
        this.eventId = UUID.randomUUID();
        this.processId = processId;
        this.occurredAt = Instant.now();
    }

    protected AbstractTestEvent(UUID processId, Instant occurredAt) {
        this.eventId = UUID.randomUUID();
        this.processId = processId;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    protected AbstractTestEvent(Instant occurredAt) {
        this.eventId = UUID.randomUUID();
        this.processId = null;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    @JsonCreator
    protected AbstractTestEvent(
            @JsonProperty("eventId") @JsonAlias("uid") UUID eventId,
            @JsonProperty("processId") @JsonAlias("traceId") UUID processId,
            @JsonProperty("occurredAt") Instant occurredAt) {
        this.eventId = Objects.requireNonNull(eventId, "eventId must not be null");
        this.processId = processId;
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt must not be null");
    }

    @JsonGetter("eventId")
    @Override
    public UUID eventId() {
        return eventId;
    }

    @JsonGetter("processId")
    @Override
    public UUID processId() {
        return processId;
    }

    @JsonGetter("occurredAt")
    @Override
    public Instant occurredAt() {
        return occurredAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AbstractTestEvent that = (AbstractTestEvent) o;
        return eventId.equals(that.eventId);
    }

    @Override
    public int hashCode() {
        return eventId.hashCode();
    }

    @Override
    public String toString() {
        return String.format("%s{eventId=%s, processId=%s, occurredAt=%s, type=%s}",
                getClass().getSimpleName(),
                eventId,
                processId,
                occurredAt,
                type().getSimpleName()
        );
    }
}
