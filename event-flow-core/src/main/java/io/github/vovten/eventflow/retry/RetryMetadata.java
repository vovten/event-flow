package io.github.vovten.eventflow.retry;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Envelope metadata keys used to correlate acknowledgments with the retry
 * context of the dispatch that produced them.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class RetryMetadata {

    private static final Logger log = LoggerFactory.getLogger(RetryMetadata.class);

    /**
     * Upper bound for an accepted attempt number.
     * <p>
     * The attempt number is ordinary envelope metadata: it arrives from the
     * broker and nothing in the wire format proves it was set by this library.
     * A value above this bound is not a legitimate retry (no configured policy
     * reaches it) but it does poison the dispatch — a large attempt exhausts the
     * local retry budget, so a forged value silently disables handler retries.
     * <p>
     * Clamping bounds the damage and makes the anomaly visible in the log. It is
     * <em>not</em> a trust boundary: a forged value below the bound is still
     * accepted, so closing this properly requires a signed or store-derived
     * retry context.
     *
     * @since 1.5.0
     */
    public static final int MAX_ATTEMPT = 1_000;

    /**
     * Retry context of the dispatch: {@link RetryKind#DELIVERY} or
     * {@link RetryKind#PROCESSING}.
     */
    public static final String RETRY_KIND = "retryKind";

    /**
     * 1-based attempt number within the retry context.
     */
    public static final String ATTEMPT = "attempt";

    private RetryMetadata() {
    }

    /**
     * Reads the current attempt number from the event's Envelope metadata.
     * Absent or invalid values default to {@code 1}. Values above
     * {@link #MAX_ATTEMPT} are clamped to it with a warning.
     *
     * @param event the event to inspect
     * @return the 1-based attempt number, never above {@link #MAX_ATTEMPT}
     */
    public static int attempt(Event event) {
        if (event instanceof Envelope<?> envelope) {
            String value = envelope.metadata().get(ATTEMPT);
            if (value != null && !value.isBlank()) {
                try {
                    int attempt = Integer.parseInt(value);
                    if (attempt > MAX_ATTEMPT) {
                        log.warn("Event carries an out-of-range '{}' value ({}), clamping to {}. "
                                        + "The value can only come from forged or corrupted metadata; "
                                        + "local retries for this dispatch are effectively exhausted.",
                                ATTEMPT, attempt, MAX_ATTEMPT);
                        return MAX_ATTEMPT;
                    }
                    return attempt >= 1 ? attempt : 1;
                } catch (NumberFormatException ignored) {
                    return 1;
                }
            }
        }
        return 1;
    }

    /**
     * Checks whether an event already carries an explicit retry context.
     * <p>
     * Scheduler-initiated re-publishes set both keys; a first publish has no
     * retry context.
     *
     * @param event the event to inspect
     * @return true if both retry metadata keys are present
     */
    public static boolean hasContext(Event event) {
        return event instanceof Envelope<?> envelope
                && envelope.metadata().containsKey(RETRY_KIND)
                && envelope.metadata().containsKey(ATTEMPT);
    }

    /**
     * Stamps the retry context into an event.
     * <p>
     * Envelopes receive two extra metadata entries. A raw event is wrapped in
     * a new {@link Envelope} so the consumer can echo the retry context in its
     * acknowledgment. Raw events have no envelope metadata of their own, so the
     * stored event identifier is used for the wrapper.
     *
     * @param event     the event to stamp
     * @param eventId   identifier of the stored event
     * @param retryKind retry context of the dispatch
     * @param attempt   1-based attempt number
     * @return the stamped event
     * @throws IllegalArgumentException if {@code attempt} is less than 1
     */
    public static Event stamp(Event event, UUID eventId, RetryKind retryKind, int attempt) {
        Objects.requireNonNull(event, "event must not be null");
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(retryKind, "retryKind must not be null");
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
        if (event instanceof Envelope<?> envelope) {
            return envelope
                    .withAdditionalMetadata(RETRY_KIND, retryKind.name())
                    .withAdditionalMetadata(ATTEMPT, Integer.toString(attempt));
        }
        UUID processId = event instanceof TraceableEvent traceable ? traceable.processId() : null;
        Instant occurredAt = event instanceof TraceableEvent traceable ? traceable.occurredAt() : Instant.now();
        Map<String, String> metadata = Map.of(
                RETRY_KIND, retryKind.name(),
                ATTEMPT, Integer.toString(attempt));
        return new Envelope<>(eventId, processId, occurredAt, event, metadata, event.channels());
    }
}
