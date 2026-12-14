package io.github.vovten.eventflow.retry;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the attempt clamping applied to envelope retry metadata.
 *
 * @since 2.0.0
 */
@DisplayName("Retry Metadata Attempt Bounds Tests")
class RetryMetadataAttemptBoundsTest {

    @Test
    @DisplayName("A legitimate attempt number is returned unchanged")
    void legitimateAttemptIsUnchanged() {
        Event event = withAttempt("3");

        assertThat(RetryMetadata.attempt(event)).isEqualTo(3);
    }

    @Test
    @DisplayName("An attempt above the bound is clamped instead of exhausting the budget")
    void oversizedAttemptIsClamped() {
        Event event = withAttempt(Integer.toString(RetryMetadata.MAX_ATTEMPT + 500));

        assertThat(RetryMetadata.attempt(event)).isEqualTo(RetryMetadata.MAX_ATTEMPT);
    }

    @Test
    @DisplayName("Integer.MAX_VALUE is clamped as well")
    void maxIntegerIsClamped() {
        Event event = withAttempt(Integer.toString(Integer.MAX_VALUE));

        assertThat(RetryMetadata.attempt(event)).isEqualTo(RetryMetadata.MAX_ATTEMPT);
    }

    @Test
    @DisplayName("The bound itself is accepted")
    void boundItselfIsAccepted() {
        Event event = withAttempt(Integer.toString(RetryMetadata.MAX_ATTEMPT));

        assertThat(RetryMetadata.attempt(event)).isEqualTo(RetryMetadata.MAX_ATTEMPT);
    }

    @Test
    @DisplayName("Zero and negative attempts still default to 1")
    void nonPositiveAttemptDefaultsToOne() {
        assertThat(RetryMetadata.attempt(withAttempt("0"))).isEqualTo(1);
        assertThat(RetryMetadata.attempt(withAttempt("-7"))).isEqualTo(1);
    }

    @Test
    @DisplayName("A non-numeric value still defaults to 1")
    void garbageAttemptDefaultsToOne() {
        assertThat(RetryMetadata.attempt(withAttempt("not-a-number"))).isEqualTo(1);
    }

    private Event withAttempt(String attempt) {
        return new Envelope<>(
                UUID.randomUUID(),
                UUID.randomUUID(),
                Instant.now(),
                new TestEvent(),
                Map.of(RetryMetadata.ATTEMPT, attempt));
    }

    private static final class TestEvent implements Event {
        @Override
        public Class<?> type() {
            return TestEvent.class;
        }
    }
}
