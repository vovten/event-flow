package io.github.vovten.eventflow.transport.incoming.kafka;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("BackpressureController Tests")
class BackpressureControllerTest {

    @Test
    @DisplayName("P1-4: Should derive the default buffer cap from the in-flight limit")
    void shouldDeriveDefaultBufferCap() {
        assertThat(BackpressureController.defaultMaxBuffered(100)).isEqualTo(200);
    }

    @Test
    @DisplayName("P1-4: Should reject a non-positive in-flight limit")
    void shouldRejectNonPositiveInFlightLimit() {
        assertThatThrownBy(() -> new BackpressureController(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxInFlightRecordsPerPartition must be positive");
    }

    @Test
    @DisplayName("P1-4: Should reject a buffer cap below the in-flight limit")
    void shouldRejectBufferCapBelowInFlightLimit() {
        assertThatThrownBy(() -> new BackpressureController(100, 99))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxBufferedRecordsPerPartition must be >= maxInFlightRecordsPerPartition");
    }
}
