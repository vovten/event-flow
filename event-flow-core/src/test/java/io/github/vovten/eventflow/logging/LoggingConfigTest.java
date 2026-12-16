package io.github.vovten.eventflow.logging;

import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.logging.EventLogUtils.Outcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@link LoggingConfig} value object: validation, exclusion and
 * level resolution shared by the two logging decorators.
 *
 * @since 2.0.0
 */
class LoggingConfigTest {

    private static LoggingConfig config(int maxPayload, Set<String> excluded,
                                        Map<String, String> levels, String defaultLevel) {
        return new LoggingConfig(maxPayload, excluded, levels, defaultLevel, "test config");
    }

    private static Event event(Object payload) {
        return Envelope.of(payload);
    }

    @Test
    @DisplayName("Should keep the configured max payload length")
    void shouldKeepMaxPayloadLength() {
        assertThat(config(64, Set.of(), Map.of(), "INFO").maxPayloadLength()).isEqualTo(64);
    }

    @Test
    @DisplayName("Should reject a negative max payload length naming the context")
    void shouldRejectNegativeMaxPayloadLength() {
        assertThatThrownBy(() -> config(-1, Set.of(), Map.of(), "INFO"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("test config");
    }

    @Test
    @DisplayName("Should reject an unknown default level")
    void shouldRejectUnknownDefaultLevel() {
        assertThatThrownBy(() -> config(64, Set.of(), Map.of(), "BANANA"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("test config");
    }

    @Test
    @DisplayName("Should reject an unknown per-event level")
    void shouldRejectUnknownPerEventLevel() {
        assertThatThrownBy(() -> config(64, Set.of(), Map.of("OrderCreated", "BANANA"), "INFO"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("OrderCreated");
    }

    @Test
    @DisplayName("Should treat null collections as empty")
    void shouldTreatNullCollectionsAsEmpty() {
        LoggingConfig underTest = config(64, null, null, "INFO");

        assertThat(underTest.isExcluded(event(new OrderCreated("x")))).isFalse();
        assertThat(underTest.defineLogLevel(event(new OrderCreated("x")), Outcome.SUCCESS))
                .isEqualTo(LogLevel.INFO);
    }

    @Test
    @DisplayName("Should exclude an event whose payload type is configured")
    void shouldExcludeConfiguredType() {
        LoggingConfig underTest = config(64, Set.of("OrderCreated"), Map.of(), "INFO");

        assertThat(underTest.isExcluded(event(new OrderCreated("x")))).isTrue();
        assertThat(underTest.isExcluded(event("plain string"))).isFalse();
    }

    @Test
    @DisplayName("Should prefer the per-event level over the default")
    void shouldPreferPerEventLevel() {
        LoggingConfig underTest = config(64, Set.of(), Map.of("OrderCreated", "DEBUG"), "ERROR");

        assertThat(underTest.defineLogLevel(event(new OrderCreated("x")), Outcome.SUCCESS))
                .isEqualTo(LogLevel.DEBUG);
        assertThat(underTest.defineLogLevel(event("plain string"), Outcome.SUCCESS)).isNull();
        assertThat(underTest.defineLogLevel(event("plain string"), Outcome.FAILURE))
                .isEqualTo(LogLevel.ERROR);
    }

    @Test
    @DisplayName("Should suppress successes when the default level is WARN")
    void shouldSuppressSuccessAtWarn() {
        LoggingConfig underTest = config(64, Set.of(), Map.of(), "WARN");

        assertThat(underTest.defineLogLevel(event("x"), Outcome.SUCCESS)).isNull();
        assertThat(underTest.defineLogLevel(event("x"), Outcome.FAILURE)).isEqualTo(LogLevel.ERROR);
    }

    @Test
    @DisplayName("Should classify results into the outcome vocabulary")
    void shouldClassifyOutcomes() {
        assertThat(LoggingConfig.classify(true, false)).isEqualTo(Outcome.FAILURE);
        assertThat(LoggingConfig.classify(false, true)).isEqualTo(Outcome.PARTIAL);
        assertThat(LoggingConfig.classify(false, false)).isEqualTo(Outcome.SUCCESS);
    }

    @Test
    @DisplayName("Should expose the default level")
    void shouldExposeDefaultLevel() {
        assertThat(config(64, Set.of(), Map.of(), "ERROR").defaultLevel()).isEqualTo(LogLevel.ERROR);
    }

    @Test
    @DisplayName("Should copy the excluded set defensively")
    void shouldCopyExcludedSet() {
        Set<String> mutable = new java.util.HashSet<>(List.of("OrderCreated"));
        LoggingConfig underTest = config(64, mutable, Collections.emptyMap(), "INFO");

        mutable.clear();

        assertThat(underTest.isExcluded(event(new OrderCreated("x")))).isTrue();
    }

    record OrderCreated(String value) {}
}
