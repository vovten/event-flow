package io.github.vovten.eventflow.util;

import io.github.vovten.eventflow.util.EventLogUtils.Outcome;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the combined default/per-event log level semantics.
 *
 * @since 2.0.0
 */
class EventLogUtilsTest {

    @Test
    @DisplayName("Should emit successful outcomes at the configured level or suppress them")
    void shouldResolveSuccessOutcome() {
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.SUCCESS, LogLevel.INFO)).isEqualTo(LogLevel.INFO);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.SUCCESS, LogLevel.DEBUG)).isEqualTo(LogLevel.DEBUG);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.SUCCESS, LogLevel.TRACE)).isEqualTo(LogLevel.TRACE);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.SUCCESS, LogLevel.WARN)).isNull();
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.SUCCESS, LogLevel.ERROR)).isNull();
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.SUCCESS, null)).isEqualTo(LogLevel.INFO);
    }

    @Test
    @DisplayName("Should keep warn outcomes at WARN regardless of a more verbose configured level")
    void shouldResolveWarnOutcome() {
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.PARTIAL, LogLevel.INFO)).isEqualTo(LogLevel.WARN);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.PARTIAL, LogLevel.DEBUG)).isEqualTo(LogLevel.WARN);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.PARTIAL, LogLevel.TRACE)).isEqualTo(LogLevel.WARN);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.PARTIAL, LogLevel.WARN)).isEqualTo(LogLevel.WARN);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.PARTIAL, LogLevel.ERROR)).isNull();
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.PARTIAL, null)).isEqualTo(LogLevel.WARN);
    }

    @Test
    @DisplayName("Should always emit error outcomes at ERROR")
    void shouldResolveErrorOutcome() {
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.FAILURE, LogLevel.ERROR)).isEqualTo(LogLevel.ERROR);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.FAILURE, LogLevel.WARN)).isEqualTo(LogLevel.ERROR);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.FAILURE, LogLevel.INFO)).isEqualTo(LogLevel.ERROR);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.FAILURE, LogLevel.DEBUG)).isEqualTo(LogLevel.ERROR);
        assertThat(EventLogUtils.resolveEmissionLevel(Outcome.FAILURE, null)).isEqualTo(LogLevel.ERROR);
    }

    @Test
    @DisplayName("Should parse level names case-insensitively and reject unknown ones")
    void shouldParseLogLevelNames() {
        assertThat(LogLevel.parse("info")).isEqualTo(LogLevel.INFO);
        assertThat(LogLevel.parse("ERROR")).isEqualTo(LogLevel.ERROR);
        assertThat(LogLevel.parse("trace")).isEqualTo(LogLevel.TRACE);

        assertThatThrownBy(() -> LogLevel.parse("BANANA"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BANANA")
                .hasMessageContaining("expected one of");
        assertThatThrownBy(() -> LogLevel.parse(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected one of");
    }

    @Test
    @DisplayName("Should accept valid default log levels case-insensitively")
    void shouldAcceptValidLogLevelValues() {
        assertThat(EventLogUtils.validateLogLevelValue("INFO", "test")).isEqualTo(LogLevel.INFO);
        assertThat(EventLogUtils.validateLogLevelValue("debug", "test")).isEqualTo(LogLevel.DEBUG);
        assertThat(EventLogUtils.validateLogLevelValue("ERROR", "test")).isEqualTo(LogLevel.ERROR);
    }

    @Test
    @DisplayName("Should reject invalid default log level")
    void shouldRejectInvalidLogLevelValue() {
        assertThatThrownBy(() -> EventLogUtils.validateLogLevelValue("BANANA", "test config"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BANANA")
                .hasMessageContaining("test config");
    }

    @Test
    @DisplayName("Should reject null default log level")
    void shouldRejectNullLogLevelValue() {
        assertThatThrownBy(() -> EventLogUtils.validateLogLevelValue(null, "test config"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected one of");
    }
}
