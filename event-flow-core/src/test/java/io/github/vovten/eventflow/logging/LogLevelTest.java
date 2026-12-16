package io.github.vovten.eventflow.logging;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the {@link LogLevel} enum: declaration order, parsing, emission
 * and the {@code isEnabled} short-circuit helper.
 *
 * @since 2.0.0
 */
class LogLevelTest {

    private Logger logger;
    private ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> appender;
    private Level originalLevel;

    @BeforeEach
    void setUp() {
        logger = (Logger) LoggerFactory.getLogger(LogLevelTest.class);
        originalLevel = logger.getLevel();
        logger.setLevel(Level.TRACE);
        appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
    }

    @AfterEach
    void tearDown() {
        logger.detachAppender(appender);
        logger.setLevel(originalLevel);
    }

    @Test
    @DisplayName("Should declare levels in ascending severity order")
    void shouldDeclareLevelsInSeverityOrder() {
        assertThat(LogLevel.values())
                .containsExactly(LogLevel.TRACE, LogLevel.DEBUG, LogLevel.INFO, LogLevel.WARN, LogLevel.ERROR);
    }

    @Test
    @DisplayName("Should list all level names in the error message")
    void shouldExposeAllNames() {
        assertThat(LogLevel.names()).isEqualTo("[TRACE, DEBUG, INFO, WARN, ERROR]");
    }

    @ParameterizedTest
    @CsvSource({
            "trace,TRACE",
            "DEBUG,DEBUG",
            "Info,INFO",
            " warn ,WARN",
            "ERROR,ERROR"
    })
    @DisplayName("Should parse level names case-insensitively and trim whitespace")
    void shouldParseCaseInsensitively(String raw, LogLevel expected) {
        assertThat(LogLevel.parse(raw)).isEqualTo(expected);
    }

    @Test
    @DisplayName("Should reject unknown and null level names with a helpful message")
    void shouldRejectUnknownNames() {
        assertThatThrownBy(() -> LogLevel.parse("BANANA"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid log level 'BANANA': expected one of [TRACE, DEBUG, INFO, WARN, ERROR]");
        assertThatThrownBy(() -> LogLevel.parse(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("expected one of");
    }

    @Test
    @DisplayName("Should emit every level on the matching slf4j method")
    void shouldEmitAtMatchingLevel() {
        for (LogLevel level : LogLevel.values()) {
            level.emit(logger, "entry-" + level);
        }

        assertThat(appender.list)
                .extracting(e -> e.getLevel().toString())
                .containsExactly("TRACE", "DEBUG", "INFO", "WARN", "ERROR");
    }

    @Test
    @DisplayName("Should report isEnabled consistently with the logger threshold")
    void shouldReportIsEnabledPerLoggerThreshold() {
        logger.setLevel(Level.WARN);

        assertThat(LogLevel.ERROR.isEnabled(logger)).isTrue();
        assertThat(LogLevel.WARN.isEnabled(logger)).isTrue();
        assertThat(LogLevel.INFO.isEnabled(logger)).isFalse();
        assertThat(LogLevel.DEBUG.isEnabled(logger)).isFalse();
        assertThat(LogLevel.TRACE.isEnabled(logger)).isFalse();
    }

    @Test
    @DisplayName("Should not emit an entry when the level is disabled")
    void shouldNotEmitWhenDisabled() {
        logger.setLevel(Level.ERROR);

        LogLevel.DEBUG.emit(logger, "should-be-dropped");
        LogLevel.ERROR.emit(logger, "should-be-kept");

        assertThat(appender.list).hasSize(1);
        assertThat(appender.list.getFirst().getFormattedMessage()).isEqualTo("should-be-kept");
    }
}
