package io.github.vovten.eventflow.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the system-property fallback of {@link DbExecutors}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("DbExecutors Tests")
class DbExecutorsTest {

    @Test
    @DisplayName("Should read parallelism from the system property")
    void shouldReadParallelismFromSystemProperty() {
        withParallelismProperty("8", () ->
                assertThat(DbExecutors.parallelism()).isEqualTo(8));
    }

    @Test
    @DisplayName("Should fall back to the default for a blank or invalid property")
    void shouldFallBackToDefaultForInvalidProperty() {
        withParallelismProperty("not-a-number", () ->
                assertThat(DbExecutors.parallelism()).isEqualTo(DbExecutors.DEFAULT_PARALLELISM));
        withParallelismProperty("0", () ->
                assertThat(DbExecutors.parallelism()).isEqualTo(DbExecutors.DEFAULT_PARALLELISM));
    }

    private static void withParallelismProperty(String value, Runnable assertion) {
        String previous = System.getProperty(DbExecutors.PARALLELISM_PROPERTY);
        System.setProperty(DbExecutors.PARALLELISM_PROPERTY, value);
        try {
            assertion.run();
        } finally {
            if (previous == null) {
                System.clearProperty(DbExecutors.PARALLELISM_PROPERTY);
            } else {
                System.setProperty(DbExecutors.PARALLELISM_PROPERTY, previous);
            }
        }
    }
}
