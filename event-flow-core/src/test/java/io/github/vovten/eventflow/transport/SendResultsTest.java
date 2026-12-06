package io.github.vovten.eventflow.transport;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("SendResults Tests")
class SendResultsTest {

    @Test
    @DisplayName("Should aggregate successful and failed sends")
    void shouldAggregateSuccessfulAndFailedSends() {
        SendResults results = SendResults.of(List.of(
                SendResult.success("internal"),
                SendResult.failure("external", "boom")));

        assertThat(results.getTotalCount()).isEqualTo(2);
        assertThat(results.getSuccessfulCount()).isEqualTo(1);
        assertThat(results.getFailedCount()).isEqualTo(1);
        assertThat(results.isPartialSuccess()).isTrue();
        assertThat(results.getSuccesses()).extracting(SendResult::destination)
                .containsExactly("internal");
        assertThat(results.getFailures()).extracting(SendResult::destination)
                .containsExactly("external");
    }

    @Test
    @DisplayName("Should report an empty result")
    void shouldReportEmptyResult() {
        SendResults results = SendResults.empty();

        assertThat(results.isEmpty()).isTrue();
        assertThat(results.isAllSuccess()).isFalse();
        assertThat(results.isAllFailure()).isFalse();
        assertThat(results.getSummary()).isEqualTo("No results");
    }

    @Test
    @DisplayName("Should expose the first error")
    void shouldExposeFirstError() {
        RuntimeException cause = new RuntimeException("boom");

        SendResults results = SendResults.of(List.of(
                SendResult.success("internal"),
                SendResult.failure("external", cause, "boom")));

        assertThat(results.getFirstError()).containsSame(cause);
        assertThat(results.getSummary()).isEqualTo("Partial: 1 succeeded, 1 failed");
    }

    @Test
    @DisplayName("Should summarize an all-success result")
    void shouldSummarizeAllSuccess() {
        SendResults results = SendResults.of(List.of(
                SendResult.success("internal"),
                SendResult.success("external")));

        assertThat(results.isAllSuccess()).isTrue();
        assertThat(results.getSummary()).isEqualTo("All 2 succeeded");
    }
}
