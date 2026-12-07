package io.github.vovten.eventflowstrict;

import io.github.vovten.eventflow.autoconfig.RetryPolicyFailureAnalyzer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.diagnostics.FailureAnalysis;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("RetryPolicyFailureAnalyzer Tests")
class RetryPolicyFailureAnalyzerTest {

    private final RetryPolicyFailureAnalyzer analyzer = new RetryPolicyFailureAnalyzer();

    @Test
    @DisplayName("DEF-27: Explains an invalid jitter value")
    void explainsInvalidJitter() {
        FailureAnalysis analysis = analyzer.analyze(
                new IllegalArgumentException("jitter must be in [0, 1]"));

        assertThat(analysis).isNotNull();
        assertThat(analysis.getDescription()).contains("processing-retry");
        assertThat(analysis.getAction())
                .contains("event-flow.dispatcher.processing-retry.jitter");
    }

    @Test
    @DisplayName("DEF-28: Explains a non-positive initial delay")
    void explainsInvalidInitialDelay() {
        FailureAnalysis analysis = analyzer.analyze(
                new IllegalArgumentException("initialDelay must be positive"));

        assertThat(analysis).isNotNull();
        assertThat(analysis.getAction())
                .contains("event-flow.dispatcher.processing-retry.initial-delay");
    }

    @Test
    @DisplayName("DEF-29: Explains max delay smaller than initial delay")
    void explainsInvalidMaxDelay() {
        FailureAnalysis analysis = analyzer.analyze(
                new IllegalArgumentException("maxDelay must be >= initialDelay"));

        assertThat(analysis).isNotNull();
        assertThat(analysis.getAction())
                .contains("event-flow.dispatcher.processing-retry.max-delay");
    }

    @Test
    @DisplayName("DEF-30: Explains a negative total retry budget")
    void explainsInvalidTotalRetries() {
        FailureAnalysis analysis = analyzer.analyze(
                new IllegalArgumentException("totalRetries must be >= 0"));

        assertThat(analysis).isNotNull();
        assertThat(analysis.getAction())
                .contains("event-flow.dispatcher.processing-retry.total-retries");
    }

    @Test
    @DisplayName("Ignores unrelated IllegalArgumentException")
    void ignoresUnrelatedErrors() {
        assertThat(analyzer.analyze(new IllegalArgumentException("something else"))).isNull();
    }
}
