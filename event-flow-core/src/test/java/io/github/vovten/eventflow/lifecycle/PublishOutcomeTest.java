package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link PublishOutcome#classify}: the single place where a
 * dispatch result and error are turned into one exhaustive verdict.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("PublishOutcome Tests")
class PublishOutcomeTest {

    private static SendResult ok(String destination) {
        return SendResult.success(destination);
    }

    private static SendResult failed(String destination) {
        return SendResult.failure(destination, new IllegalStateException("down"), "down");
    }

    private static SendResults results(SendResult... items) {
        return SendResults.of(List.of(items));
    }

    @Test
    @DisplayName("Every destination succeeding classifies as Success")
    void allSuccessIsSuccess() {
        assertThat(PublishOutcome.classify(results(ok("a"), ok("b")), null))
                .isInstanceOf(PublishOutcome.Success.class);
    }

    @Test
    @DisplayName("No transports configured classifies as Success")
    void emptyResultIsSuccess() {
        assertThat(PublishOutcome.classify(SendResults.empty(), null))
                .isInstanceOf(PublishOutcome.Success.class);
    }

    @Test
    @DisplayName("Every destination failing classifies as AllFailure with the summary")
    void allFailedIsAllFailure() {
        PublishOutcome outcome = PublishOutcome.classify(results(failed("a"), failed("b")), null);

        assertThat(outcome).isInstanceOf(PublishOutcome.AllFailure.class);
        assertThat(((PublishOutcome.AllFailure) outcome).summary()).isNotBlank();
    }

    @Test
    @DisplayName("A mixed result classifies as PartialFailure naming the failed destinations")
    void mixedIsPartialFailure() {
        PublishOutcome outcome = PublishOutcome.classify(results(ok("a"), failed("b")), null);

        assertThat(outcome).isInstanceOf(PublishOutcome.PartialFailure.class);
        String details = ((PublishOutcome.PartialFailure) outcome).details();
        assertThat(details).contains("1/2").contains("b: down");
    }

    @Test
    @DisplayName("A throwable classifies as Exceptional carrying class name and message")
    void throwableIsExceptional() {
        PublishOutcome outcome = PublishOutcome.classify(null,
                new IllegalArgumentException("boom"));

        assertThat(outcome).isInstanceOf(PublishOutcome.Exceptional.class);
        FailureDetails details = ((PublishOutcome.Exceptional) outcome).failure();
        assertThat(details.type()).isEqualTo("java.lang.IllegalArgumentException");
        assertThat(details.message()).isEqualTo("boom");
    }

    @Test
    @DisplayName("A throwable wins over a non-null result")
    void throwableWinsOverResult() {
        assertThat(PublishOutcome.classify(results(ok("a")), new IllegalStateException("x")))
                .isInstanceOf(PublishOutcome.Exceptional.class);
    }

    @Test
    @DisplayName("A null result without an error classifies as NullResult")
    void nullResult() {
        assertThat(PublishOutcome.classify(null, null))
                .isInstanceOf(PublishOutcome.NullResult.class);
    }

    @Test
    @DisplayName("A partial failure describes each failed destination")
    void partialFailureListsFailures() {
        PublishOutcome outcome = PublishOutcome.classify(
                results(ok("a"), failed("b"), failed("c")), null);

        assertThat(((PublishOutcome.PartialFailure) outcome).details())
                .contains("b: down")
                .contains("c: down");
    }

    @Test
    @DisplayName("AllFailure and Success are distinct verdicts for the same shape")
    void verdictsAreDistinct() {
        assertThat(PublishOutcome.classify(results(failed("a")), null))
                .isNotEqualTo(PublishOutcome.classify(results(ok("a")), null));
    }
}
