package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.publisher.PublishFailure;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link PublishFailureReporter}: the outcome-to-reason
 * translation, the bounded field contents and the listener failure isolation.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("PublishFailureReporter Tests")
class PublishFailureReporterTest {

    private static final String SERVICE = "svc";

    private final List<PublishFailure> reported = new ArrayList<>();
    private final PublishFailureListener listener = reported::add;

    private PublishFailureReporter reporter() {
        return new PublishFailureReporter(SERVICE, listener);
    }

    private PublishAttempt attempt(int number, boolean retryContext) {
        return new PublishAttempt(new EventIdentity(
                UUID.fromString("55555555-5555-5555-5555-555555555555"), "OrderPlaced"),
                number, retryContext);
    }

    @Test
    @DisplayName("Success is not reported")
    void successNotReported() {
        reporter().report(EventLifecycle.MANAGED, attempt(1, false), new PublishOutcome.Success());

        assertThat(reported).isEmpty();
    }

    @Test
    @DisplayName("AllFailure maps to ALL_FAILURE")
    void allFailureMaps() {
        reporter().report(EventLifecycle.MANAGED, attempt(1, false),
                new PublishOutcome.AllFailure("all down"));

        assertThat(reported).hasSize(1);
        assertThat(reported.get(0).reason()).isEqualTo(PublishFailure.FailureReason.ALL_FAILURE);
    }

    @Test
    @DisplayName("PartialFailure maps to PARTIAL_FAILURE")
    void partialFailureMaps() {
        reporter().report(EventLifecycle.PERSISTED, attempt(1, false),
                new PublishOutcome.PartialFailure("1/2"));

        assertThat(reported.get(0).reason()).isEqualTo(PublishFailure.FailureReason.PARTIAL_FAILURE);
    }

    @Test
    @DisplayName("NullResult maps to NULL_RESULT")
    void nullResultMaps() {
        reporter().report(EventLifecycle.MANAGED, attempt(1, false), new PublishOutcome.NullResult());

        assertThat(reported.get(0).reason()).isEqualTo(PublishFailure.FailureReason.NULL_RESULT);
    }

    @Test
    @DisplayName("Exceptional maps to EXCEPTION and carries the error type")
    void exceptionalMapsWithErrorType() {
        reporter().report(EventLifecycle.MANAGED, attempt(2, true),
                new PublishOutcome.Exceptional(
                        new FailureDetails("java.lang.IllegalStateException", "boom")));

        PublishFailure failure = reported.get(0);
        assertThat(failure.reason()).isEqualTo(PublishFailure.FailureReason.EXCEPTION);
        assertThat(failure.errorType()).isEqualTo("java.lang.IllegalStateException");
    }

    @Test
    @DisplayName("A non-exceptional failure carries no error type")
    void nonExceptionalHasNoErrorType() {
        reporter().report(EventLifecycle.MANAGED, attempt(1, false),
                new PublishOutcome.AllFailure("down"));

        assertThat(reported.get(0).errorType()).isNull();
    }

    @Test
    @DisplayName("The report carries lifecycle, service, event type and retry fields")
    void reportCarriesBoundedFields() {
        reporter().report(EventLifecycle.PERSISTED, attempt(3, true),
                new PublishOutcome.AllFailure("down"));

        PublishFailure failure = reported.get(0);
        assertThat(failure.lifecycle()).isEqualTo(EventLifecycle.PERSISTED);
        assertThat(failure.service()).isEqualTo(SERVICE);
        assertThat(failure.eventType()).isEqualTo("OrderPlaced");
        assertThat(failure.retryAttempt()).isEqualTo(3);
        assertThat(failure.schedulerInitiated()).isTrue();
    }

    @Test
    @DisplayName("A throwing listener is swallowed and does not break the caller")
    void throwingListenerSwallowed() {
        PublishFailureListener angry = failure -> {
            throw new IllegalStateException("listener exploded");
        };

        new PublishFailureReporter(SERVICE, angry)
                .report(EventLifecycle.MANAGED, attempt(1, false), new PublishOutcome.AllFailure("down"));
    }

    @Test
    @DisplayName("A no-op listener is accepted without a null check")
    void noopListenerAccepted() {
        new PublishFailureReporter(SERVICE, PublishFailureListener.none())
                .report(EventLifecycle.MANAGED, attempt(1, false), new PublishOutcome.AllFailure("down"));
    }

    @Test
    @DisplayName("Exactly one report per call")
    void oneReportPerCall() {
        reporter().report(EventLifecycle.MANAGED, attempt(1, false), new PublishOutcome.AllFailure("down"));
        reporter().report(EventLifecycle.MANAGED, attempt(1, false), new PublishOutcome.AllFailure("down"));

        assertThat(reported).hasSize(2);
    }
}
