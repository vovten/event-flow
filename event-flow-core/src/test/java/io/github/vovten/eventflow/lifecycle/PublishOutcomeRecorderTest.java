package io.github.vovten.eventflow.lifecycle;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/**
 * Unit tests for {@link PublishOutcomeRecorder}: each classified outcome is
 * translated to exactly one coordinator call, with no extra routing policy here.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("PublishOutcomeRecorder Tests")
class PublishOutcomeRecorderTest {

    private final DeliveryRetryCoordinator coordinator = mock(DeliveryRetryCoordinator.class);
    private final PublishOutcomeRecorder recorder = new PublishOutcomeRecorder(coordinator);
    private final PublishAttempt attempt =
            new PublishAttempt(new EventIdentity(UUID.randomUUID(), "TestEvent"), 1, false);

    @Test
    @DisplayName("Success delegates to onSuccess only")
    void successDelegates() {
        recorder.record(attempt, new PublishOutcome.Success());
        verify(coordinator).onSuccess(attempt);
        verifyNoMoreInteractions(coordinator);
    }

    @Test
    @DisplayName("PartialFailure delegates its details to onPartial")
    void partialDelegates() {
        recorder.record(attempt, new PublishOutcome.PartialFailure("1/2 failed", 1, 2));
        verify(coordinator).onPartial(attempt, "1/2 failed");
        verifyNoMoreInteractions(coordinator);
    }

    @Test
    @DisplayName("AllFailure delegates the summary as a null-typed FailureDetails")
    void allFailureDelegates() {
        recorder.record(attempt, new PublishOutcome.AllFailure("all dest failed"));
        verify(coordinator).onAllFailure(attempt, new FailureDetails(null, "all dest failed"));
        verifyNoMoreInteractions(coordinator);
    }

    @Test
    @DisplayName("Exceptional delegates its FailureDetails unchanged")
    void exceptionalDelegates() {
        FailureDetails details = new FailureDetails("IOException", "boom");
        recorder.record(attempt, new PublishOutcome.Exceptional(details));
        verify(coordinator).onAllFailure(attempt, details);
        verifyNoMoreInteractions(coordinator);
    }

    @Test
    @DisplayName("NullResult delegates a 'null result' FailureDetails")
    void nullResultDelegates() {
        recorder.record(attempt, new PublishOutcome.NullResult());
        verify(coordinator).onAllFailure(attempt, new FailureDetails(null, "null result"));
        verifyNoMoreInteractions(coordinator);
    }
}