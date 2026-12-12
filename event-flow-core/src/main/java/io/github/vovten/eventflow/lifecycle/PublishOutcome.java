package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.transport.SendResults;

import java.util.stream.Collectors;

/**
 * The single classification of a dispatch outcome. {@link SendResults} and the
 * dispatch {@link Throwable} are interrogated here — and only here — so the
 * publish-result recording path and the publish-failure reporting path consume
 * one shared verdict instead of re-deriving it.
 * <p>
 * An empty {@link SendResults} (no transports configured) classifies as
 * {@link Success}, matching the historical behaviour.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
sealed interface PublishOutcome {

    /**
     * Classifies a dispatch result and error into a single outcome.
     *
     * @param result the dispatch result, or {@code null}
     * @param error  the dispatch error, or {@code null}
     * @return the classified outcome (never null)
     */
    static PublishOutcome classify(SendResults result, Throwable error) {
        if (error != null) {
            return new Exceptional(
                    new FailureDetails(error.getClass().getName(), error.getMessage()));
        }
        if (result == null) {
            return new NullResult();
        }
        if (result.isAllFailure()) {
            return new AllFailure(result.getSummary());
        }
        if (result.isPartialSuccess()) {
            return new PartialFailure(describePartialFailure(result),
                    (int) result.getSuccessfulCount(), result.getTotalCount());
        }
        return new Success();
    }

    private static String describePartialFailure(SendResults result) {
        String failed = result.getFailures().stream()
                .map(failure -> failure.destination() + ": " + failure.errorDetails())
                .collect(Collectors.joining("; "));
        return String.format("partial delivery: %d/%d succeeded; failed: %s",
                result.getSuccessfulCount(), result.getTotalCount(), failed);
    }

    /**
     * Every destination received the event.
     */
    record Success() implements PublishOutcome {
    }

    /**
     * Only some destinations received the event; the missed ones are described
     * by {@code details} and are not retried automatically.
     *
     * @param details      human-readable description of the failed destinations
     * @param successCount number of destinations that succeeded
     * @param totalCount   total number of destinations
     */
    record PartialFailure(String details, int successCount, int totalCount)
            implements PublishOutcome {
    }

    /**
     * Every destination failed.
     *
     * @param summary the result summary
     */
    record AllFailure(String summary) implements PublishOutcome {
    }

    /**
     * The dispatch threw before returning a result.
     *
     * @param failure the exception class name and message
     */
    record Exceptional(FailureDetails failure) implements PublishOutcome {
    }

    /**
     * The dispatch completed with a {@code null} result.
     */
    record NullResult() implements PublishOutcome {
    }
}