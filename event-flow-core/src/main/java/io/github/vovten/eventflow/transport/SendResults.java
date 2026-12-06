package io.github.vovten.eventflow.transport;

import io.github.vovten.eventflow.internal.ResultAggregate;

import java.util.List;
import java.util.Optional;

/**
 * Container for multiple send results with convenient inspection methods.
 * <p>
 * Use this class when you need to analyze the outcome of publishing an event
 * to multiple transports or channels.
 * <p>
 * <b>Example:</b>
 * <pre>{@code
 * SendResults results = publisher.publish(event).join();
 *
 * if (results.isAllSuccess()) {
 *     log.info("All destinations received the event");
 * } else if (results.isPartialSuccess()) {
 *     log.warn("Partial success. Successful: {}, Failed: {}",
 *         results.getSuccessfulCount(), results.getFailedCount());
 *     results.getFailures().forEach(f -> log.error("Failed: {}", f.errorDetails()));
 * } else {
 *     log.error("Total failure: {}", results.getFirstFailure().get().errorDetails());
 * }
 * }</pre>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public final class SendResults {

    private static final String EMPTY_SUMMARY = "No results";

    private final ResultAggregate<SendResult> aggregate;

    private SendResults(List<SendResult> results) {
        this.aggregate = ResultAggregate.of(results, SendResult::success, SendResult::error);
    }

    /**
     * Create SendResults from a list of SendResult.
     *
     * @param results list of send results
     * @return SendResults instance
     */
    public static SendResults of(List<SendResult> results) {
        return new SendResults(results);
    }

    /**
     * Create empty SendResults (no transports configured).
     *
     * @return empty SendResults
     */
    public static SendResults empty() {
        return new SendResults(List.of());
    }

    /**
     * @return true if there are no results (no transports configured)
     */
    public boolean isEmpty() {
        return aggregate.isEmpty();
    }

    /**
     * @return true if all sends were successful (and at least one result exists)
     */
    public boolean isAllSuccess() {
        return aggregate.isAllSuccess();
    }

    /**
     * @return true if all sends failed (and at least one result exists)
     */
    public boolean isAllFailure() {
        return aggregate.isAllFailure();
    }

    /**
     * @return true if some sends succeeded and some failed
     */
    public boolean isPartialSuccess() {
        return aggregate.isPartialSuccess();
    }

    /**
     * @return total number of send attempts
     */
    public int getTotalCount() {
        return aggregate.getTotalCount();
    }

    /**
     * @return number of successful sends
     */
    public long getSuccessfulCount() {
        return aggregate.getSuccessfulCount();
    }

    /**
     * @return number of failed sends
     */
    public long getFailedCount() {
        return aggregate.getFailedCount();
    }

    /**
     * @return list of all successful results
     */
    public List<SendResult> getSuccesses() {
        return aggregate.getSuccesses();
    }

    /**
     * @return list of all failed results
     */
    public List<SendResult> getFailures() {
        return aggregate.getFailures();
    }

    /**
     * @return first successful result, or empty if none
     */
    public Optional<SendResult> getFirstSuccess() {
        return aggregate.getFirstSuccess();
    }

    /**
     * @return first failure, or empty if none
     */
    public Optional<SendResult> getFirstFailure() {
        return aggregate.getFirstFailure();
    }

    /**
     * @return throwable from first failure, if any
     */
    public Optional<Throwable> getFirstError() {
        return aggregate.getFirstError();
    }

    /**
     * @return summary string for logging
     */
    public String getSummary() {
        return aggregate.getSummary(EMPTY_SUMMARY, "");
    }

    /**
     * @return underlying list of results (for iteration or streaming)
     */
    public List<SendResult> asList() {
        return aggregate.asList();
    }

    @Override
    public String toString() {
        return "SendResults{" + getSummary() + "}";
    }
}
