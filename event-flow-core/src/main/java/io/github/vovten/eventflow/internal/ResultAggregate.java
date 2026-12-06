package io.github.vovten.eventflow.internal;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Immutable aggregate over a list of operation results.
 * <p>
 * The aggregate centralises the counting and inspection logic shared by
 * result containers such as {@code SendResults} and {@code HandlerResults}.
 * The caller supplies a success predicate and an error extractor, so the class
 * does not need to know the concrete result type.
 * <p>
 * <b>Internal API.</b> This class is not part of the supported public surface
 * and may change without notice.
 *
 * @param <T> result type
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class ResultAggregate<T> {

    private final List<T> results;
    private final Predicate<? super T> successPredicate;
    private final Function<? super T, Throwable> errorExtractor;
    private final int totalCount;
    private final long successCount;
    private final long failureCount;
    private final boolean allSuccess;
    private final boolean allFailure;
    private final boolean partialSuccess;

    private ResultAggregate(List<T> results,
                            Predicate<? super T> successPredicate,
                            Function<? super T, Throwable> errorExtractor) {
        this.results = Collections.unmodifiableList(results);
        this.successPredicate = successPredicate;
        this.errorExtractor = errorExtractor;
        this.totalCount = results.size();
        this.successCount = results.stream().filter(successPredicate).count();
        this.failureCount = totalCount - successCount;
        this.allSuccess = successCount == totalCount && totalCount > 0;
        this.allFailure = failureCount == totalCount && totalCount > 0;
        this.partialSuccess = !allSuccess && !allFailure && totalCount > 0;
    }

    /**
     * Creates an aggregate over the given results.
     *
     * @param results           result list, may be null (treated as empty)
     * @param successPredicate  predicate that returns true for a successful result
     * @param errorExtractor    extracts the throwable from a result, may return null
     * @param <T>               result type
     * @return immutable aggregate
     */
    public static <T> ResultAggregate<T> of(List<T> results,
                                            Predicate<? super T> successPredicate,
                                            Function<? super T, Throwable> errorExtractor) {
        Objects.requireNonNull(successPredicate, "successPredicate must not be null");
        Objects.requireNonNull(errorExtractor, "errorExtractor must not be null");
        return new ResultAggregate<>(results != null ? results : List.of(),
                successPredicate, errorExtractor);
    }

    /**
     * @return true if there are no results
     */
    public boolean isEmpty() {
        return results.isEmpty();
    }

    /**
     * @return true if all results are successful and at least one result exists
     */
    public boolean isAllSuccess() {
        return allSuccess;
    }

    /**
     * @return true if all results are failed and at least one result exists
     */
    public boolean isAllFailure() {
        return allFailure;
    }

    /**
     * @return true if some results succeeded and some failed
     */
    public boolean isPartialSuccess() {
        return partialSuccess;
    }

    /**
     * @return total number of results
     */
    public int getTotalCount() {
        return totalCount;
    }

    /**
     * @return number of successful results
     */
    public long getSuccessfulCount() {
        return successCount;
    }

    /**
     * @return number of failed results
     */
    public long getFailedCount() {
        return failureCount;
    }

    /**
     * @return list of all successful results
     */
    public List<T> getSuccesses() {
        return results.stream()
                .filter(successPredicate)
                .toList();
    }

    /**
     * @return list of all failed results
     */
    public List<T> getFailures() {
        return results.stream()
                .filter(successPredicate.negate())
                .toList();
    }

    /**
     * @return first successful result, or empty if none
     */
    public Optional<T> getFirstSuccess() {
        return results.stream()
                .filter(successPredicate)
                .findFirst();
    }

    /**
     * @return first failure, or empty if none
     */
    public Optional<T> getFirstFailure() {
        return results.stream()
                .filter(successPredicate.negate())
                .findFirst();
    }

    /**
     * @return throwable from the first failure, if any
     */
    public Optional<Throwable> getFirstError() {
        return getFirstFailure()
                .map(errorExtractor)
                .filter(Objects::nonNull);
    }

    /**
     * Builds a human-readable summary.
     *
     * @param emptySummary text used when there are no results
     * @param itemNoun     optional noun for the all-success/all-failure lines,
     *                     for example {@code "handlers"}; blank omits the noun
     * @return summary string for logging
     */
    public String getSummary(String emptySummary, String itemNoun) {
        if (isEmpty()) {
            return emptySummary;
        }
        if (isAllSuccess()) {
            return formatAll(itemNoun, "succeeded");
        }
        if (isAllFailure()) {
            return formatAll(itemNoun, "failed");
        }
        return String.format("Partial: %d succeeded, %d failed", successCount, failureCount);
    }

    /**
     * @return underlying immutable list of results
     */
    public List<T> asList() {
        return results;
    }

    private String formatAll(String itemNoun, String verb) {
        if (itemNoun == null || itemNoun.isBlank()) {
            return String.format("All %d %s", totalCount, verb);
        }
        return String.format("All %d %s %s", totalCount, itemNoun, verb);
    }
}
