package io.github.vovten.eventflow.publisher;

import io.micrometer.core.instrument.MeterRegistry;

import java.util.Locale;

/**
 * Micrometer-backed {@link PublishFailureListener}: counts every failed publish
 * attempt under {@code eventflow.publish.failures}.
 * <p>
 * Tag dimensions are bounded on purpose: {@code lifecycle} (persisted/managed),
 * {@code reason} (exception/null_result/all_failure/partial_failure), {@code service}
 * and {@code retry} (true/false). Event ids, destinations and event types are never
 * tagged — they are unbounded and would explode the metric cardinality.
 * <p>
 * The listener tolerates a missing {@link MeterRegistry} (no-op mode) so the
 * auto-configuration can register it unconditionally when Micrometer is present.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class MicrometerPublishFailureListener implements PublishFailureListener {

    /**
     * Counter name registered for every failed publish attempt.
     */
    public static final String METRIC_NAME = "eventflow.publish.failures";

    private static final String TAG_LIFECYCLE = "lifecycle";
    private static final String TAG_REASON = "reason";
    private static final String TAG_SERVICE = "service";
    private static final String TAG_RETRY = "retry";

    private final MeterRegistry registry;

    /**
     * Creates the listener.
     *
     * @param registry the meter registry, or null for no-op mode
     */
    public MicrometerPublishFailureListener(MeterRegistry registry) {
        this.registry = registry;
    }

    @Override
    public void onPublishFailure(PublishFailure failure) {
        if (registry == null || failure == null) {
            return;
        }
        registry.counter(METRIC_NAME,
                TAG_LIFECYCLE, tagValue(failure.lifecycle() != null ? failure.lifecycle().name() : null),
                TAG_REASON, tagValue(failure.reason() != null ? failure.reason().name() : null),
                TAG_SERVICE, failure.service() != null && !failure.service().isBlank()
                        ? failure.service() : "unknown",
                TAG_RETRY, String.valueOf(failure.schedulerInitiated())).increment();
    }

    private static String tagValue(String upperCaseName) {
        return upperCaseName != null ? upperCaseName.toLowerCase(Locale.ROOT) : "unknown";
    }
}