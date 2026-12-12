package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@DisplayName("MicrometerPublishFailureListener Tests")
class MicrometerPublishFailureListenerTest {

    @Test
    @DisplayName("Counts failures with bounded tags per lifecycle and reason")
    void countsFailuresWithTags() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerPublishFailureListener listener = new MicrometerPublishFailureListener(registry);

        listener.onPublishFailure(new PublishFailure(EventLifecycle.MANAGED,
                PublishFailure.FailureReason.ALL_FAILURE, "svc-a", "OrderCreated", 2, true,
                "java.lang.IllegalStateException"));
        listener.onPublishFailure(new PublishFailure(EventLifecycle.PERSISTED,
                PublishFailure.FailureReason.PARTIAL_FAILURE, "svc-a", "OrderCreated", 0, false, null));

        assertThat(registry.counter("eventflow.publish.failures",
                "lifecycle", "managed", "reason", "all_failure", "service", "svc-a", "retry", "true").count())
                .isEqualTo(1.0);
        assertThat(registry.counter("eventflow.publish.failures",
                "lifecycle", "persisted", "reason", "partial_failure", "service", "svc-a", "retry", "false").count())
                .isEqualTo(1.0);
        assertThat(registry.getMeters()).hasSize(2);
    }

    @Test
    @DisplayName("Falls back to 'unknown' for a blank service")
    void blankServiceBecomesUnknown() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerPublishFailureListener listener = new MicrometerPublishFailureListener(registry);

        listener.onPublishFailure(new PublishFailure(EventLifecycle.MANAGED,
                PublishFailure.FailureReason.EXCEPTION, "  ", "OrderCreated", 0, false, null));

        assertThat(registry.counter("eventflow.publish.failures",
                "lifecycle", "managed", "reason", "exception", "service", "unknown", "retry", "false").count())
                .isEqualTo(1.0);
    }

    @Test
    @DisplayName("Null registry or null failure is a no-op")
    void toleratesNulls() {
        MicrometerPublishFailureListener noRegistry = new MicrometerPublishFailureListener(null);
        assertThatCode(() -> noRegistry.onPublishFailure(new PublishFailure(
                EventLifecycle.MANAGED, PublishFailure.FailureReason.EXCEPTION, "s", "T", 0, false, null)))
                .doesNotThrowAnyException();

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        assertThatCode(() -> new MicrometerPublishFailureListener(registry).onPublishFailure(null))
                .doesNotThrowAnyException();
        assertThat(registry.getMeters()).isEmpty();
    }
}