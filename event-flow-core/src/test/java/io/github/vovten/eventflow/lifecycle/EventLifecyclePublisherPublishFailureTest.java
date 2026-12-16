package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.PublishFailure;
import io.github.vovten.eventflow.publisher.PublishFailureListener;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.retry.RetryMetadata;
import io.github.vovten.eventflow.test.TestEvent;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Verifies the {@link PublishFailureListener} contract: exactly one report per
 * failed attempt, correct lifecycle/reason classification, retry markers, and
 * that observability never breaks the lifecycle flow.
 */
@DisplayName("EventLifecyclePublisher publish-failure reporting Tests")
class EventLifecyclePublisherPublishFailureTest {

    private InMemoryEventStore store;
    private RecordingListener listener;

    @BeforeEach
    void setUp() {
        store = new InMemoryEventStore();
        listener = new RecordingListener();
    }

    private EventLifecyclePublisher publisher(EventPublisher origin, PublishFailureListener failureListener) {
        return new EventLifecyclePublisher(origin, store, "test-service", LifecycleResolver.standard(),
                null, null, EventLifecyclePublisher.InsertStrategy.AUTO, Runnable::run, null, failureListener);
    }

    private static EventPublisher allFailureOrigin() {
        return event -> CompletableFuture.completedFuture(SendResults.of(List.of(
                SendResult.failure("dest", new IllegalStateException("boom"), "transport down"))));
    }

    private static EventPublisher throwingOrigin() {
        return event -> CompletableFuture.failedFuture(new IllegalStateException("sync boom"));
    }

    @Test
    @DisplayName("MANAGED all-failure reports once and marks the event FAILED")
    void managedAllFailureReportsOnce() {
        EventLifecyclePublisher publisher = publisher(allFailureOrigin(), listener);

        publisher.publish(new ManagedAnnotatedEvent()).join();

        assertThat(listener.failures).hasSize(1);
        PublishFailure failure = listener.failures.get(0);
        assertThat(failure.lifecycle()).isEqualTo(EventLifecycle.MANAGED);
        assertThat(failure.reason()).isEqualTo(PublishFailure.FailureReason.ALL_FAILURE);
        assertThat(failure.service()).isEqualTo("test-service");
        assertThat(failure.errorType()).isNull();
        assertThat(store.findByStatuses(
                List.of(EventStatus.FAILED), Instant.now().plusSeconds(1), 10)).hasSize(1);
    }

    @Test
    @DisplayName("MANAGED exception reports the error type once")
    void managedExceptionReportsErrorType() {
        EventLifecyclePublisher publisher = publisher(throwingOrigin(), listener);

        // The origin future is already failed, so the completion callback (with a
        // direct store-updater executor) has run by the time publish() returns.
        publisher.publish(new ManagedAnnotatedEvent());

        assertThat(listener.failures).hasSize(1);
        assertThat(listener.failures.get(0).reason()).isEqualTo(PublishFailure.FailureReason.EXCEPTION);
        assertThat(listener.failures.get(0).errorType()).isEqualTo(IllegalStateException.class.getName());
    }

    @Test
    @DisplayName("MANAGED partial success reports PARTIAL_FAILURE once")
    void managedPartialFailureReports() {
        EventPublisher origin = event -> CompletableFuture.completedFuture(SendResults.of(List.of(
                SendResult.failure("dest-1", new IllegalStateException("boom"), "down"),
                SendResult.success("dest-2"))));
        EventLifecyclePublisher publisher = publisher(origin, listener);

        publisher.publish(new ManagedAnnotatedEvent()).join();

        assertThat(listener.failures).hasSize(1);
        assertThat(listener.failures.get(0).reason()).isEqualTo(PublishFailure.FailureReason.PARTIAL_FAILURE);
    }

    @Test
    @DisplayName("MANAGED success reports nothing and marks the event PUBLISHED")
    void managedSuccessReportsNothing() {
        EventPublisher origin = event -> CompletableFuture.completedFuture(
                SendResults.of(List.of(SendResult.success("dest"))));
        EventLifecyclePublisher publisher = publisher(origin, listener);

        publisher.publish(new ManagedAnnotatedEvent()).join();

        assertThat(listener.failures).isEmpty();
        assertThat(store.findByStatuses(
                List.of(EventStatus.PUBLISHED), Instant.now().plusSeconds(1), 10)).hasSize(1);
    }

    @Test
    @DisplayName("PERSISTED failure reports the lifecycle and keeps the UNDEFINED status")
    void persistedFailureReportsAndKeepsUndefined() {
        EventLifecyclePublisher publisher = publisher(throwingOrigin(), listener);
        TestEvent event = TestEvent.create("persisted-failure");

        publisher.publish(event);

        assertThat(listener.failures).hasSize(1);
        assertThat(listener.failures.get(0).lifecycle()).isEqualTo(EventLifecycle.PERSISTED);
        assertThat(listener.failures.get(0).reason()).isEqualTo(PublishFailure.FailureReason.EXCEPTION);
        assertThat(store.findById(event.eventId()).orElseThrow().status()).isEqualTo(EventStatus.UNDEFINED);
    }

    @Test
    @DisplayName("PERSISTED all-failure reports ALL_FAILURE")
    void persistedAllFailureReports() {
        EventLifecyclePublisher publisher = publisher(allFailureOrigin(), listener);

        publisher.publish(TestEvent.create("persisted-all-failure"));

        assertThat(listener.failures).hasSize(1);
        assertThat(listener.failures.get(0).reason()).isEqualTo(PublishFailure.FailureReason.ALL_FAILURE);
    }

    @Test
    @DisplayName("Retry publications report the attempt and the scheduler marker")
    void retryPublicationReportsAttempt() {
        EventLifecyclePublisher publisher = publisher(allFailureOrigin(), listener);
        Event stamped = RetryMetadata.stamp(
                TestEvent.create("retry"), UUID.randomUUID(), RetryKind.DELIVERY, 3);

        publisher.publish(stamped);

        assertThat(listener.failures).hasSize(1);
        assertThat(listener.failures.get(0).retryAttempt()).isEqualTo(3);
        assertThat(listener.failures.get(0).schedulerInitiated()).isTrue();
    }

    @Test
    @DisplayName("A throwing listener does not break the lifecycle flow")
    void throwingListenerDoesNotBreakFlow() {
        PublishFailureListener broken = failure -> {
            throw new IllegalStateException("listener down");
        };
        EventLifecyclePublisher publisher = publisher(allFailureOrigin(), broken);

        assertThatCode(() -> publisher.publish(new ManagedAnnotatedEvent()).join())
                .doesNotThrowAnyException();

        assertThat(store.findByStatuses(
                List.of(EventStatus.FAILED), Instant.now().plusSeconds(1), 10)).hasSize(1);
    }

    @Test
    @DisplayName("Constructors without a listener keep working (no-op reporting)")
    void constructorWithoutListenerWorks() {
        EventLifecyclePublisher publisher = new EventLifecyclePublisher(allFailureOrigin(), store, "test-service");

        assertThatCode(() -> publisher.publish(new ManagedAnnotatedEvent()).join())
                .doesNotThrowAnyException();

        assertThat(store.findByStatuses(
                List.of(EventStatus.FAILED), Instant.now().plusSeconds(1), 10)).hasSize(1);
    }

    // -------------------------------------------------------
    // Inner fixtures
    // -------------------------------------------------------

    private static final class RecordingListener implements PublishFailureListener {

        private final List<PublishFailure> failures = new CopyOnWriteArrayList<>();

        @Override
        public void onPublishFailure(PublishFailure failure) {
            failures.add(failure);
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    static class ManagedAnnotatedEvent {
    }
}