package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.ack.AcceptedAck;
import io.github.vovten.eventflow.lifecycle.ack.FailureAck;
import io.github.vovten.eventflow.lifecycle.ack.NoHandlerAck;
import io.github.vovten.eventflow.lifecycle.ack.SuccessAck;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.dispatcher.HandlerResult;
import io.github.vovten.eventflow.dispatcher.HandlerResults;
import io.github.vovten.eventflow.test.AbstractTestEvent;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.FailureKind;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.retry.RetryMetadata;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("EventLifecycleDispatcher Tests")
class EventLifecycleDispatcherTest {

    private List<Event> publishedAcks;
    private EventPublisher ackPublisher;
    private TestEvent event;

    @BeforeEach
    void setUp() {
        event = new TestEvent("test");
        publishedAcks = new ArrayList<>();
        ackPublisher = ack -> {
            publishedAcks.add(ack);
            return CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("dest"))));
        };
    }

    private Event lastAck() {
        return publishedAcks.get(publishedAcks.size() - 1);
    }

    @Test
    @DisplayName("Should publish SuccessAck on successful dispatch")
    void shouldPublishHandledOnSuccess() {
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        assertThat(lastAck()).isInstanceOf(SuccessAck.class);
        SuccessAck ack = (SuccessAck) lastAck();
        assertThat(ack.originalEventId()).isEqualTo(event.eventId());
    }

    @Test
    @DisplayName("DEFECT-3.1: Should propagate the original processId into SuccessAck")
    void shouldPropagateProcessIdIntoSuccessAck() {
        UUID processId = UUID.randomUUID();
        Envelope<TestEvent> envelope = new Envelope<>(event.eventId(), processId, event.occurredAt(),
                event, Map.of(), event.channels());
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(envelope).join();

        SuccessAck success = (SuccessAck) lastAck();
        assertThat(success.processId()).isEqualTo(processId);
    }

    @Test
    @DisplayName("DEFECT-3.1: Should propagate the original processId into FailureAck")
    void shouldPropagateProcessIdIntoFailureAck() {
        UUID processId = UUID.randomUUID();
        Envelope<TestEvent> envelope = new Envelope<>(event.eventId(), processId, event.occurredAt(),
                event, Map.of(), event.channels());
        EventDispatcher origin = failureDispatcher(new RuntimeException("Handler error"));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(envelope).join();

        FailureAck failure = (FailureAck) lastAck();
        assertThat(failure.processId()).isEqualTo(processId);
    }

    @Test
    @DisplayName("Should publish AcceptedAck before SuccessAck")
    void shouldPublishAcceptedAckBeforeSuccessAck() {
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        assertThat(publishedAcks).hasSize(2);
        assertThat(publishedAcks.get(0)).isInstanceOf(AcceptedAck.class);
        assertThat(publishedAcks.get(1)).isInstanceOf(SuccessAck.class);

        AcceptedAck accepted = (AcceptedAck) publishedAcks.get(0);
        assertThat(accepted.originalEventId()).isEqualTo(event.eventId());
        assertThat(accepted.attempt()).isEqualTo(1);
        assertThat(accepted.maxProcessingMs()).isZero();
    }

    @Test
    @DisplayName("Should log ERROR when an ack publication reports an all-failure result")
    void shouldLogAllFailureAckPublication() {
        EventPublisher failingAckPublisher = ack -> CompletableFuture.completedFuture(
                SendResults.of(List.of(SendResult.failure("local-queue", "Queue is full"))));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(successDispatcher(), failingAckPublisher);
        Logger logger = (Logger) LoggerFactory.getLogger(EventLifecycleDispatcher.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            dispatcher.dispatch(event).join();

            assertThat(appender.list)
                    .anySatisfy(entry -> {
                        assertThat(entry.getLevel()).isEqualTo(Level.ERROR);
                        assertThat(entry.getFormattedMessage())
                                .contains("AcceptedAck")
                                .contains("Queue is full");
                    });
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    @DisplayName("Should log ERROR when an ack publication future fails")
    void shouldLogFailedAckPublicationFuture() {
        EventPublisher failingAckPublisher = ack -> CompletableFuture.failedFuture(
                new IllegalStateException("ack transport down"));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(successDispatcher(), failingAckPublisher);
        Logger logger = (Logger) LoggerFactory.getLogger(EventLifecycleDispatcher.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            dispatcher.dispatch(event).join();

            assertThat(appender.list)
                    .anySatisfy(entry -> {
                        assertThat(entry.getLevel()).isEqualTo(Level.ERROR);
                        assertThat(entry.getFormattedMessage())
                                .contains("AcceptedAck")
                                .contains("ack transport down");
                    });
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    @DisplayName("Should publish NoHandlerAck when no handler is resolved")
    void shouldPublishNoHandlerAckWhenNoHandlers() {
        EventDispatcher origin = new TestDispatcher(e -> CompletableFuture.completedFuture(HandlerResults.empty()));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        assertThat(publishedAcks).hasSize(2);
        assertThat(publishedAcks.get(0)).isInstanceOf(AcceptedAck.class);
        assertThat(publishedAcks.get(1)).isInstanceOf(NoHandlerAck.class);
    }

    @Test
    @DisplayName("Should not publish a final ack for a duplicate")
    void shouldSkipFinalAckForDuplicate() {
        EventDispatcher origin = new TestDispatcher(e -> CompletableFuture.completedFuture(HandlerResults.duplicate()));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        assertThat(publishedAcks).hasSize(1);
        assertThat(publishedAcks.get(0)).isInstanceOf(AcceptedAck.class);
        assertThat(publishedAcks).noneMatch(SuccessAck.class::isInstance);
        assertThat(publishedAcks).noneMatch(NoHandlerAck.class::isInstance);
    }

    @Test
    @DisplayName("Should publish SuccessAck for a duplicate when the dispatch carries retry metadata")
    void shouldAckDuplicateForRetryDispatch() {
        Envelope<TestEvent> envelope = Envelope.of(event)
                .withAdditionalMetadata(RetryMetadata.RETRY_KIND, RetryKind.PROCESSING.name())
                .withAdditionalMetadata(RetryMetadata.ATTEMPT, "2");
        EventDispatcher origin = new TestDispatcher(e -> CompletableFuture.completedFuture(HandlerResults.duplicate()));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(envelope).join();

        // A duplicate only appears after the original delivery completed
        // successfully, so the retry re-publication must close its retry row
        // instead of staying silent until the ack timeout dead-letters it.
        assertThat(lastAck()).isInstanceOf(SuccessAck.class);
        SuccessAck success = (SuccessAck) lastAck();
        assertThat(success.retryKind()).isEqualTo(RetryKind.PROCESSING);
        assertThat(success.attempt()).isEqualTo(2);
    }

    @Test
    @DisplayName("Should echo a processing retry context into processing acks")
    void shouldEchoProcessingRetryContext() {
        Envelope<TestEvent> envelope = Envelope.of(event)
                .withAdditionalMetadata(RetryMetadata.RETRY_KIND, RetryKind.PROCESSING.name())
                .withAdditionalMetadata(RetryMetadata.ATTEMPT, "3");
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(envelope).join();

        AcceptedAck accepted = (AcceptedAck) publishedAcks.get(0);
        SuccessAck success = (SuccessAck) lastAck();
        assertThat(accepted.attempt()).isEqualTo(1);
        assertThat(success.retryKind()).isEqualTo(RetryKind.PROCESSING);
        assertThat(success.attempt()).isEqualTo(3);
    }

    @Test
    @DisplayName("Should echo a delivery retry context into processing acks")
    void shouldEchoDeliveryRetryContext() {
        Envelope<TestEvent> envelope = Envelope.of(event)
                .withAdditionalMetadata(RetryMetadata.RETRY_KIND, RetryKind.DELIVERY.name())
                .withAdditionalMetadata(RetryMetadata.ATTEMPT, "2");
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(envelope).join();

        AcceptedAck accepted = (AcceptedAck) publishedAcks.get(0);
        SuccessAck success = (SuccessAck) lastAck();
        assertThat(accepted.attempt()).isEqualTo(2);
        assertThat(success.retryKind()).isEqualTo(RetryKind.DELIVERY);
        assertThat(success.attempt()).isEqualTo(2);
    }

    @Test
    @DisplayName("Should default retry context to PROCESSING attempt 1")
    void shouldDefaultRetryContext() {
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        SuccessAck success = (SuccessAck) lastAck();
        assertThat(success.retryKind()).isEqualTo(RetryKind.PROCESSING);
        assertThat(success.attempt()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should populate FailureAck retry metadata")
    void shouldPopulateFailureAckRetryMetadata() {
        EventDispatcher origin = failureDispatcher(new RuntimeException("Handler error"));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        FailureAck failure = (FailureAck) lastAck();
        assertThat(failure.retryKind()).isEqualTo(RetryKind.PROCESSING);
        assertThat(failure.attempt()).isEqualTo(1);
        assertThat(failure.retryable()).isTrue();
        assertThat(failure.failedHandlers()).containsExactly("test-handler");
        assertThat(failure.errorType()).isEqualTo(RuntimeException.class.getName());
        assertThat(failure.retryAfterMs()).isZero();
        assertThat(failure.policyName()).isNull();
    }

    @Test
    @DisplayName("Should carry the local processing estimate into AcceptedAck")
    void shouldCarryMaxProcessingMsIntoAcceptedAck() {
        EventDispatcher origin = new TestDispatcher(
                e -> CompletableFuture.completedFuture(
                        HandlerResults.of(List.of(HandlerResult.success("test-handler")))),
                1_234L);
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        AcceptedAck accepted = (AcceptedAck) publishedAcks.get(0);
        assertThat(accepted.maxProcessingMs()).isEqualTo(1_234L);
    }

    @Test
    @DisplayName("Should carry policy-driven retry delay into FailureAck")
    void shouldCarryPolicyDrivenRetryDelayIntoFailureAck() {
        HandlerResult classified = HandlerResult.failure(
                "payment-handler", new RuntimeException("boom"), "boom",
                FailureKind.TRANSIENT_EXHAUSTED, true, 3, "payment-policy", 1_500L);
        EventDispatcher origin = new TestDispatcher(
                e -> CompletableFuture.completedFuture(HandlerResults.of(List.of(classified))));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        FailureAck failure = (FailureAck) lastAck();
        assertThat(failure.retryable()).isTrue();
        assertThat(failure.failedHandlers()).containsExactly("payment-handler");
        assertThat(failure.retryAfterMs()).isEqualTo(1_500L);
        assertThat(failure.policyName()).isEqualTo("payment-policy");
    }

    @Test
    @DisplayName("Should mark a permanent failure as non-retryable")
    void shouldMarkPermanentFailureAsNonRetryable() {
        HandlerResult permanent = HandlerResult.failure(
                "payment-handler", new IllegalArgumentException("bad"), "bad",
                FailureKind.PERMANENT, false, 1, null, 0L);
        EventDispatcher origin = new TestDispatcher(
                e -> CompletableFuture.completedFuture(HandlerResults.of(List.of(permanent))));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        FailureAck failure = (FailureAck) lastAck();
        assertThat(failure.retryable()).isFalse();
        assertThat(failure.retryAfterMs()).isZero();
        assertThat(failure.policyName()).isNull();
    }

    @Test
    @DisplayName("Should publish FailureAck on dispatch failure")
    void shouldPublishHandleFailedOnFailure() {
        EventDispatcher origin = failureDispatcher(new RuntimeException("Handler error"));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.dispatch(event).join();

        assertThat(lastAck()).isInstanceOf(FailureAck.class);
        FailureAck ack = (FailureAck) lastAck();
        assertThat(ack.originalEventId()).isEqualTo(event.eventId());
        assertThat(ack.error()).contains("Handler error");
    }

    @Test
    @DisplayName("Should handle dispatch failure with null error message without NPE")
    void shouldHandleDispatchFailureWithNullErrorMessage() {
        EventDispatcher origin = new TestDispatcher(
                e -> CompletableFuture.failedFuture(new RuntimeException()));
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        var result = dispatcher.dispatch(event);

        assertThrows(Exception.class, result::join);
        assertThat(lastAck()).isInstanceOf(FailureAck.class);
        FailureAck ack = (FailureAck) lastAck();
        assertThat(ack.originalEventId()).isEqualTo(event.eventId());
        // Should fall back to exception class name when message is null
        assertThat(ack.error()).contains("RuntimeException");
    }

    @Test
    @DisplayName("P2-11: Keeps a deep cause chain and its root cause")
    void shouldKeepDeepCauseChain() {
        Throwable current = new RuntimeException("root");
        for (int i = 0; i < 30; i++) {
            current = new RuntimeException("level-" + i, current);
        }

        String chain = EventLifecycleDispatcher.buildErrorChain(current);

        assertThat(chain).contains("level-29").contains("root");
    }

    @Test
    @DisplayName("DEFECT-3.4: Limits the cause chain depth and stops on cycles")
    void shouldLimitCauseChainDepth() {
        Throwable current = new RuntimeException("root");
        for (int i = 0; i < 100; i++) {
            current = new RuntimeException("level-" + i, current);
        }

        String chain = EventLifecycleDispatcher.buildErrorChain(current);

        assertThat(chain)
                .as("The root cause must still be visible when the chain is truncated")
                .contains("root")
                .contains("…");
        assertThat(chain.split("→", -1).length)
                .as("The chain must be bounded")
                .isLessThanOrEqualTo(EventLifecycleDispatcher.MAX_CAUSE_DEPTH + 2);
    }

    @Test
    @DisplayName("DEFECT-3.4: Does not loop forever on a cyclic cause chain")
    void shouldHandleCyclicCauseChain() {
        RuntimeException first = new RuntimeException("first");
        RuntimeException second = new RuntimeException("second");
        first.initCause(second);
        second.initCause(first);

        String chain = EventLifecycleDispatcher.buildErrorChain(first);

        assertThat(chain).contains("first").contains("second").contains("cycle detected");
    }

    @Test
    @DisplayName("Should not publish ack for LifecycleAckEvent")
    void shouldNotPublishAckForAckEvents() {
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);
        SuccessAck ackEvent = new SuccessAck(
                UUID.randomUUID(), event.eventId(), "TestEvent", null,
                List.of(), null, java.time.Instant.now(), RetryKind.PROCESSING, 1);

        dispatcher.dispatch(ackEvent).join();

        assertThat(publishedAcks).isEmpty();
    }

    @Test
    @DisplayName("Should pass through non-TraceableEvent without publishing ack")
    void shouldPassThroughNonTraceableEvent() {
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);
        Event plainEvent = new Event() {
            @Override
            public Class<?> type() {
                return Event.class;
            }
        };

        dispatcher.dispatch(plainEvent).join();

        assertThat(publishedAcks).isEmpty();
    }

    @Test
    @DisplayName("Should not publish ack for event without MANAGED lifecycle")
    void shouldNotPublishAckForNonManagedLifecycle() {
        EventDispatcher origin = successDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);
        Event nonManagedEvent = new Event() {
            @Override
            public Class<?> type() {
                return Event.class;
            }
        };

        dispatcher.dispatch(nonManagedEvent).join();

        assertThat(publishedAcks).isEmpty();
    }

    @Test
    @DisplayName("Should delegate all dispatcher methods")
    void shouldDelegateMethods() {
        TrackingDispatcher origin = new TrackingDispatcher();
        EventLifecycleDispatcher dispatcher = new EventLifecycleDispatcher(origin, ackPublisher);

        dispatcher.register(new Object());
        dispatcher.isRegistered(new Object());
        dispatcher.start(e -> CompletableFuture.completedFuture(null));
        dispatcher.stop();

        assertThat(origin.registerCalled).isTrue();
        assertThat(origin.isRegisteredCalled).isTrue();
        assertThat(origin.startCalled).isTrue();
        assertThat(origin.stopCalled).isTrue();
    }

    private static EventDispatcher successDispatcher() {
        return new TestDispatcher(e -> CompletableFuture.completedFuture(
                HandlerResults.of(List.of(HandlerResult.success("test-handler")))));
    }

    private static EventDispatcher failureDispatcher(Throwable error) {
        return new TestDispatcher(e -> CompletableFuture.completedFuture(
                HandlerResults.of(List.of(
                        HandlerResult.failure("test-handler", error)))));
    }

    private static final class TrackingDispatcher implements EventDispatcher {
        boolean registerCalled;
        boolean isRegisteredCalled;
        boolean startCalled;
        boolean stopCalled;

        @Override
        public CompletableFuture<HandlerResults> dispatch(Event event) {
            return CompletableFuture.completedFuture(
                    HandlerResults.of(List.of(HandlerResult.success("test-handler"))));
        }

        @Override
        public void register(Object listener) {
            registerCalled = true;
        }

        @Override
        public boolean isRegistered(Object listener) {
            isRegisteredCalled = true;
            return false;
        }

        @Override
        public void start(AsyncEventConsumer dispatchConsumer) {
            startCalled = true;
        }

        @Override
        public void stop() {
            stopCalled = true;
        }
    }

    private static class TestDispatcher implements EventDispatcher {
        private final Function<Event, CompletableFuture<HandlerResults>> dispatchFn;
        private final long maxProcessingMs;

        TestDispatcher(Function<Event, CompletableFuture<HandlerResults>> dispatchFn) {
            this(dispatchFn, 0L);
        }

        TestDispatcher(Function<Event, CompletableFuture<HandlerResults>> dispatchFn, long maxProcessingMs) {
            this.dispatchFn = dispatchFn;
            this.maxProcessingMs = maxProcessingMs;
        }

        @Override
        public CompletableFuture<HandlerResults> dispatch(Event event) {
            return dispatchFn.apply(event);
        }

        @Override
        public long maxProcessingMs(Event event) {
            return maxProcessingMs;
        }

        @Override
        public void register(Object listener) {
        }

        @Override
        public boolean isRegistered(Object listener) {
            return false;
        }

        @Override
        public void start(AsyncEventConsumer dispatchConsumer) {
        }

        @Override
        public void stop() {
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    private static class TestEvent extends AbstractTestEvent {
        private final String data;

        TestEvent(String data) {
            super();
            this.data = data;
        }

        @Override
        public Class<? extends Event> type() {
            return TestEvent.class;
        }
    }
}
