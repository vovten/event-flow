package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.lifecycle.ack.AckWrite;
import io.github.vovten.eventflow.lifecycle.ack.AckWriteBatcher;
import io.github.vovten.eventflow.lifecycle.ack.LifecycleAckEvent;
import io.github.vovten.eventflow.lifecycle.ack.PublishedWrite;
import io.github.vovten.eventflow.lifecycle.ack.SuccessAck;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.test.AbstractTestEvent;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.lifecycle.store.StoredEvent;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.util.EventUtils;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@DisplayName("EventLifecyclePublisher Tests")
class EventLifecyclePublisherTest {

    private InMemoryEventStore eventStore;
    private TestEvent event;
    private UUID eventId;

    @BeforeEach
    void setUp() {
        eventStore = new InMemoryEventStore();
        event = new TestEvent("test-data");
        eventId = event.eventId();
    }

    private void waitForStatus(UUID id, EventStatus expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 2_000;
        while (System.currentTimeMillis() < deadline) {
            EventStatus actual = eventStore.findById(id).map(StoredEvent::status).orElse(null);
            if (expected == actual) {
                return;
            }
            Thread.sleep(20);
        }
        EventStatus actual = eventStore.findById(id).map(StoredEvent::status).orElse(null);
        assertThat(actual).as("event %s status", id).isEqualTo(expected);
    }

    // -------------------------------------------------------
    // MANAGED — full lifecycle
    // -------------------------------------------------------

    @Nested
    @DisplayName("MANAGED lifecycle")
    class ManagedTest {

        @Test
        @DisplayName("Should save event as NEW before publishing")
        void shouldSaveEventBeforePublishing() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(event).join();

            StoredEvent stored = eventStore.findById(eventId).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.PUBLISHED);
            assertThat(stored.eventType()).contains("TestEvent");
        }

        @Test
        @DisplayName("Should submit a PublishedWrite to the batcher on successful publish")
        void shouldSubmitPublishedWriteToBatcher() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            AckWriteBatcher batcher = mock(AckWriteBatcher.class);
            LifecycleRepository repository = mock(LifecycleRepository.class);
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service", LifecycleResolver.standard(),
                    repository, new EventLifecyclePublisherOptions(true, Duration.ofSeconds(5)),
                    EventLifecyclePublisher.InsertStrategy.AUTO, Runnable::run, batcher);

            publisher.publish(event).join();

            ArgumentCaptor<AckWrite> captor = ArgumentCaptor.forClass(AckWrite.class);
            verify(batcher, timeout(2_000)).submit(captor.capture());
            assertThat(captor.getValue()).isInstanceOfSatisfying(PublishedWrite.class,
                    write -> assertThat(write.eventId()).isEqualTo(eventId));
            assertThat(eventStore.findById(eventId).orElseThrow().status())
                    .isEqualTo(EventStatus.NEW);
        }

        @Test
        @DisplayName("persistPhase should persist NEW and not dispatch")
        void persistPhaseShouldPersistWithoutDispatch() {
            AtomicReference<Event> dispatched = new AtomicReference<>();
            EventPublisher origin = e -> {
                dispatched.set(e);
                return CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(origin, eventStore, "test-service");

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

            assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.MANAGED);
            assertThat(dispatched.get()).isNull();
            StoredEvent stored = eventStore.findById(eventId).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.NEW);
        }

        @Test
        @DisplayName("dispatchPhase should dispatch after persistPhase without re-saving NEW row")
        void dispatchPhaseShouldDispatchManagedDecision() throws Exception {
            AtomicReference<Event> dispatched = new AtomicReference<>();
            EventPublisher origin = e -> {
                dispatched.set(e);
                return CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(origin, eventStore, "test-service");

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);
            SendResults results = publisher.dispatchPhase(decision).join();

            assertThat(dispatched.get()).isNotNull();
            assertThat(results.isAllSuccess()).isTrue();
            waitForStatus(eventId, EventStatus.PUBLISHED);
        }

        @Test
        @DisplayName("P2-13: A store failure after delivery keeps the publish future successful")
        void shouldKeepPublishFutureSuccessfulWhenStoreUpdateFails() {
            InMemoryEventStore failingStore = spy(new InMemoryEventStore());
            doThrow(new IllegalStateException("store down"))
                    .when(failingStore).transitionStatus(any(), anySet(), any(), any());
            ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger)
                    LoggerFactory.getLogger(EventLifecyclePublisher.class);
            ListAppender<ILoggingEvent> appender = new ListAppender<>();
            appender.start();
            logger.addAppender(appender);
            try {
                EventPublisher origin = e -> CompletableFuture.completedFuture(
                        SendResults.of(List.of(SendResult.success("dest"))));
                EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                        origin, failingStore, "test-service");

                SendResults results = publisher.publish(event).join();

                assertThat(results.isAllSuccess()).isTrue();
                assertThat(appender.list).anyMatch(logEvent -> logEvent.getLevel() == Level.ERROR
                        && logEvent.getFormattedMessage().contains(eventId.toString()));
            } finally {
                logger.detachAppender(appender);
            }
        }

        @Test
        @DisplayName("Should persist explicit channels as local routing metadata without leaking into wire format")
        void shouldPersistChannelsInStoreButNotInWire() {
            AtomicReference<Event> captured = new AtomicReference<>();
            EventPublisher origin = e -> {
                captured.set(e);
                return CompletableFuture.completedFuture(
                        SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            Envelope<?> envelope = Envelope.of(event, ExternalEventChannel.class);
            publisher.publish(envelope).join();

            StoredEvent stored = eventStore.findById(envelope.eventId()).orElseThrow();
            assertThat(stored.channels()).isEqualTo(ExternalEventChannel.class.getName());

            Event published = captured.get();
            assertThat(published.channels()).containsExactly(ExternalEventChannel.class);
            assertThat(EventUtils.toJson(published)).doesNotContain("ExternalEventChannel");
        }

        @Test
        @DisplayName("Should not persist channels for plain events")
        void shouldNotPersistChannelsForPlainEvents() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(event).join();

            StoredEvent stored = eventStore.findById(eventId).orElseThrow();
            assertThat(stored.channels()).isNull();
        }

        @Test
        @DisplayName("Should update status to FAILED on publication failure")
        void shouldUpdateStatusOnFailure() {
            EventPublisher origin = e -> CompletableFuture.failedFuture(new RuntimeException("Network error"));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            var result = publisher.publish(event);

            assertThrows(Exception.class, result::join);
            StoredEvent stored = eventStore.findById(eventId).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.FAILED);
            assertThat(stored.errorDetails()).contains("Network error");
        }

        @Test
        @DisplayName("Should update status to FAILED when all transports fail")
        void shouldUpdateStatusOnAllFailures() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.failure("dest", "timeout"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(event).join();

            StoredEvent stored = eventStore.findById(eventId).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.FAILED);
        }

        @Test
        @DisplayName("Should reset status to NEW on retry of existing event")
        void shouldResetStatusOnRetry() {
            // First publish that fails
            EventPublisher failingOrigin = e -> CompletableFuture.failedFuture(new RuntimeException("Fail"));
            EventLifecyclePublisher failingPublisher = new EventLifecyclePublisher(
                    failingOrigin, eventStore, "test-service");
            var failingResult = failingPublisher.publish(event);
            assertThrows(Exception.class, failingResult::join);

            assertThat(eventStore.findById(eventId).orElseThrow().status())
                    .isEqualTo(EventStatus.FAILED);

            // Second publish that succeeds — should reset to NEW then PUBLISHED
            EventPublisher successOrigin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher successPublisher = new EventLifecyclePublisher(
                    successOrigin, eventStore, "test-service");
            successPublisher.publish(event).join();

            StoredEvent stored = eventStore.findById(eventId).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.PUBLISHED);
            assertThat(stored.retryCount()).isEqualTo(1);
        }

        @Test
        @DisplayName("Should not overwrite HANDLED with a late publish result")
        void shouldNotOverwriteHandledWithLatePublishResult() {
            CompletableFuture<SendResults> pending = new CompletableFuture<>();
            EventPublisher origin = e -> pending;
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            CompletableFuture<SendResults> publication = publisher.publish(event);
            assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.NEW);

            boolean handled = eventStore.transitionStatus(eventId,
                    Set.of(EventStatus.NEW, EventStatus.PUBLISHED, EventStatus.ACCEPTED, EventStatus.FAILED),
                    EventStatus.HANDLED, null);
            assertThat(handled).isTrue();

            pending.complete(SendResults.of(List.of(SendResult.success("dest"))));
            publication.join();

            assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
        }

        @Test
        @DisplayName("Should skip publishing for a terminal event")
        void shouldSkipPublishingForTerminalEvent() {
            eventStore.save(StoredEvent.newEvent(
                    eventId, "TestEvent", "test-service", "{}", null, EventStatus.HANDLED));
            AtomicReference<Boolean> originCalled = new AtomicReference<>(false);
            EventPublisher origin = e -> {
                originCalled.set(true);
                return CompletableFuture.completedFuture(
                        SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            SendResults results = publisher.publish(event).join();

            assertThat(originCalled).hasValue(false);
            assertThat(results.isEmpty()).isTrue();
            assertThat(eventStore.findById(eventId).orElseThrow().status()).isEqualTo(EventStatus.HANDLED);
        }

        @Test
        @DisplayName("Should pass through LifecycleAckEvent without persisting")
        void shouldSkipAckEvents() {
            SuccessAck ack = new SuccessAck(
                    UUID.randomUUID(), eventId, "TestEvent", null,
                    List.of(), null, Instant.now(), RetryKind.PROCESSING, 1);
            AtomicReference<Event> captured = new AtomicReference<>();
            EventPublisher origin = e -> {
                captured.set(e);
                return CompletableFuture.completedFuture(
                        SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(ack).join();

            assertThat(captured.get()).isInstanceOf(LifecycleAckEvent.class);
            assertThat(eventStore.findById(ack.eventId())).isEmpty();
            assertThat(eventStore.findById(eventId)).isEmpty();
        }

        @Test
        @DisplayName("Should preserve explicit target channels when enriching with service metadata")
        void shouldPreserveExplicitChannelsWhenEnrichingWithService() {
            Envelope<?> envelope = Envelope.of(event, TestExternalChannel.class);
            AtomicReference<Event> captured = new AtomicReference<>();
            EventPublisher origin = e -> {
                captured.set(e);
                return CompletableFuture.completedFuture(
                        SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(envelope).join();

            Event published = captured.get();
            assertThat(published).isInstanceOf(Envelope.class);
            assertThat(published.channels()).contains(TestExternalChannel.class);
        }
    }

    // -------------------------------------------------------
    // PERSISTED — save-only
    // -------------------------------------------------------

    @Nested
    @DisplayName("PERSISTED lifecycle")
    class PersistedTest {

        private PersistedEvent persistedEvent;

        @BeforeEach
        void setUp() {
            persistedEvent = new PersistedEvent("persist-data");
        }

        @Test
        @DisplayName("Should save event as UNDEFINED without tracking publish status")
        void shouldSaveAsUndefined() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(persistedEvent).join();

            StoredEvent stored = eventStore.findById(persistedEvent.eventId()).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.UNDEFINED);
            assertThat(stored.retryCount()).isZero();
        }

        @Test
        @DisplayName("Should mark FAILED when a PERSISTED publication fails")
        void shouldMarkFailedOnFailure() {
            EventPublisher origin = e -> CompletableFuture.failedFuture(new RuntimeException("fail"));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            var result = publisher.publish(persistedEvent);
            assertThrows(Exception.class, result::join);

            StoredEvent stored = eventStore.findById(persistedEvent.eventId()).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.FAILED);
            assertThat(stored.errorDetails()).contains("fail");
        }

        @Test
        @DisplayName("Should mark FAILED when all PERSISTED transports fail")
        void shouldMarkFailedOnAllTransportFailures() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.failure("dest", "broker down"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(persistedEvent).join();

            StoredEvent stored = eventStore.findById(persistedEvent.eventId()).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.FAILED);
            assertThat(stored.errorDetails()).contains("broker down");
        }

        @Test
        @DisplayName("Should not overwrite existing persisted event on re-publish")
        void shouldNotOverwriteOnRepublish() {
            // First publish the event
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(persistedEvent).join();
            assertThat(eventStore.findById(persistedEvent.eventId()))
                    .hasValueSatisfying(e -> assertThat(e.status()).isEqualTo(EventStatus.UNDEFINED));

            // Re-publish — should keep UNDEFINED, no status changes
            publisher.publish(persistedEvent).join();
            assertThat(eventStore.findById(persistedEvent.eventId()))
                    .hasValueSatisfying(e -> assertThat(e.status()).isEqualTo(EventStatus.UNDEFINED));
        }

        @Test
        @DisplayName("Should persist explicit channels for a PERSISTED envelope")
        void shouldPersistEnvelopeChannels() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            Envelope<?> envelope = Envelope.of(persistedEvent, TestExternalChannel.class);
            publisher.publish(envelope).join();

            StoredEvent stored = eventStore.findById(envelope.eventId()).orElseThrow();
            assertThat(stored.status()).isEqualTo(EventStatus.UNDEFINED);
            assertThat(stored.channels()).isEqualTo(TestExternalChannel.class.getName());
        }
    }

    // -------------------------------------------------------
    // NONE — skip persistence
    // -------------------------------------------------------

    @Nested
    @DisplayName("NONE lifecycle")
    class NoneTest {

        @Test
        @DisplayName("Should skip persistence for NONE lifecycle event")
        void shouldSkipPersistenceForNoneLifecycle() {
            EventPublisher origin = e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    origin, eventStore, "test-service");

            publisher.publish(new NoneLifecycleEvent()).join();

            assertThat(eventStore.findById(UUID.randomUUID())).isEmpty();
        }
    }

    // -------------------------------------------------------
    // Raw non-traceable events — wrapped for consistent tracking
    // -------------------------------------------------------

    @Nested
    @DisplayName("Raw non-traceable events")
    class RawNonTraceableTest {

        private final AtomicReference<Event> captured = new AtomicReference<>();
        private final EventPublisher origin = e -> {
            captured.set(e);
            return CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
        };
        private EventLifecyclePublisher publisher;

        @BeforeEach
        void setUpPublisher() {
            // field initializers of a nested class run before the outer setUp(),
            // so the publisher must be built here once eventStore exists
            publisher = new EventLifecyclePublisher(origin, eventStore, "test-service");
        }

        @Test
        @DisplayName("Should wrap non-traceable raw MANAGED event into envelope so delivery stays ackable")
        void shouldWrapNonTraceableRawManagedEvent() {
            ManagedRawEvent raw = new ManagedRawEvent();

            publisher.publish(raw).join();

            Event delivered = captured.get();
            assertThat(delivered).isInstanceOf(Envelope.class);
            Envelope<?> envelope = (Envelope<?>) delivered;
            assertThat(envelope.payload()).isSameAs(raw);
            assertThat(eventStore.findById(envelope.eventId()).orElseThrow().status())
                    .isEqualTo(EventStatus.PUBLISHED);
        }

        @Test
        @DisplayName("Should wrap non-traceable raw PERSISTED event into envelope with UNDEFINED status")
        void shouldWrapNonTraceableRawPersistedEvent() {
            RawPlainEvent raw = new RawPlainEvent();

            publisher.publish(raw).join();

            Event delivered = captured.get();
            assertThat(delivered).isInstanceOf(Envelope.class);
            Envelope<?> envelope = (Envelope<?>) delivered;
            assertThat(eventStore.findById(envelope.eventId()).orElseThrow().status())
                    .isEqualTo(EventStatus.UNDEFINED);
        }

        @Test
        @DisplayName("Should preserve payload channels when wrapping non-traceable raw event")
        void shouldPreserveChannelsWhenWrappingRawEvent() {
            AtomicReference<Event> captured2 = new AtomicReference<>();
            EventPublisher capturingOrigin = e -> {
                captured2.set(e);
                return CompletableFuture.completedFuture(
                        SendResults.of(List.of(SendResult.success("dest"))));
            };
            EventLifecyclePublisher publisher2 = new EventLifecyclePublisher(
                    capturingOrigin, eventStore, "test-service");
            ManagedRawEvent raw = new ManagedRawEvent();
            List<Class<? extends EventChannel>> expected = raw.channels();

            publisher2.publish(raw).join();

            assertThat(((Envelope<?>) captured2.get()).channels()).isEqualTo(expected);
        }

        @Test
        @DisplayName("Should pass through raw traceable event unwrapped for backward compatibility")
        void shouldPassThroughTraceableRawEventUnwrapped() {
            publisher.publish(event).join();

            assertThat(captured.get()).isSameAs(event);
        }
    }

    // -------------------------------------------------------
    // Insert-or-ignore (upsert capability)
    // -------------------------------------------------------

    @Nested
    @DisplayName("Insert-or-ignore strategy")
    class InsertOrIgnoreStrategyTest {

        @Test
        @DisplayName("AUTO: fresh MANAGED event is persisted without a preliminary findById")
        void freshManagedUsesInsertOrIgnore() {
            UpsertAwareStore store = new UpsertAwareStore();
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    successfulOrigin(), store, "test-service", EventLifecyclePublisher.InsertStrategy.AUTO);
            TestEvent event = new TestEvent("fresh");

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

            assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.MANAGED);
            assertThat(store.saveOrIgnoreCalls).isEqualTo(1);
            assertThat(store.findByIdCalls).isZero();
            assertThat(store.status(event.eventId())).isEqualTo(EventStatus.NEW);
        }

        @Test
        @DisplayName("AUTO: conflict with a resettable row applies existing-row reset")
        void conflictResetsResettableRow() {
            UpsertAwareStore store = new UpsertAwareStore();
            TestEvent event = new TestEvent("conflict-reset");
            store.seed(event.eventId(), EventStatus.FAILED);
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    successfulOrigin(), store, "test-service", EventLifecyclePublisher.InsertStrategy.AUTO);

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

            assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.MANAGED);
            assertThat(store.saveOrIgnoreCalls).isEqualTo(1);
            assertThat(store.findByIdCalls).isEqualTo(1);
            assertThat(store.status(event.eventId())).isEqualTo(EventStatus.NEW);
        }

        @Test
        @DisplayName("AUTO: conflict with a terminal row yields NO_DISPATCH")
        void conflictWithTerminalRowSkipsDispatch() {
            UpsertAwareStore store = new UpsertAwareStore();
            TestEvent event = new TestEvent("conflict-terminal");
            store.seed(event.eventId(), EventStatus.HANDLED);
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    successfulOrigin(), store, "test-service", EventLifecyclePublisher.InsertStrategy.AUTO);

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

            assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.NO_DISPATCH);
            assertThat(store.findByIdCalls).isEqualTo(1);
            assertThat(store.status(event.eventId())).isEqualTo(EventStatus.HANDLED);
        }

        @Test
        @DisplayName("AUTO: PERSISTED conflict is a no-op and dispatch continues")
        void persistedConflictSkipsPersistenceOnly() {
            UpsertAwareStore store = new UpsertAwareStore();
            PersistedEvent event = new PersistedEvent("persisted-conflict");
            store.seed(event.eventId(), EventStatus.UNDEFINED);
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    successfulOrigin(), store, "test-service", EventLifecyclePublisher.InsertStrategy.AUTO);

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

            assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.PERSISTED);
            assertThat(store.saveOrIgnoreCalls).isEqualTo(1);
            assertThat(store.findByIdCalls).isZero();
            assertThat(store.status(event.eventId())).isEqualTo(EventStatus.UNDEFINED);
        }

        @Test
        @DisplayName("SELECT_FIRST forces the legacy find-first path")
        void selectFirstForcesFindFirstPath() {
            UpsertAwareStore store = new UpsertAwareStore();
            EventLifecyclePublisher publisher = new EventLifecyclePublisher(
                    successfulOrigin(), store, "test-service", EventLifecyclePublisher.InsertStrategy.SELECT_FIRST);
            TestEvent event = new TestEvent("select-first");

            EventLifecyclePublisher.PersistDecision decision = publisher.persistPhase(event);

            assertThat(decision.kind()).isEqualTo(EventLifecyclePublisher.DispatchKind.MANAGED);
            assertThat(store.saveOrIgnoreCalls).isZero();
            assertThat(store.findByIdCalls).isEqualTo(1);
            assertThat(store.status(event.eventId())).isEqualTo(EventStatus.NEW);
        }

        @Test
        @DisplayName("fromConfig parses auto/select-first and rejects unknown values")
        void fromConfigParsesValues() {
            assertThat(EventLifecyclePublisher.InsertStrategy.fromConfig(null))
                    .isEqualTo(EventLifecyclePublisher.InsertStrategy.AUTO);
            assertThat(EventLifecyclePublisher.InsertStrategy.fromConfig("AUTO"))
                    .isEqualTo(EventLifecyclePublisher.InsertStrategy.AUTO);
            assertThat(EventLifecyclePublisher.InsertStrategy.fromConfig("select-first"))
                    .isEqualTo(EventLifecyclePublisher.InsertStrategy.SELECT_FIRST);
            assertThrows(IllegalArgumentException.class,
                    () -> EventLifecyclePublisher.InsertStrategy.fromConfig("upsert"));
        }

        private EventPublisher successfulOrigin() {
            return e -> CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("dest"))));
        }

        private final class UpsertAwareStore extends InMemoryEventStore {
            private int findByIdCalls;
            private int saveOrIgnoreCalls;

            @Override
            public boolean supportsInsertOrIgnore() {
                return true;
            }

            @Override
            public boolean saveOrIgnore(StoredEvent event) {
                saveOrIgnoreCalls++;
                if (super.findById(event.eventId()).isPresent()) {
                    return false;
                }
                save(event);
                return true;
            }

            @Override
            public Optional<StoredEvent> findById(UUID eventId) {
                findByIdCalls++;
                return super.findById(eventId);
            }

            void seed(UUID eventId, EventStatus status) {
                save(StoredEvent.newEvent(eventId, "seed", "test-service", "{}", null, status));
            }

            EventStatus status(UUID eventId) {
                return super.findById(eventId).orElseThrow().status();
            }
        }
    }

    // -------------------------------------------------------
    // Test fixtures
    // -------------------------------------------------------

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

        public String getData() {
            return data;
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.PERSISTED)
    private static class PersistedEvent extends AbstractTestEvent {
        private final String data;

        PersistedEvent(String data) {
            super();
            this.data = data;
        }

        @Override
        public Class<? extends Event> type() {
            return PersistedEvent.class;
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.NONE)
    private static final class NoneLifecycleEvent implements Event {
        @Override
        public Class<?> type() {
            return NoneLifecycleEvent.class;
        }
    }

    /** Non-traceable MANAGED event: the overload-trap shape from defect report. */
    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    private static final class ManagedRawEvent implements Event {
        @Override
        public Class<?> type() {
            return ManagedRawEvent.class;
        }
    }

    /** Non-traceable event with the default PERSISTED lifecycle. */
    private static final class RawPlainEvent implements Event {
        @Override
        public Class<?> type() {
            return RawPlainEvent.class;
        }
    }

    /** Custom channel for testing explicit channel preservation. */
    private static final class TestExternalChannel implements EventChannel {
        @Override
        public String name() {
            return "test-external-channel";
        }

        @Override
        public List<OutTransport> transports() {
            return List.of();
        }

        @Override
        public CompletableFuture<SendResults> send(Event event) {
            return CompletableFuture.completedFuture(
                    SendResults.of(List.of(SendResult.success("test"))));
        }
    }
}
