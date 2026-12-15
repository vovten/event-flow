package io.github.vovten.eventflow.dispatcher;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @since 1.1.0
*/
class LoggingEventDispatcherTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> listAppender;

    private Logger logger;

    @BeforeEach
    void setUp() {
        logger = (Logger) LoggerFactory.getLogger(LoggingEventDispatcher.class);
        listAppender = new ListAppender<>();
        listAppender.start();
        logger.addAppender(listAppender);
    }

    @AfterEach
    void tearDown() {
        logger.detachAppender(listAppender);
        MDC.clear();
    }

    @Test
    @DisplayName("Should log handled status when all handlers succeed")
    void shouldLogHandledStatusWhenAllSuccess() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.of(List.of(
                        HandlerResult.success("h1"),
                        HandlerResult.success("h2")))));

        Envelope<String> envelope = Envelope.of("test");
        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("handled");
        assertThat(log.path("event").path("handlers").get(0).asText()).isEqualTo("h1");
        assertThat(log.path("event").path("handlers").get(1).asText()).isEqualTo("h2");
    }

    @Test
    @DisplayName("Should log partial status when some handlers fail")
    void shouldLogPartialStatusWhenSomeFail() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.of(List.of(
                        HandlerResult.success("h1"),
                        HandlerResult.failure("h2", "processing error")))));

        Envelope<String> envelope = Envelope.of("test");
        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("partial");
        assertThat(log.path("event").path("failedHandlers").get(0).asText())
                .contains("h2", "processing error");
        assertThat(log.path("event").path("failedCount").asInt()).isEqualTo(1);
    }

    @Test
    @DisplayName("Should log failed status when all handlers fail")
    void shouldLogFailedStatusWhenAllFail() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.of(List.of(
                        HandlerResult.failure("h1", "timeout"),
                        HandlerResult.failure("h2", "error")))));

        Envelope<String> envelope = Envelope.of("test");
        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("failed");
        assertThat(log.path("event").path("failedCount").asInt()).isEqualTo(2);
    }

    @Test
    @DisplayName("Should include occurredAt and processId for TraceableEvent")
    void shouldIncludeEventOccurredAt() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.empty()));

        TestTraceableEvent event = new TestTraceableEvent();
        underTest.dispatch(event).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("occurredAt").isMissingNode()).isFalse();
        assertThat(log.path("event").path("processId").isMissingNode()).isFalse();
    }

    @Test
    @DisplayName("Should handle byte[] payload without serialization error")
    void shouldHandleByteArrayPayload() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.empty()));

        byte[] bytes = new byte[1000];
        Envelope<byte[]> envelope = Envelope.of(bytes);

        underTest.dispatch(envelope).join();
    }

    @Test
    @DisplayName("Should truncate large payload using toString with maxPayloadLength")
    void shouldTruncateLargePayload() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.empty()), 100);

        Map<String, String> largeMap = new LinkedHashMap<>();
        for (int i = 0; i < 30; i++) {
            largeMap.put("key" + i, "value" + i);
        }
        Envelope<Map<String, String>> envelope = Envelope.of(largeMap);

        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        // payload is now a plain string via toString(), truncated to 100 chars + "..."
        String payload = log.path("event").path("payload").asText();
        assertThat(payload).endsWith("...");
        assertThat(payload.length()).isLessThanOrEqualTo(103); // 100 + "..."
    }

    @Test
    @DisplayName("Should capture MDC context before async dispatch")
    void shouldCaptureMdcContext() {
        MDC.put("traceId", "test-trace-123");
        MDC.put("spanId", "test-span-456");

        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.empty()));

        Envelope<String> envelope = Envelope.of("test");
        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("traceId").asText()).isEqualTo("test-trace-123");
        assertThat(log.path("spanId").asText()).isEqualTo("test-span-456");
    }

    @Test
    @DisplayName("Should include deliveredFrom from MDC context")
    void shouldIncludeDeliveredFrom() {
        MDC.put("deliveredFrom", "test-source");

        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.empty()));

        Envelope<String> envelope = Envelope.of("test");
        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("deliveredFrom").asText()).isEqualTo("test-source");
    }

    @Test
    @DisplayName("Should omit deliveredFrom when not set in MDC")
    void shouldOmitDeliveredFromWhenNotSet() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(dispatcherThatReturns(
                HandlerResults.empty()));

        Envelope<String> envelope = Envelope.of("test");
        underTest.dispatch(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("deliveredFrom").isMissingNode()).isTrue();
    }

    @Test
    @DisplayName("Should suppress INFO when override is ERROR and all handlers succeed")
    void shouldSuppressInfoWhenOverrideIsErrorAndAllSuccess() {
        Map<String, String> logLevels = Map.of("TestPayload", "ERROR");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log at ERROR when override is ERROR and all handlers fail")
    void shouldLogAtErrorWhenOverrideIsErrorAndAllFail() {
        Map<String, String> logLevels = Map.of("TestPayload", "ERROR");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.failure("h1", "fail")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should suppress INFO when override is WARN and all handlers succeed")
    void shouldSuppressInfoWhenOverrideIsWarnAndAllSuccess() {
        Map<String, String> logLevels = Map.of("TestPayload", "WARN");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log at WARN when override is WARN and partial success")
    void shouldLogAtWarnWhenOverrideIsWarnAndPartial() {
        Map<String, String> logLevels = Map.of("TestPayload", "WARN");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.success("h1"),
                        HandlerResult.failure("h2", "fail")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.WARN);
    }

    @Test
    @DisplayName("Should log at ERROR when override is WARN and all handlers fail")
    void shouldLogAtErrorWhenOverrideIsWarnAndAllFail() {
        Map<String, String> logLevels = Map.of("TestPayload", "WARN");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.failure("h1", "fail")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should reject unknown fully-qualified log-levels key at construction")
    void shouldRejectUnknownFullyQualifiedKey() {
        Map<String, String> invalid = Map.of("com.example.OrderCreated", "ERROR");

        assertThatThrownBy(() -> new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("com.example.OrderCreated");
    }

    @Test
    @DisplayName("Should reject invalid log-levels value at construction")
    void shouldRejectInvalidLogLevelValue() {
        Map<String, String> invalid = Map.of("HeartbeatEvent", "BANANA");

        assertThatThrownBy(() -> new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BANANA")
                .hasMessageContaining("HeartbeatEvent");
    }

    @Test
    @DisplayName("Should reject empty log-levels key at construction")
    void shouldRejectEmptyLogLevelKey() {
        Map<String, String> invalid = new HashMap<>();
        invalid.put("", "INFO");

        assertThatThrownBy(() -> new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must not be empty");
    }

    @Test
    @DisplayName("Should accept valid log-levels config at construction")
    void shouldAcceptValidLogLevelConfig() {
        Map<String, String> valid = new HashMap<>();
        valid.put("HeartbeatEvent", "ERROR");
        valid.put("HealthCheckEvent", "WARN");
        valid.put("java.lang.String", "ERROR");  // existing FQCN — accepted

        new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), valid);
        // no exception expected
    }

    @Test
    @DisplayName("Should suppress INFO when override is ERROR using a fully-qualified key")
    void shouldSuppressInfoWithFullyQualifiedKey() {
        Map<String, String> logLevels = Map.of(TestPayload.class.getName(), "ERROR");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should prefer fully-qualified key over simple name when both are configured")
    void shouldPreferFullyQualifiedKeyOverSimpleName() {
        Map<String, String> logLevels = new HashMap<>();
        logLevels.put("TestPayload", "WARN");                          // would suppress INFO
        logLevels.put(TestPayload.class.getName(), "INFO");            // more specific: no suppression
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.INFO);
    }

    @Test
    @DisplayName("Should exclude event using a fully-qualified class name")
    void shouldExcludeEventWithFullyQualifiedName() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Set.of(TestPayload.class.getName()), Collections.emptyMap());

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log at INFO when override is INFO and all handlers succeed")
    void shouldLogAtInfoWhenOverrideIsInfoAndAllSuccess() {
        Map<String, String> logLevels = Map.of("TestPayload", "INFO");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.INFO);
    }

    @Test
    @DisplayName("Should log at INFO when override is for different event type (not matching)")
    void shouldLogWhenOverrideIsForDifferentEventType() {
        Map<String, String> logLevels = Map.of("OtherEvent", "ERROR");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.INFO);
    }

    @Test
    @DisplayName("Should suppress INFO when override is ERROR for @Event-annotated record")
    void shouldSuppressInfoForEventAnnotatedRecord() {
        Map<String, String> logLevels = Map.of("TestAnnotatedEvent", "ERROR");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestAnnotatedEvent> envelope = Envelope.of(new TestAnnotatedEvent(42L));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should emit success at DEBUG when default level is DEBUG")
    void shouldEmitSuccessAtDebugWhenDefaultLevelIsDebug() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "DEBUG");

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.DEBUG);
    }

    @Test
    @DisplayName("Should emit success at TRACE when default level is TRACE")
    void shouldEmitSuccessAtTraceWhenDefaultLevelIsTrace() {
        logger.setLevel(Level.TRACE);
        try {
            LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                    dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                    1024, Collections.emptySet(), Collections.emptyMap(), "TRACE");

            Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
            underTest.dispatch(envelope).join();

            assertThat(listAppender.list).hasSize(1);
            assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.TRACE);
        } finally {
            logger.setLevel(Level.DEBUG);
        }
    }

    @Test
    @DisplayName("Should suppress success when default level is WARN")
    void shouldSuppressSuccessWhenDefaultLevelIsWarn() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "WARN");

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log partial at WARN and failure at ERROR when default level is WARN")
    void shouldLogPartialAndErrorWhenDefaultLevelIsWarn() {
        LoggingEventDispatcher partialDispatcher = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.success("h1"),
                        HandlerResult.failure("h2", "processing error")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "WARN");
        LoggingEventDispatcher failingDispatcher = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.failure("h1", "timeout")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "WARN");

        partialDispatcher.dispatch(Envelope.of(new TestPayload("p"))).join();
        failingDispatcher.dispatch(Envelope.of(new TestPayload("f"))).join();

        assertThat(listAppender.list).hasSize(2);
        assertThat(listAppender.list.get(0).getLevel()).isEqualTo(Level.WARN);
        assertThat(listAppender.list.get(1).getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should suppress success and partial when default level is ERROR")
    void shouldSuppressSuccessAndPartialWhenDefaultLevelIsError() {
        LoggingEventDispatcher successDispatcher = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "ERROR");
        LoggingEventDispatcher partialDispatcher = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.success("h1"),
                        HandlerResult.failure("h2", "processing error")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "ERROR");
        LoggingEventDispatcher failingDispatcher = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(
                        HandlerResult.failure("h1", "timeout")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "ERROR");

        successDispatcher.dispatch(Envelope.of(new TestPayload("s"))).join();
        partialDispatcher.dispatch(Envelope.of(new TestPayload("p"))).join();
        failingDispatcher.dispatch(Envelope.of(new TestPayload("f"))).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should prefer per-event level over default level")
    void shouldPreferPerEventLevelOverDefaultLevel() {
        Map<String, String> logLevels = Map.of("TestPayload", "INFO");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels, "WARN");

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.dispatch(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.INFO);
    }

    @Test
    @DisplayName("Should reject invalid default level at construction")
    void shouldRejectInvalidDefaultLevel() {
        assertThatThrownBy(() -> new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.empty()),
                1024, Collections.emptySet(), Collections.emptyMap(), "BANANA"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BANANA");
    }

    @Test
    @DisplayName("Should not build a log entry when the logger level is disabled")
    void shouldSkipEntryWhenLevelDisabled() {
        Level original = logger.getLevel();
        try {
            logger.setLevel(Level.ERROR);
            LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                    dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                    1024, Collections.emptySet(), Collections.emptyMap(), "DEBUG");

            underTest.dispatch(Envelope.of(new TestPayload("x"))).join();

            assertThat(listAppender.list).isEmpty();
        } finally {
            logger.setLevel(original);
        }
    }

    @Test
    @DisplayName("Should ignore external mutation of the log-levels map after construction")
    void shouldSnapshotLogLevels() {
        Map<String, String> logLevels = new HashMap<>();
        logLevels.put("TestPayload", "ERROR");
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                dispatcherThatReturns(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                1024, Collections.emptySet(), logLevels);

        logLevels.put("TestPayload", "TRACE");
        logLevels.put("Other", "BANANA");

        underTest.dispatch(Envelope.of(new TestPayload("x"))).join();

        assertThat(listAppender.list).isEmpty();
    }

    private static EventDispatcher dispatcherThatReturns(HandlerResults results) {
        return new FixedResultsDispatcher(results);
    }

    private JsonNode captureSingleLog() {
        assertThat(listAppender.list).isNotEmpty();
        String json = listAppender.list.getFirst().getFormattedMessage();
        try {
            return MAPPER.readTree(json);
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse log JSON: " + json, e);
        }
    }

    @Test
    @DisplayName("Should not fail the dispatch future when building the log entry throws")
    void shouldNotPropagateLoggingFailure() {
        LoggingEventDispatcher underTest = new LoggingEventDispatcher(
                new FixedResultsDispatcher(HandlerResults.of(List.of(HandlerResult.success("h1")))));

        HandlerResults results = underTest.dispatch(Envelope.of(new ExplodingPayload())).join();

        assertThat(results.isAllFailure()).isFalse();
    }

    @Test
    @DisplayName("Should reject a negative max payload length")
    void shouldRejectNegativeMaxPayloadLength() {
        assertThatThrownBy(() -> new LoggingEventDispatcher(
                new FixedResultsDispatcher(HandlerResults.of(List.of(HandlerResult.success("h1")))),
                -1, Collections.emptySet(), Collections.emptyMap(), "INFO"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("dispatcher logging config");
    }

    private record TestTraceableEvent() implements TraceableEvent {

        @Override
        public Class<? extends Event> type() {
            return TestTraceableEvent.class;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(InternalEventChannel.class);
        }

        @Override
        public UUID eventId() {
            return UUID.randomUUID();
        }

        @Override
        public UUID processId() {
            return UUID.randomUUID();
        }

        @Override
        public Instant occurredAt() {
            return Instant.now();
        }
    }


    record TestPayload(String value) {}

    /**
     * Payload whose {@code toString()} fails, simulating any exception raised while the
     * log entry is being built inside the completion callback.
     */
    record ExplodingPayload() {
        @Override
        public String toString() {
            throw new IllegalStateException("payload rendering failed");
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event()
    record TestAnnotatedEvent(long id) {}

    private static class FixedResultsDispatcher implements EventDispatcher {
        private final HandlerResults results;

        FixedResultsDispatcher(HandlerResults results) {
            this.results = results;
        }

        @Override
        public CompletableFuture<HandlerResults> dispatch(Event event) {
            return CompletableFuture.completedFuture(results);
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
}
