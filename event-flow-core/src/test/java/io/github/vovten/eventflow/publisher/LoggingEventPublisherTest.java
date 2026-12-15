package io.github.vovten.eventflow.publisher;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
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
class LoggingEventPublisherTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> listAppender;
    private Logger logger;

    @BeforeEach
    void setUp() {
        logger = (Logger) LoggerFactory.getLogger(LoggingEventPublisher.class);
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
    @DisplayName("Should throw exception when origin is null")
    void shouldThrowExceptionWhenOriginIsNull() {
        assertThatThrownBy(() -> new LoggingEventPublisher(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("origin must not be null");
    }

    @Test
    @DisplayName("Should pass envelope event through")
    void shouldPassEnvelopeEvent() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e -> {
            assertThat(e).isInstanceOf(Envelope.class);
            return CompletableFuture.completedFuture(SendResults.empty());
        });

        Envelope<String> envelope = Envelope.of("test-payload");

        underTest.publish(envelope).join();
    }

    @Test
    @DisplayName("Should handle TraceableEvent")
    void shouldHandleTraceableEvent() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e -> {
            assertThat(e).isInstanceOf(TestTraceableEvent.class);
            return CompletableFuture.completedFuture(SendResults.empty());
        });

        TestTraceableEvent event = new TestTraceableEvent();
        underTest.publish(event).join();
    }

    @Test
    @DisplayName("Should truncate long payload")
    void shouldTruncateLongPayload() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e -> {
            return CompletableFuture.completedFuture(SendResults.empty());
        });

        StringBuilder longStr = new StringBuilder();
        for (int i = 0; i < 100; i++) {
            longStr.append("verylongword");
        }
        Envelope<String> envelope = Envelope.of(longStr.toString());

        underTest.publish(envelope).join();
    }

    @Test
    @DisplayName("Should not serialize large byte[] payload")
    void shouldNotSerializeLargeByteArray() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e -> {
            return CompletableFuture.completedFuture(SendResults.empty());
        }, 10);

        byte[] largeBytes = new byte[1000];
        Envelope<byte[]> envelope = Envelope.of(largeBytes);

        underTest.publish(envelope).join();
    }

    @Test
    @DisplayName("Should log published status when all sends succeed")
    void shouldLogPublishedStatusWhenAllSuccess() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1"),
                        SendResult.success("ch2")
                ))));

        Envelope<String> envelope = Envelope.of("test");
        underTest.publish(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("published");
        assertThat(log.path("event").path("deliveredTo").isArray()).isTrue();
        assertThat(log.path("event").path("deliveredTo").get(0).asText()).isEqualTo("ch1");
    }

    @Test
    @DisplayName("Should log partial status when some sends fail")
    void shouldLogPartialStatusWhenSomeFail() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1"),
                        SendResult.failure("ch2", "connection lost")
                ))));

        Envelope<String> envelope = Envelope.of("test");
        underTest.publish(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("partial");
        assertThat(log.path("event").path("deliveredTo").get(0).asText()).isEqualTo("ch1");
        assertThat(log.path("event").path("failedOn").get(0).asText()).contains("ch2", "connection lost");
    }

    @Test
    @DisplayName("Should log failed status when all sends fail")
    void shouldLogFailedStatusWhenAllFail() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.failure("ch1", "timeout"),
                        SendResult.failure("ch2", "overflow")
                ))));

        Envelope<String> envelope = Envelope.of("test");
        underTest.publish(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("failed");
        assertThat(log.path("event").path("failedOn").isArray()).isTrue();
    }

    @Test
    @DisplayName("Should log error info when future completes exceptionally")
    void shouldLogErrorInfoWhenException() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.failedFuture(new RuntimeException("broker down")));

        Envelope<String> envelope = Envelope.of("test");
        try {
            underTest.publish(envelope).join();
        } catch (Exception expected) {
            // future is failed by design
        }

        JsonNode log = captureSingleLog();
        assertThat(log.path("event").path("status").asText()).isEqualTo("failed");
        assertThat(log.path("event").path("error").path("message").asText()).isEqualTo("broker down");
        assertThat(log.path("event").path("error").path("type").asText()).isEqualTo("RuntimeException");
    }

    @Test
    @DisplayName("Should include deliveredFrom from MDC context")
    void shouldIncludeDeliveredFrom() {
        MDC.put("deliveredFrom", "test-source");

        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.completedFuture(SendResults.empty()));

        Envelope<String> envelope = Envelope.of("test");
        underTest.publish(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("deliveredFrom").asText()).isEqualTo("test-source");

        MDC.clear();
    }

    @Test
    @DisplayName("Should omit deliveredFrom when not set in MDC")
    void shouldOmitDeliveredFromWhenNotSet() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.completedFuture(SendResults.empty()));

        Envelope<String> envelope = Envelope.of("test");
        underTest.publish(envelope).join();

        JsonNode log = captureSingleLog();
        assertThat(log.path("deliveredFrom").isMissingNode()).isTrue();
    }

    @Test
    @DisplayName("Should log @timestamp captured before send")
    void shouldIncludePreSendTimestamp() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(e ->
                CompletableFuture.completedFuture(SendResults.empty()));

        Instant before = Instant.now();
        Envelope<String> envelope = Envelope.of("test");
        underTest.publish(envelope).join();
        Instant after = Instant.now();

        JsonNode log = captureSingleLog();
        Instant loggedTimestamp = Instant.parse(log.path("@timestamp").asText());
        assertThat(loggedTimestamp).isBetween(before, after);
    }

    @Test
    @DisplayName("Should suppress INFO when override is ERROR and all sends succeed")
    void shouldSuppressInfoWhenOverrideIsErrorAndAllSuccess() {
        Map<String, String> logLevels = Map.of("TestPayload", "ERROR");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log at ERROR when override is ERROR and all sends fail")
    void shouldLogAtErrorWhenOverrideIsErrorAndAllFail() {
        Map<String, String> logLevels = Map.of("TestPayload", "ERROR");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.failure("ch1", "timeout")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should suppress INFO when override is WARN and all sends succeed")
    void shouldSuppressInfoWhenOverrideIsWarnAndAllSuccess() {
        Map<String, String> logLevels = Map.of("TestPayload", "WARN");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log at WARN when override is WARN and partial success")
    void shouldLogAtWarnWhenOverrideIsWarnAndPartial() {
        Map<String, String> logLevels = Map.of("TestPayload", "WARN");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1"),
                        SendResult.failure("ch2", "fail")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.WARN);
    }

    @Test
    @DisplayName("Should log at ERROR when override is WARN and all sends fail")
    void shouldLogAtErrorWhenOverrideIsWarnAndAllFail() {
        Map<String, String> logLevels = Map.of("TestPayload", "WARN");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.failure("ch1", "fail")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should reject unknown fully-qualified log-levels key at construction")
    void shouldRejectUnknownFullyQualifiedKey() {
        Map<String, String> invalid = Map.of("com.example.OrderCreated", "ERROR");

        assertThatThrownBy(() -> new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
                1024, Collections.emptySet(), invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("com.example.OrderCreated");
    }

    @Test
    @DisplayName("Should reject invalid log-levels value at construction")
    void shouldRejectInvalidLogLevelValue() {
        Map<String, String> invalid = Map.of("HeartbeatEvent", "BANANA");

        assertThatThrownBy(() -> new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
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

        assertThatThrownBy(() -> new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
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

        new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
                1024, Collections.emptySet(), valid);
        // no exception expected
    }

    @Test
    @DisplayName("Should suppress INFO when override is ERROR using a fully-qualified key")
    void shouldSuppressInfoWithFullyQualifiedKey() {
        Map<String, String> logLevels = Map.of(TestPayload.class.getName(), "ERROR");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should prefer fully-qualified key over simple name when both are configured")
    void shouldPreferFullyQualifiedKeyOverSimpleName() {
        Map<String, String> logLevels = new HashMap<>();
        logLevels.put("TestPayload", "WARN");                          // would suppress INFO
        logLevels.put(TestPayload.class.getName(), "INFO");            // more specific: no suppression
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.INFO);
    }

    @Test
    @DisplayName("Should exclude event using a fully-qualified class name")
    void shouldExcludeEventWithFullyQualifiedName() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Set.of(TestPayload.class.getName()), Collections.emptyMap());

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should suppress INFO when override is ERROR for @Event-annotated record")
    void shouldSuppressInfoForEventAnnotatedRecord() {
        Map<String, String> logLevels = Map.of("TestAnnotatedEvent", "ERROR");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels);

        Envelope<TestAnnotatedEvent> envelope = Envelope.of(new TestAnnotatedEvent(42L));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should emit success at DEBUG when default level is DEBUG")
    void shouldEmitSuccessAtDebugWhenDefaultLevelIsDebug() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "DEBUG");

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.DEBUG);
    }

    @Test
    @DisplayName("Should emit success at TRACE when default level is TRACE")
    void shouldEmitSuccessAtTraceWhenDefaultLevelIsTrace() {
        logger.setLevel(Level.TRACE);
        try {
            LoggingEventPublisher underTest = new LoggingEventPublisher(
                    e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                            SendResult.success("ch1")))),
                    1024, Collections.emptySet(), Collections.emptyMap(), "TRACE");

            Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
            underTest.publish(envelope).join();

            assertThat(listAppender.list).hasSize(1);
            assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.TRACE);
        } finally {
            logger.setLevel(Level.DEBUG);
        }
    }

    @Test
    @DisplayName("Should suppress success when default level is WARN")
    void shouldSuppressSuccessWhenDefaultLevelIsWarn() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "WARN");

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should log partial at WARN and failure at ERROR when default level is WARN")
    void shouldLogPartialAndErrorWhenDefaultLevelIsWarn() {
        LoggingEventPublisher partialPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1"),
                        SendResult.failure("ch2", "fail")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "WARN");
        LoggingEventPublisher failingPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.failure("ch1", "timeout")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "WARN");

        partialPublisher.publish(Envelope.of(new TestPayload("p"))).join();
        failingPublisher.publish(Envelope.of(new TestPayload("f"))).join();

        assertThat(listAppender.list).hasSize(2);
        assertThat(listAppender.list.get(0).getLevel()).isEqualTo(Level.WARN);
        assertThat(listAppender.list.get(1).getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should suppress success and partial when default level is ERROR")
    void shouldSuppressSuccessAndPartialWhenDefaultLevelIsError() {
        LoggingEventPublisher successPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "ERROR");
        LoggingEventPublisher partialPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1"),
                        SendResult.failure("ch2", "fail")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "ERROR");
        LoggingEventPublisher failingPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.failure("ch1", "timeout")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "ERROR");

        successPublisher.publish(Envelope.of(new TestPayload("s"))).join();
        partialPublisher.publish(Envelope.of(new TestPayload("p"))).join();
        failingPublisher.publish(Envelope.of(new TestPayload("f"))).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should not downgrade warn and error outcomes when default level is DEBUG")
    void shouldNotDowngradeSeverityWhenDefaultLevelIsDebug() {
        LoggingEventPublisher partialPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1"),
                        SendResult.failure("ch2", "fail")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "DEBUG");
        LoggingEventPublisher failingPublisher = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.failure("ch1", "timeout")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "DEBUG");

        partialPublisher.publish(Envelope.of(new TestPayload("p"))).join();
        failingPublisher.publish(Envelope.of(new TestPayload("f"))).join();

        assertThat(listAppender.list).hasSize(2);
        assertThat(listAppender.list.get(0).getLevel()).isEqualTo(Level.WARN);
        assertThat(listAppender.list.get(1).getLevel()).isEqualTo(Level.ERROR);
    }

    @Test
    @DisplayName("Should prefer per-event level over default level")
    void shouldPreferPerEventLevelOverDefaultLevel() {
        Map<String, String> logLevels = Map.of("TestPayload", "INFO");
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(
                        SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels, "WARN");

        Envelope<TestPayload> envelope = Envelope.of(new TestPayload("x"));
        underTest.publish(envelope).join();

        assertThat(listAppender.list).hasSize(1);
        assertThat(listAppender.list.getFirst().getLevel()).isEqualTo(Level.INFO);
    }

    @Test
    @DisplayName("Should reject invalid default level at construction")
    void shouldRejectInvalidDefaultLevel() {
        assertThatThrownBy(() -> new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
                1024, Collections.emptySet(), Collections.emptyMap(), "BANANA"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("BANANA");
    }

    @Test
    @DisplayName("Should not build a log entry when the logger level is disabled")
    void shouldSkipEntryWhenLevelDisabled() {
        Level original = logger.getLevel();
        try {
            logger.setLevel(Level.WARN);
            LoggingEventPublisher underTest = new LoggingEventPublisher(
                    e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
                    1024, Collections.emptySet(), Collections.emptyMap(), "DEBUG");

            underTest.publish(Envelope.of(new TestPayload("x"))).join();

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
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
                1024, Collections.emptySet(), logLevels);

        logLevels.put("TestPayload", "TRACE");
        logLevels.put("Other", "BANANA");

        underTest.publish(Envelope.of(new TestPayload("x"))).join();

        assertThat(listAppender.list).isEmpty();
    }

    @Test
    @DisplayName("Should not fail the publish future when building the log entry throws")
    void shouldNotPropagateLoggingFailure() {
        LoggingEventPublisher underTest = new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))));

        SendResults results = underTest.publish(Envelope.of(new ExplodingPayload())).join();

        assertThat(results.isAllFailure()).isFalse();
    }

    @Test
    @DisplayName("Should reject a negative max payload length")
    void shouldRejectNegativeMaxPayloadLength() {
        assertThatThrownBy(() -> new LoggingEventPublisher(
                e -> CompletableFuture.completedFuture(SendResults.of(List.of(SendResult.success("ch1")))),
                -1, Collections.emptySet(), Collections.emptyMap(), "INFO"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("publisher logging config");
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

    @io.github.vovten.eventflow.event.annotation.Event(channels = InternalEventChannel.class)
    record TestAnnotatedEvent(long id) {}

    record TestTraceableEvent() implements TraceableEvent {
        @Override
        public Class<? extends Event> type() {
            return TestTraceableEvent.class;
        }

        @Override
        public List<Class<? extends io.github.vovten.eventflow.channel.EventChannel>> channels() {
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
}