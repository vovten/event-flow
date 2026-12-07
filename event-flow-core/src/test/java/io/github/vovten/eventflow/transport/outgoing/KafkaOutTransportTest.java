package io.github.vovten.eventflow.transport.outgoing;

import io.github.vovten.eventflow.test.AbstractTestEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.serialization.EventSerializer;
import io.github.vovten.eventflow.serialization.json.JsonEventSerializer;
import io.github.vovten.eventflow.serialization.msgpack.MsgPackEventSerializer;
import io.github.vovten.eventflow.transport.SendResult;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.lenient;

/**
 * Tests for {@link KafkaOutTransport}.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("KafkaOutTransport Tests")
class KafkaOutTransportTest {

    @Mock
    private KafkaProducer<String, byte[]> mockProducer;

    @Captor
    private ArgumentCaptor<ProducerRecord<String, byte[]>> recordCaptor;

    @Captor
    private ArgumentCaptor<Callback> callbackCaptor;

    @Test
    @DisplayName("Should create transport with default JSON serializer")
    void shouldCreateTransportWithDefaultJsonSerializer() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");

        KafkaOutTransport transport = new KafkaOutTransport(props, "test-topic");

        assertEquals("kafka", transport.name());
    }

    @Test
    @DisplayName("Should create transport with custom JSON serializer")
    void shouldCreateTransportWithCustomJsonSerializer() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");
        EventSerializer serializer = new JsonEventSerializer();

        KafkaOutTransport transport = new KafkaOutTransport(props, "test-topic", serializer);

        assertEquals("kafka", transport.name());
    }

    @Test
    @DisplayName("Should create transport with MessagePack serializer")
    void shouldCreateTransportWithMsgPackSerializer() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");
        EventSerializer serializer = new MsgPackEventSerializer();

        KafkaOutTransport transport = new KafkaOutTransport(props, "test-topic", serializer);

        assertEquals("kafka", transport.name());
    }

    @Test
    @DisplayName("Should send event asynchronously with JSON serializer")
    void shouldSendEventAsyncWithJsonSerializer() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", new JsonEventSerializer());
        transport.producer = mockProducer;

        // Mock async send with immediate success callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 0, 100), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), callbackCaptor.capture());

        CompletableFuture<SendResult> future = transport.send(event);
        SendResult result = future.join();

        assertThat(result.success()).isTrue();
        assertThat(result.destination()).isEqualTo("kafka-test-topic-p0");
        assertThat(result.metadata()).containsEntry("partition", 0);
        assertThat(result.metadata()).containsEntry("offset", 100L);

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.topic()).isEqualTo("test-topic");
        assertThat(capturedRecord.value()).isInstanceOf(byte[].class);
        assertThat(capturedRecord.value()).isNotEmpty();
        assertThat(capturedRecord.value()[0]).isEqualTo((byte) 0x01); // JSON magic byte
    }

    @Test
    @DisplayName("Should send event asynchronously with MessagePack serializer")
    void shouldSendEventAsyncWithMsgPackSerializer() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", new MsgPackEventSerializer());
        transport.producer = mockProducer;

        // Mock async send with immediate success callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 1, 200), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), callbackCaptor.capture());

        CompletableFuture<SendResult> future = transport.send(event);
        SendResult result = future.join();

        assertThat(result.success()).isTrue();
        assertThat(result.destination()).isEqualTo("kafka-test-topic-p1");
        assertThat(result.metadata()).containsEntry("partition", 1);

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.topic()).isEqualTo("test-topic");
        assertThat(capturedRecord.value()).isInstanceOf(byte[].class);
        assertThat(capturedRecord.value()).isNotEmpty();
        assertThat(capturedRecord.value()[0]).isEqualTo((byte) 0x02); // MessagePack magic byte
    }

    @Test
    @DisplayName("Should send event with key resolved by key resolver")
    void shouldSendEventWithResolvedKey() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic",
                new JsonEventSerializer(), EventKeyResolver.eventType());
        transport.producer = mockProducer;

        // Mock async send with immediate success callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 0, 100), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), callbackCaptor.capture());

        CompletableFuture<SendResult> future = transport.send(event);
        future.join();

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.key()).isEqualTo(event.type().getName());
    }

    @Test
    @DisplayName("Should send event without key for none resolver")
    void shouldSendEventWithoutKeyForNoneResolver() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        // Mock async send with immediate success callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 0, 100), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), callbackCaptor.capture());

        CompletableFuture<SendResult> future = transport.send(event);
        future.join();

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.key()).isNull();
    }

    @Test
    @DisplayName("Should handle send failure")
    void shouldHandleSendFailure() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", new JsonEventSerializer());
        transport.producer = mockProducer;

        // Mock async send with error callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 0, 0), new NetworkException("Network error"));
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        CompletableFuture<SendResult> future = transport.send(event);
        SendResult result = future.join();

        assertThat(result.success()).isFalse();
        assertThat(result.destination()).isEqualTo("kafka-test-topic-p0");
        assertThat(result.error()).isInstanceOf(NetworkException.class);
        assertThat(result.errorDetails()).isEqualTo("Network error");
    }

    @Test
    @DisplayName("Should complete exceptionally when serialization fails")
    void shouldCompleteExceptionallyWhenSerializationFails() {
        EventSerializer failingSerializer = new FailingEventSerializer();

        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", failingSerializer);
        transport.producer = mockProducer;

        CompletableFuture<SendResult> future = transport.send(event);

        assertThat(future).isCompletedExceptionally();
        assertThatThrownBy(future::join)
                .hasCauseInstanceOf(RuntimeException.class)
                .hasRootCauseMessage("Serialization error");

        verify(mockProducer, never()).send(any(), any());
    }

    @Test
    @DisplayName("DEFECT-6.3: Should return a failed future when sending on a closed transport")
    void shouldFailFutureWhenSendingOnClosedTransport() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", new JsonEventSerializer());
        transport.producer = mockProducer;
        transport.close();

        var future = transport.send(event);

        assertThat(future.isCompletedExceptionally())
                .as("send() must never throw synchronously; the failure belongs to the future")
                .isTrue();
        assertThatThrownBy(future::join)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("KafkaOutTransport is already closed");
    }

    @Test
    @DisplayName("Should recreate the producer after an unknown topic or partition error")
    void shouldRecreateProducerAfterMetadataError() {
        TestEvent event = TestEvent.create("test-id", "test-message");
        KafkaOutTransport transport = new KafkaOutTransport(
                "localhost:9092", "test-topic", new JsonEventSerializer());
        transport.producer = mockProducer;

        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(null, new UnknownTopicOrPartitionException("stale partition metadata"));
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        assertThat(transport.send(event).join().success()).isFalse();

        transport.refreshProducerIfRequired();

        verify(mockProducer).close(AbstractKafkaOutTransport.CLOSE_TIMEOUT);
        assertThat(transport.producer)
                .as("the next send must not reuse the stale producer")
                .isNotSameAs(mockProducer);
        transport.close();
    }

    @Test
    @DisplayName("Should close producer when close() is called")
    void shouldCloseProducer() {
        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", new JsonEventSerializer());
        transport.producer = mockProducer;

        transport.close();

        verify(mockProducer).close(AbstractKafkaOutTransport.CLOSE_TIMEOUT);
    }

    @Test
    @DisplayName("Should be idempotent on close")
    void shouldBeIdempotentOnClose() {
        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic", new JsonEventSerializer());
        transport.producer = mockProducer;

        transport.close();
        transport.close(); // Second close should be safe

        verify(mockProducer, times(1)).close(AbstractKafkaOutTransport.CLOSE_TIMEOUT);
    }

    @Test
    @DisplayName("Should send event via custom null-safe resolver with resolved key")
    void shouldSendEventViaCustomNullSafeResolver() {
        TestEvent event = TestEvent.create("test-id", "test-message");
        // null-safe custom resolver: null orderId falls back to round-robin per the EventKeyResolver contract
        EventKeyResolver customResolver = ev -> "custom-key";

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic",
                new JsonEventSerializer(), customResolver);
        transport.producer = mockProducer;

        // Mock async send with immediate success callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 0, 100), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), callbackCaptor.capture());

        CompletableFuture<SendResult> future = transport.send(event);
        future.join();

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.key()).isEqualTo("custom-key");
    }

    @Test
    @DisplayName("Should complete send exceptionally without dispatching record when key resolver throws")
    void shouldCompleteExceptionallyWhenKeyResolverThrows() {
        TestEvent event = TestEvent.create("test-id", "test-message");
        // broken custom resolver: throws instead of returning null for a missing key
        EventKeyResolver throwingResolver = ev -> {
            throw new NullPointerException("orderId is null");
        };

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic",
                new JsonEventSerializer(), throwingResolver);
        transport.producer = mockProducer;

        CompletableFuture<SendResult> future = transport.send(event);

        assertThat(future).isCompletedExceptionally();
        assertThatThrownBy(future::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(NullPointerException.class)
                .hasRootCauseMessage("orderId is null");

        verify(mockProducer, never()).send(any(), any(Callback.class));
    }

    @Test
    @DisplayName("Should fall back to null key when event is not supported by metadata resolver")
    void shouldFallBackToNullKeyForUnsupportedEventInMetadataResolver() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        KafkaOutTransport transport = new KafkaOutTransport("localhost:9092", "test-topic",
                new JsonEventSerializer(), EventKeyResolver.metadata("orderId"));
        transport.producer = mockProducer;

        // Mock async send with immediate success callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata("test-topic", 0, 100), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), callbackCaptor.capture());

        CompletableFuture<SendResult> future = transport.send(event);
        future.join();

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.key()).isNull();
    }

    private org.apache.kafka.clients.producer.RecordMetadata mockMetadata(String topic, int partition, long offset) {
        var metadata = mock(org.apache.kafka.clients.producer.RecordMetadata.class);
        lenient().when(metadata.hasOffset()).thenReturn(true);
        lenient().when(metadata.partition()).thenReturn(partition);
        lenient().when(metadata.offset()).thenReturn(offset);
        lenient().when(metadata.topic()).thenReturn(topic);
        return metadata;
    }

    static class TestEvent extends AbstractTestEvent {
        public String id;
        public String message;

        TestEvent() {
            super();
        }

        TestEvent(String id, String message) {
            super();
            this.id = id;
            this.message = message;
        }

        static TestEvent create(String id, String message) {
            return new TestEvent(id, message);
        }

        @Override
        public Class<? extends Event> type() {
            return TestEvent.class;
        }
    }

    static class FailingEventSerializer implements EventSerializer {
        @Override
        public byte[] serialize(Event event) {
            throw new RuntimeException("Serialization error");
        }

        @Override
        public <T extends Event> T deserialize(byte[] data, Class<T> eventType) {
            throw new RuntimeException("Deserialization error");
        }

        @Override
        public byte getCode() {
            return (byte) 0x99;
        }

        @Override
        public String getName() {
            return "failing";
        }
    }
}
