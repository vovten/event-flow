package io.github.vovten.eventflow.transport.outgoing;

import io.github.vovten.eventflow.event.AbstractTraceableEvent;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.test.TestEvent;
import io.github.vovten.eventflow.serialization.json.JsonEventSerializer;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.TransportException;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.NetworkException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Tests for {@link BroadcastKafkaOutTransport}.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("BroadcastKafkaPublisherTransport Tests")
class BroadcastKafkaOutTransportTest {

    @Mock
    private KafkaProducer<String, byte[]> mockProducer;

    @Captor
    private ArgumentCaptor<ProducerRecord<String, byte[]>> recordCaptor;

    @Test
    @DisplayName("Should create broadcast transport")
    void shouldCreateBroadcastTransport() {
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "localhost:9092");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport(props, "test-topic");

        assertEquals("kafka", transport.name());
    }

    @Test
    @DisplayName("Should send event to all partitions asynchronously")
    void shouldSendEventToAllPartitions() {
        List<PartitionInfo> partitions = createPartitionInfo(3);
        when(mockProducer.partitionsFor("test-topic")).thenReturn(partitions);

        // Mock async send with callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), any(Callback.class));

        TestEvent event = TestEvent.create("test-id", "test-message");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        CompletableFuture<SendResult> future = transport.send(event);
        SendResult result = future.join();

        assertThat(result.success()).isTrue();
        verify(mockProducer, times(3)).send(any(), any(Callback.class));
        List<ProducerRecord<String, byte[]>> capturedRecords = recordCaptor.getAllValues();
        assertThat(capturedRecords).hasSize(3);
        assertThat(capturedRecords.get(0).partition()).isEqualTo(0);
        assertThat(capturedRecords.get(1).partition()).isEqualTo(1);
        assertThat(capturedRecords.get(2).partition()).isEqualTo(2);
    }

    @Test
    @DisplayName("Should return failed result when all partitions fail")
    void shouldReturnFailedResultWhenAllPartitionsFail() {
        List<PartitionInfo> partitions = createPartitionInfo(2);
        when(mockProducer.partitionsFor("test-topic")).thenReturn(partitions);

        // Mock async send with callback that reports error
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(null, new NetworkException("Network error"));
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        TestEvent event = TestEvent.create("test-id", "test-message");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        CompletableFuture<SendResult> future = transport.send(event);
        SendResult result = future.join();

        assertThat(result.success()).isFalse();
        assertThat(result.error()).isInstanceOf(NetworkException.class);
        assertThat(result.errorDetails()).contains("Failed to broadcast event");
        assertThat(result.errorDetails()).contains("0/2 successful");
    }

    @Test
    @DisplayName("P1-3: Should drop the partition cache after an all-failure broadcast")
    void shouldInvalidatePartitionCacheAfterAllFailure() {
        when(mockProducer.partitionsFor("test-topic"))
                .thenReturn(createPartitionInfo(2), createPartitionInfo(3));
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(null, new NetworkException("Network error"));
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        TestEvent event = TestEvent.create("test-id", "test-message");
        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        assertThat(transport.send(event).join().success()).isFalse();
        assertThat(transport.send(event).join().success()).isFalse();

        verify(mockProducer, times(2)).partitionsFor("test-topic");
        verify(mockProducer, times(5)).send(any(), any(Callback.class));
    }

    @Test
    @DisplayName("P1-3: Should keep the partition cache after a successful broadcast")
    void shouldKeepPartitionCacheAfterSuccessfulBroadcast() {
        when(mockProducer.partitionsFor("test-topic")).thenReturn(createPartitionInfo(2));
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        TestEvent event = TestEvent.create("test-id", "test-message");
        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        assertThat(transport.send(event).join().success()).isTrue();
        assertThat(transport.send(event).join().success()).isTrue();

        verify(mockProducer, times(1)).partitionsFor("test-topic");
    }

    @Test
    @DisplayName("DEFECT-6.2: Should fail when any partition fails (strict broadcast semantics)")
    void shouldFailWhenAnyPartitionFails() {
        List<PartitionInfo> partitions = createPartitionInfo(3);
        when(mockProducer.partitionsFor("test-topic")).thenReturn(partitions);

        // Mock async send - first 2 succeed, 3rd fails
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(null, new NetworkException("Network error"));
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        TestEvent event = TestEvent.create("test-id", "test-message");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        CompletableFuture<SendResult> future = transport.send(event);
        SendResult result = future.join();

        assertThat(result.success())
                .as("A partially delivered broadcast must not be reported as success")
                .isFalse();
        assertThat(result.error()).isInstanceOf(NetworkException.class);
        assertThat(result.errorDetails()).contains("2/3 successful");
        assertThat(result.metadata().get("successfulPartitions")).isEqualTo(List.of(0, 1));
        assertThat(result.metadata().get("failedPartitions")).isEqualTo(List.of(2));
        verify(mockProducer, times(3)).send(any(), any(Callback.class));
    }

    @Test
    @DisplayName("DEFECT-6.6: Should cache partition metadata across sends")
    void shouldCachePartitionMetadata() {
        List<PartitionInfo> partitions = createPartitionInfo(2);
        when(mockProducer.partitionsFor("test-topic")).thenReturn(partitions);
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;
        TestEvent event = TestEvent.create("test-id", "test-message");

        transport.send(event).join();
        transport.send(event).join();

        verify(mockProducer, times(1)).partitionsFor("test-topic");
    }

    @Test
    @DisplayName("DEFECT-6.6: Should refresh partition metadata after the cache is invalidated")
    void shouldRefreshPartitionMetadataAfterInvalidation() {
        List<PartitionInfo> partitions = createPartitionInfo(1);
        when(mockProducer.partitionsFor("test-topic")).thenReturn(partitions);
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).when(mockProducer).send(any(), any(Callback.class));

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;
        TestEvent event = TestEvent.create("test-id", "test-message");

        transport.send(event).join();
        transport.invalidatePartitionCache();
        transport.send(event).join();

        verify(mockProducer, times(2)).partitionsFor("test-topic");
    }

    @Test
    @DisplayName("Should fail the future when topic has no partitions")
    void shouldFailFutureWhenTopicHasNoPartitions() {
        when(mockProducer.partitionsFor("test-topic")).thenReturn(List.of());

        TestEvent event = TestEvent.create("test-id", "test-message");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        assertThatThrownBy(() -> transport.send(event).join())
                .hasRootCauseInstanceOf(TransportException.class)
                .hasStackTraceContaining("has no partitions");
    }

    @Test
    @DisplayName("Should fail the future when key resolver throws, like the base send contract")
    void shouldFailFutureWhenKeyResolverThrows() {
        TestEvent event = TestEvent.create("test-id", "test-message");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport(
                "localhost:9092", "test-topic", new JsonEventSerializer(),
                ignored -> {
                    throw new IllegalStateException("resolver exploded");
                });

        assertThatThrownBy(() -> transport.send(event).join())
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasStackTraceContaining("resolver exploded");
    }

    @Test
    @DisplayName("DEFECT-6.3: Should return a failed future when sending on a closed transport")
    void shouldFailFutureWhenSendingOnClosedTransport() {
        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.close();

        var future = transport.send(TestEvent.create("test-id", "test-message"));

        assertThat(future.isCompletedExceptionally())
                .as("send() must never throw synchronously; the failure belongs to the future")
                .isTrue();
        assertThatThrownBy(future::join)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("BroadcastKafkaOutTransport is already closed");
    }

    @Test
    @DisplayName("Should send to specific partition with correct key and value")
    void shouldSendToSpecificPartitionWithCorrectKeyValue() {
        List<PartitionInfo> partitions = createPartitionInfo(1);
        when(mockProducer.partitionsFor("test-topic")).thenReturn(partitions);

        // Mock async send with callback
        doAnswer(invocation -> {
            Callback callback = invocation.getArgument(1);
            callback.onCompletion(mockMetadata(), null);
            return null;
        }).when(mockProducer).send(recordCaptor.capture(), any(Callback.class));

        TestEvent event = TestEvent.create("test-id", "test-message");

        BroadcastKafkaOutTransport transport = new BroadcastKafkaOutTransport("localhost:9092", "test-topic");
        transport.producer = mockProducer;

        CompletableFuture<SendResult> future = transport.send(event);
        future.join();

        ProducerRecord<String, byte[]> capturedRecord = recordCaptor.getValue();
        assertThat(capturedRecord.topic()).isEqualTo("test-topic");
        assertThat(capturedRecord.key()).isEqualTo(TestEvent.class.getName());
        assertThat(capturedRecord.value()).isNotNull();
    }

    private List<PartitionInfo> createPartitionInfo(int count) {
        List<PartitionInfo> partitions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            partitions.add(new PartitionInfo("test-topic", i, null, null, null));
        }
        return partitions;
    }

    private org.apache.kafka.clients.producer.RecordMetadata mockMetadata() {
        var metadata = mock(org.apache.kafka.clients.producer.RecordMetadata.class);
        lenient().when(metadata.hasOffset()).thenReturn(true);
        lenient().when(metadata.partition()).thenReturn(0);
        lenient().when(metadata.offset()).thenReturn(100L);
        lenient().when(metadata.topic()).thenReturn("test-topic");
        return metadata;
    }

    private static class BroadcastTestEvent extends AbstractTraceableEvent {
        private final String data;

        BroadcastTestEvent(String data) {
            super();
            this.data = data;
        }

        @Override
        public Class<? extends Event> type() {
            return BroadcastTestEvent.class;
        }

        @Override
        public String asJson() {
            return "{\"data\":\"" + data + "\",\"timestamp\":\"" + LocalDateTime.now() + "\"}";
        }
    }
}
