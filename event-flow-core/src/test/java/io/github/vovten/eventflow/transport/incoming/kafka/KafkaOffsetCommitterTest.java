package io.github.vovten.eventflow.transport.incoming.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

@DisplayName("KafkaOffsetCommitter Tests")
class KafkaOffsetCommitterTest {

    private static final TopicPartition PARTITION = new TopicPartition("topic", 0);

    @Test
    @DisplayName("P1-5: Should apply the configured timeout to commitSync")
    void shouldApplyConfiguredTimeout() {
        Consumer<String, byte[]> consumer = mockConsumer();
        KafkaOffsetCommitter committer = new KafkaOffsetCommitter(Duration.ofMillis(250));

        Map<TopicPartition, Long> confirmed = committer.commit(consumer, Map.of(PARTITION, 42L), "hint");

        assertThat(confirmed).containsEntry(PARTITION, 42L);
        verify(consumer).commitSync(anyMap(), eq(Duration.ofMillis(250)));
    }

    @Test
    @DisplayName("P1-5: Should use the default timeout when none is configured")
    void shouldUseDefaultTimeout() {
        Consumer<String, byte[]> consumer = mockConsumer();
        KafkaOffsetCommitter committer = new KafkaOffsetCommitter();

        committer.commit(consumer, Map.of(PARTITION, 7L), "hint");

        verify(consumer).commitSync(anyMap(), eq(KafkaOffsetCommitter.DEFAULT_COMMIT_TIMEOUT));
    }

    @Test
    @DisplayName("P1-5: Should report a timed-out commit as unconfirmed instead of throwing")
    void shouldReportTimedOutCommitAsUnconfirmed() {
        Consumer<String, byte[]> consumer = mockConsumer();
        Duration timeout = Duration.ofSeconds(1);
        doThrow(new TimeoutException("commit timed out"))
                .when(consumer).commitSync(anyMap(), eq(timeout));
        KafkaOffsetCommitter committer = new KafkaOffsetCommitter(timeout);

        Map<TopicPartition, Long> confirmed = committer.commit(consumer, Map.of(PARTITION, 9L), "hint");

        assertThat(confirmed).isEmpty();
    }

    @Test
    @DisplayName("P1-5: Should reject a non-positive commit timeout")
    void shouldRejectNonPositiveTimeout() {
        assertThatThrownBy(() -> new KafkaOffsetCommitter(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("commitTimeout must be positive");
        assertThatThrownBy(() -> new KafkaOffsetCommitter(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new KafkaOffsetCommitter(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @SuppressWarnings("unchecked")
    private static Consumer<String, byte[]> mockConsumer() {
        return mock(Consumer.class);
    }
}
