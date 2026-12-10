package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.lifecycle.retry.repository.LifecycleRepository;
import io.github.vovten.eventflow.retry.RetryKind;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("AckWriteBatcher Tests")
class AckWriteBatcherTest {

    private final LifecycleRepository repository = mock(LifecycleRepository.class);

    @Test
    @DisplayName("Should flush a batch when max batch size is reached")
    void shouldFlushWhenBatchSizeReached() {
        when(repository.applyAckBatch(anyList()))
                .thenAnswer(invocation -> ((List<?>) invocation.getArgument(0)).size());
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(3, Duration.ofSeconds(1), 100, 1));

        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        UUID third = UUID.randomUUID();
        try {
            batcher.submit(handled(first));
            batcher.submit(handled(second));
            batcher.submit(handled(third));

            await().atMost(2, TimeUnit.SECONDS)
                    .until(() -> batcher.appliedAcks() == 3);

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<AckWrite>> captor = ArgumentCaptor.forClass(List.class);
            verify(repository).applyAckBatch(captor.capture());
            assertThat(captor.getValue()).hasSize(3)
                    .extracting(AckWrite::eventId)
                    .containsExactly(first, second, third);
        } finally {
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should flush a partial batch after the flush interval")
    void shouldFlushAfterFlushInterval() {
        when(repository.applyAckBatch(anyList()))
                .thenAnswer(invocation -> ((List<?>) invocation.getArgument(0)).size());
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofMillis(20), 100, 1));

        UUID eventId = UUID.randomUUID();
        try {
            batcher.submit(handled(eventId));

            await().atMost(2, TimeUnit.SECONDS)
                    .until(() -> batcher.appliedAcks() == 1);
            verify(repository).applyAckBatch(anyList());
        } finally {
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should flush remaining writes on close")
    void shouldFlushOnClose() {
        when(repository.applyAckBatch(anyList()))
                .thenAnswer(invocation -> ((List<?>) invocation.getArgument(0)).size());
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofSeconds(5), 100, 1));

        batcher.submit(handled(UUID.randomUUID()));
        batcher.submit(accepted(UUID.randomUUID(), null));
        batcher.close();

        verify(repository, org.mockito.Mockito.atLeastOnce()).applyAckBatch(anyList());
        assertThat(batcher.appliedAcks()).isEqualTo(2);
    }

    @Test
    @DisplayName("Should drain queued writes in max-size batches on close")
    void shouldDrainQueuedWritesInBatchesOnClose() {
        when(repository.applyAckBatch(anyList()))
                .thenAnswer(invocation -> ((List<?>) invocation.getArgument(0)).size());
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(10, Duration.ofSeconds(30), 100, 1));

        for (int i = 0; i < 25; i++) {
            batcher.submit(handled(UUID.randomUUID()));
        }
        batcher.close();

        assertThat(batcher.appliedAcks()).isEqualTo(25);
        assertThat(batcher.appliedBatches()).isLessThanOrEqualTo(4);
    }

    @Test
    @DisplayName("Should fall back to per-item applyAckBatch when a batch fails")
    void shouldFallBackToPerItemWrites() {
        AtomicBoolean firstBatch = new AtomicBoolean(true);
        when(repository.applyAckBatch(anyList())).thenAnswer(invocation -> {
            if (firstBatch.compareAndSet(true, false)) {
                throw new IllegalStateException("batch failed");
            }
            return ((List<?>) invocation.getArgument(0)).size();
        });
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(2, Duration.ofSeconds(1), 100, 1));

        try {
            batcher.submit(handled(UUID.randomUUID()));
            batcher.submit(handled(UUID.randomUUID()));

            await().atMost(2, TimeUnit.SECONDS)
                    .until(() -> batcher.fallbackItems() == 2);

            verify(repository, org.mockito.Mockito.times(3)).applyAckBatch(anyList());
            assertThat(batcher.fallbackItems()).isEqualTo(2);
        } finally {
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should apply writes synchronously after close")
    void shouldApplySynchronouslyAfterClose() {
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofMillis(10), 100, 1));
        batcher.close();

        UUID eventId = UUID.randomUUID();
        batcher.submit(handled(eventId));

        verify(repository).applyAckBatch(argThat(batch -> batch.size() == 1
                && eventId.equals(batch.get(0).eventId())));
        verify(repository, never()).tryOnHandled(any(), anyInt());
    }

    @Test
    @DisplayName("Should block submitters while the bounded queue is full")
    void shouldBlockSubmittersWhenQueueIsFull() throws InterruptedException {
        CountDownLatch batchStarted = new CountDownLatch(1);
        CountDownLatch releaseBatch = new CountDownLatch(1);
        AtomicBoolean firstBatch = new AtomicBoolean(true);
        when(repository.applyAckBatch(anyList())).thenAnswer(invocation -> {
            if (firstBatch.compareAndSet(true, false)) {
                batchStarted.countDown();
                releaseBatch.await(5, TimeUnit.SECONDS);
            }
            return 1;
        });
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(1, Duration.ofMillis(1), 1, 1));

        try {
            batcher.submit(handled(UUID.randomUUID()));
            assertThat(batchStarted.await(2, TimeUnit.SECONDS)).isTrue();

            batcher.submit(handled(UUID.randomUUID()));
            assertThat(batcher.queueDepth()).isEqualTo(1);

            Thread blockedSubmitter = Thread.ofVirtual()
                    .name("blocked-ack-submitter")
                    .start(() -> batcher.submit(handled(UUID.randomUUID())));
            Thread.sleep(200);
            assertThat(blockedSubmitter.isAlive()).isTrue();

            releaseBatch.countDown();
            blockedSubmitter.join(TimeUnit.SECONDS.toMillis(5));
            assertThat(blockedSubmitter.isAlive()).isFalse();
        } finally {
            releaseBatch.countDown();
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should log and not throw when a synchronous fallback fails")
    void shouldNotThrowWhenSynchronousFallbackFails() {
        when(repository.applyAckBatch(anyList()))
                .thenThrow(new IllegalStateException("store closed"));
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofMillis(10), 100, 1));
        batcher.close();

        batcher.submit(handled(UUID.randomUUID()));

        verify(repository).applyAckBatch(anyList());
    }

    @Test
    @DisplayName("Should apply queued writes for an event before the barrier completes")
    void shouldApplyQueuedWritesBeforeBarrier() {
        when(repository.applyAckBatch(anyList()))
                .thenAnswer(invocation -> ((List<?>) invocation.getArgument(0)).size());
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofSeconds(30), 100, 1));

        UUID eventId = UUID.randomUUID();
        try {
            batcher.submit(new PublishedWrite(eventId, "test.TestEvent", 1));
            batcher.submit(accepted(eventId, null));

            assertThat(batcher.drain(eventId)).isTrue();

            verify(repository).applyAckBatch(argThat(batch -> batch.size() == 2));
            assertThat(batcher.appliedAcks()).isEqualTo(2);
        } finally {
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should not wait for writes of another shard")
    void shouldNotWaitForOtherShards() throws InterruptedException {
        CountDownLatch otherShardBlocked = new CountDownLatch(1);
        CountDownLatch releaseOtherShard = new CountDownLatch(1);
        UUID blockedEvent = UUID.randomUUID();
        when(repository.applyAckBatch(anyList())).thenAnswer(invocation -> {
            List<?> batch = invocation.getArgument(0);
            if (blockedEvent.equals(((AckWrite) batch.get(0)).eventId())) {
                otherShardBlocked.countDown();
                releaseOtherShard.await(5, TimeUnit.SECONDS);
            }
            return batch.size();
        });
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(1, Duration.ofMillis(1), 100, 2));

        UUID drainedEvent = findEventOnOtherShard(blockedEvent);
        try {
            batcher.submit(handled(blockedEvent));
            assertThat(otherShardBlocked.await(2, TimeUnit.SECONDS)).isTrue();

            batcher.submit(handled(drainedEvent));
            assertThat(batcher.drain(drainedEvent)).isTrue();
        } finally {
            releaseOtherShard.countDown();
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should fail open when the barrier times out")
    void shouldFailOpenOnBarrierTimeout() throws InterruptedException {
        CountDownLatch batchStarted = new CountDownLatch(1);
        CountDownLatch releaseBatch = new CountDownLatch(1);
        when(repository.applyAckBatch(anyList())).thenAnswer(invocation -> {
            batchStarted.countDown();
            releaseBatch.await(10, TimeUnit.SECONDS);
            return 1;
        });
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(1, Duration.ofMillis(1), 100, 1));

        try {
            batcher.submit(handled(UUID.randomUUID()));
            assertThat(batchStarted.await(2, TimeUnit.SECONDS)).isTrue();

            assertThat(batcher.drain(UUID.randomUUID())).isFalse();
        } finally {
            releaseBatch.countDown();
            batcher.close();
        }
    }

    @Test
    @DisplayName("Should complete a pending barrier on close")
    void shouldCompletePendingBarrierOnClose() throws InterruptedException {
        CountDownLatch batchStarted = new CountDownLatch(1);
        CountDownLatch releaseBatch = new CountDownLatch(1);
        when(repository.applyAckBatch(anyList())).thenAnswer(invocation -> {
            batchStarted.countDown();
            releaseBatch.await(10, TimeUnit.SECONDS);
            return 1;
        });
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(1, Duration.ofMillis(1), 100, 1));

        UUID eventId = UUID.randomUUID();
        batcher.submit(handled(eventId));
        assertThat(batchStarted.await(2, TimeUnit.SECONDS)).isTrue();

        AtomicBoolean drainResult = new AtomicBoolean();
        Thread drainer = Thread.ofVirtual().start(() -> drainResult.set(batcher.drain(eventId)));
        Thread.sleep(100);
        releaseBatch.countDown();

        drainer.join(TimeUnit.SECONDS.toMillis(5));
        batcher.close();

        assertThat(drainResult).isTrue();
    }

    @Test
    @DisplayName("Should be a no-op after close")
    void shouldNotQueueBarrierAfterClose() {
        AckWriteBatcher batcher = new AckWriteBatcher(repository,
                new AckDbBatchingOptions(100, Duration.ofMillis(10), 100, 1));
        batcher.close();

        assertThat(batcher.drain(UUID.randomUUID())).isTrue();
    }

    private static UUID findEventOnOtherShard(UUID first) {
        int shard = Math.floorMod(first.hashCode(), 2);
        for (int i = 0; i < 1_000; i++) {
            UUID candidate = UUID.randomUUID();
            if (Math.floorMod(candidate.hashCode(), 2) != shard) {
                return candidate;
            }
        }
        throw new IllegalStateException("Unable to find an event id on another shard");
    }

    private static HandledWrite handled(UUID eventId) {
        return new HandledWrite(eventId, "test.TestEvent", 1, RetryKind.PROCESSING);
    }

    private static AcceptedWrite accepted(UUID eventId, Instant deadline) {
        return new AcceptedWrite(eventId, "test.TestEvent", 1, "test-service", deadline);
    }
}
