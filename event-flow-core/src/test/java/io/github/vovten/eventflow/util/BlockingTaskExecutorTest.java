package io.github.vovten.eventflow.util;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link BlockingTaskExecutor}.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("BlockingTaskExecutor Tests")
class BlockingTaskExecutorTest {

    @Test
    @DisplayName("Should reject non-positive parallelism")
    void shouldRejectNonPositiveParallelism() {
        assertThatThrownBy(() -> new BlockingTaskExecutor(0))
                .as("A zero concurrency limit would deadlock every task")
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BlockingTaskExecutor(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Should expose the configured parallelism")
    void shouldExposeConfiguredParallelism() {
        assertThat(new BlockingTaskExecutor(7).parallelism()).isEqualTo(7);
    }

    @Test
    @DisplayName("Should run tasks on named virtual threads")
    void shouldRunTasksOnNamedVirtualThreads() throws Exception {
        BlockingTaskExecutor executor = new BlockingTaskExecutor(2);
        AtomicReference<String> threadName = new AtomicReference<>();
        AtomicReference<Boolean> virtual = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);

        executor.named("test-db").execute(() -> {
            threadName.set(Thread.currentThread().getName());
            virtual.set(Thread.currentThread().isVirtual());
            done.countDown();
        });

        assertThat(done.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(threadName.get()).startsWith("test-db-");
        assertThat(virtual.get()).isTrue();
    }

    @Test
    @DisplayName("Should bound the number of concurrent blocking tasks")
    void shouldBoundConcurrentTasks() throws Exception {
        BlockingTaskExecutor executor = new BlockingTaskExecutor(2);
        Executor named = executor.named("bounded");
        CountDownLatch firstTwoStarted = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch allDone = new CountDownLatch(4);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();

        for (int i = 0; i < 4; i++) {
            named.execute(() -> {
                int now = active.incrementAndGet();
                maxActive.accumulateAndGet(now, Math::max);
                firstTwoStarted.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    active.decrementAndGet();
                    allDone.countDown();
                }
            });
        }

        assertThat(firstTwoStarted.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(maxActive.get())
                .as("Only the configured number of tasks may run at the same time")
                .isLessThanOrEqualTo(2);

        release.countDown();
        assertThat(allDone.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(maxActive.get()).isLessThanOrEqualTo(2);
    }
}
