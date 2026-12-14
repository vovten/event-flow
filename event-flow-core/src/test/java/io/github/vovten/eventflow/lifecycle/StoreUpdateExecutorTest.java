package io.github.vovten.eventflow.lifecycle;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link StoreUpdateExecutor}: the two primitives own the
 * threading policy and the store-failure boundary respectively.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
@DisplayName("StoreUpdateExecutor Tests")
class StoreUpdateExecutorTest {

    private static final String THREAD_NAME = "store-updater-test";

    private final RecordingExecutor executor = new RecordingExecutor();
    private final StoreUpdateExecutor storeUpdates = new StoreUpdateExecutor(executor);

    @Test
    @DisplayName("after runs the body on the configured executor")
    void afterRunsBodyOnConfiguredExecutor() {
        AtomicReference<String> observedThread = new AtomicReference<>();

        storeUpdates.after(CompletableFuture.completedFuture("ok"),
                (result, error) -> observedThread.set(Thread.currentThread().getName())).join();

        assertThat(executor.threads).isNotEmpty();
        assertThat(observedThread.get()).isEqualTo(executor.threads.get(0));
    }

    @Test
    @DisplayName("after passes the transport result and null error through")
    void afterPassesResultAndNullError() {
        AtomicReference<String> result = new AtomicReference<>();
        AtomicReference<Throwable> error = new AtomicReference<>();

        storeUpdates.after(CompletableFuture.completedFuture("payload"),
                (r, e) -> {
                    result.set(r);
                    error.set(e);
                }).join();

        assertThat(result.get()).isEqualTo("payload");
        assertThat(error.get()).isNull();
    }

    @Test
    @DisplayName("after passes the transport failure through without changing the future outcome")
    void afterPreservesExceptionalFuture() {
        RuntimeException boom = new IllegalStateException("transport down");
        AtomicReference<Throwable> observed = new AtomicReference<>();

        CompletableFuture<String> future = storeUpdates.after(
                CompletableFuture.failedFuture(boom),
                (r, e) -> observed.set(e));

        assertThat(observed.get()).isSameAs(boom);
        assertThatThrownBy(future::join).hasCause(boom);
    }

    @Test
    @DisplayName("after still runs the body on an already completed future")
    void afterRunsOnAlreadyCompletedFuture() {
        AtomicReference<String> result = new AtomicReference<>();

        storeUpdates.after(CompletableFuture.completedFuture("done"), (r, e) -> result.set(r));

        assertThat(result.get()).isEqualTo("done");
    }

    @Test
    @DisplayName("guarded swallows RuntimeException so a store failure never escapes")
    void guardedSwallowsRuntimeException() {
        UUID eventId = UUID.randomUUID();

        assertThatCode(() -> storeUpdates.guarded(eventId, () -> {
            throw new IllegalStateException("store down");
        })).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("guarded does not swallow Error")
    void guardedPropagatesError() {
        UUID eventId = UUID.randomUUID();

        assertThatThrownBy(() -> storeUpdates.guarded(eventId, () -> {
            throw new StackOverflowError("not a store hiccup");
        })).isInstanceOf(StackOverflowError.class);
    }

    @Test
    @DisplayName("guarded runs the step exactly once")
    void guardedRunsStepOnce() {
        AtomicReference<Integer> calls = new AtomicReference<>(0);

        storeUpdates.guarded(UUID.randomUUID(), () -> calls.set(calls.get() + 1));

        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("after composes store updates in declaration order")
    void afterPreservesStepOrder() {
        List<String> order = new CopyOnWriteArrayList<>();

        storeUpdates.after(CompletableFuture.completedFuture("ok"), (r, e) -> {
            storeUpdates.guarded(UUID.randomUUID(), () -> order.add("store"));
            order.add("reporter");
        }).join();

        assertThat(order).containsExactly("store", "reporter");
    }

    /** Records the thread each action ran on; runs inline, so ordering is deterministic. */
    private static final class RecordingExecutor implements Executor {

        private final List<String> threads = new CopyOnWriteArrayList<>();

        @Override
        public void execute(Runnable command) {
            threads.add(Thread.currentThread().getName());
            command.run();
        }
    }
}
