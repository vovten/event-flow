package io.github.vovten.eventflow.lifecycle;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;

/**
 * Applies lifecycle-store updates after transport completion.
 * <p>
 * Owns both halves of the policy that used to be scattered across the facade:
 * the {@code whenCompleteAsync(body, executor)} wiring and the rule that a failed
 * store update must never turn a successful delivery into an exceptional publish
 * future. Only {@link RuntimeException} is absorbed — errors ({@link Error}) are
 * not store failures and keep propagating.
 * <p>
 * The two primitives are deliberately separate. {@link #after} is the sole owner
 * of the asynchronous hook, so the threading policy is encapsulated in one place.
 * {@link #guarded} is the store-failure boundary, so callers can keep a step
 * outside the guard when the original semantics require it (a publish-failure
 * report must still run after a failed store write, matching the pre-refactoring
 * behaviour).
 * <p>
 * Package-private: this is an implementation detail of
 * {@link EventLifecyclePublisher}, not public API.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
final class StoreUpdateExecutor {

    private static final Logger log = LoggerFactory.getLogger(StoreUpdateExecutor.class);

    private final Executor executor;

    StoreUpdateExecutor(Executor executor) {
        this.executor = Objects.requireNonNull(executor, "executor must not be null");
    }

    /**
     * Attaches a store-update body to a transport future, running it on the
     * configured executor.
     * <p>
     * Equivalent to {@code transport.whenCompleteAsync(body, executor)}: the
     * returned future completes after {@code body} has run and carries the
     * transport outcome unchanged. Exceptions thrown by {@code body} are not
     * expected — compose {@link #guarded} inside it when the step can fail.
     *
     * @param transport the transport future to observe (must not be null)
     * @param body      the store-update body receiving transport result and error
     * @param <T>       transport result type
     * @return a future mirroring the transport outcome after {@code body} ran
     */
    <T> CompletableFuture<T> after(CompletableFuture<T> transport,
                                   BiConsumer<T, Throwable> body) {
        Objects.requireNonNull(transport, "transport must not be null");
        Objects.requireNonNull(body, "body must not be null");
        return transport.whenCompleteAsync(body, executor);
    }

    /**
     * Runs a lifecycle-store step, absorbing {@link RuntimeException}.
     * <p>
     * The returned publish future describes transport delivery. A store failure is
     * logged but must not turn a successful delivery into an exceptional future;
     * the durable retry machinery or the watchdog handles the lifecycle side later.
     * {@link Error} is intentionally not caught: an out-of-memory or linkage
     * failure is not a store hiccup and must surface.
     *
     * @param eventId the event identifier used in the diagnostic
     * @param step    the store update action
     */
    void guarded(UUID eventId, Runnable step) {
        Objects.requireNonNull(step, "step must not be null");
        try {
            step.run();
        } catch (RuntimeException e) {
            log.error("Failed to update lifecycle store for event {}", eventId, e);
        }
    }
}
