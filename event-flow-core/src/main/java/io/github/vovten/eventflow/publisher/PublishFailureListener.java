package io.github.vovten.eventflow.publisher;

/**
 * Receives notifications about failed publish attempts from
 * {@link io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher}.
 * <p>
 * The hook is the observability surface of the {@code PERSISTED} lifecycle (ADR-0005):
 * persisted events are never status-tracked after dispatch, so their failures are
 * reported here instead of being written into the event status. The contract:
 * <ul>
 *   <li>exactly one invocation per failed publish attempt (including partial and
 *       retry publications); never invoked for successful attempts;</li>
 *   <li>implementations must be cheap and thread-safe — notifications happen on
 *       store-updater threads;</li>
 *   <li>an implementation that throws is logged and swallowed: observability never
 *       breaks the lifecycle flow.</li>
 * </ul>
 * A {@code null} listener means no-op. The Spring auto-configuration wires a Micrometer
 * counter ({@code eventflow.publish.failures}) when {@code MeterRegistry} is available.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 * @see PublishFailure
 */
@FunctionalInterface
public interface PublishFailureListener {

    /**
     * Invoked exactly once for a failed publish attempt.
     *
     * @param failure the failure details (never null)
     */
    void onPublishFailure(PublishFailure failure);

    /**
     * Returns a no-op listener, used as a Null Object where a listener is
     * optional so that collaborators never branch on {@code null}.
     *
     * @return a listener that ignores every failure
     */
    static PublishFailureListener none() {
        return failure -> {
        };
    }
}