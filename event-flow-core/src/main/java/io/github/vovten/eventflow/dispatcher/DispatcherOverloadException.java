package io.github.vovten.eventflow.dispatcher;

/**
 * Thrown when a transport-initiated dispatch is rejected by the
 * {@link DispatcherOverloadPolicy#REJECT} overload policy because the
 * concurrency limit is exhausted. The failure carries the
 * {@link io.github.vovten.eventflow.retry.FailureKind#OVERLOAD} marker and is
 * handed over to the durable retry without consuming the handler's local
 * retry budget.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public class DispatcherOverloadException extends RuntimeException {

    /**
     * Creates an overload rejection.
     */
    public DispatcherOverloadException() {
        super("Dispatcher concurrency limit exhausted; dispatch rejected by the REJECT overload policy");
    }
}
