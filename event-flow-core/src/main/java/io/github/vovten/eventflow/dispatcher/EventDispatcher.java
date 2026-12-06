package io.github.vovten.eventflow.dispatcher;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;

import java.util.concurrent.CompletableFuture;

/**
 * Event dispatcher: receives events from configured {@link io.github.vovten.eventflow.transport.InTransport
 * transports} and delivers them to registered listeners.
 * <p>
 * {@link #dispatch(Event)} serves framework-internal re-publications (retry
 * schedulers, after-commit hooks) and custom callers — it never blocks the
 * calling thread. {@link #dispatch(Event, DispatchOrigin)} with
 * {@link DispatchOrigin#TRANSPORT} is the transport consume-loop entry: with a
 * concurrency limit configured, the permit is acquired before the handler task
 * is submitted, pushing backpressure to the event source.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public interface EventDispatcher {

    /**
     * Source of a dispatch call.
     * <p>
     * The origin decides whether the dispatcher may block the calling thread
     * while waiting for a concurrency permit:
     * <ul>
     *   <li>{@link #TRANSPORT} — the call originates from a transport consume
     *       loop. The dispatcher acquires a concurrency permit before submitting
     *       the handler task, so a saturated limit blocks the poll loop itself.
     *       This is the real backpressure path: it slows the event source down.</li>
     *   <li>{@link #INTERNAL} — the call originates from framework-internal
     *       re-publications (retry schedulers, outbox/transactional after-commit
     *       hooks) or from custom code. The permit is acquired inside the
     *       submitted task; the calling thread is never blocked because stopping
     *       these threads stalls recovery without applying pressure to any
     *       source.</li>
     * </ul>
     *
     * @since 2.0.0
     */
    enum DispatchOrigin {
        TRANSPORT,
        INTERNAL
    }

    /**
     * Redirect the event to appropriate listeners asynchronously.
     * <p>
     * Same as {@link #dispatch(Event, DispatchOrigin)} with
     * {@link DispatchOrigin#INTERNAL}.
     *
     * @param event the event
     * @return CompletableFuture that completes with HandlerResults
     */
    CompletableFuture<HandlerResults> dispatch(Event event);

    /**
     * Redirect the event to appropriate listeners asynchronously, stating the
     * source of the call.
     * <p>
     * Custom dispatcher implementations that do not care about the origin keep
     * working unchanged: the default implementation ignores it.
     *
     * @param event  the event
     * @param origin whether the call comes from a transport consume loop
     * @return CompletableFuture that completes with HandlerResults
     * @since 2.0.0
     */
    default CompletableFuture<HandlerResults> dispatch(Event event, DispatchOrigin origin) {
        return dispatch(event);
    }

    /**
     * Returns the estimated maximum local processing time for the event in
     * milliseconds, including local retry backoff.
     * <p>
     * The lifecycle dispatcher uses this value to size the processing
     * acknowledgment timeout. The default is {@code 0} (unknown).
     *
     * @param event the event being dispatched
     * @return estimated local processing time in milliseconds, or 0 when unknown
     * @since 1.4.0
     */
    default long maxProcessingMs(Event event) {
        return 0L;
    }

    /**
     * Register a listener
     *
     * @param listener the listener
     */
    void register(Object listener);

    /**
     * Check if a listener is registered
     *
     * @param listener the listener
     * @return true if the listener is registered, false otherwise
     */
    boolean isRegistered(Object listener);

    /**
     * Start the dispatcher and all configured transports.
     * <p>
     * This method activates all transports and begins delivering events to
     * registered handlers. The provided {@code dispatchConsumer} is used to
     * dispatch events from transports, enabling decorator pattern support.
     * Transports may await the returned future to acknowledge the source
     * only after processing completes.
     *
     * @param dispatchConsumer the consumer to dispatch events to
     */
    void start(AsyncEventConsumer dispatchConsumer);

    /**
     * Stop the dispatcher and all configured transports.
     * <p>
     * This method gracefully shuts down all transports and releases resources.
     */
    void stop();
}
