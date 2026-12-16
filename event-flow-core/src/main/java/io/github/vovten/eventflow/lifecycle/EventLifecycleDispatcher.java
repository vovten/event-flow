package io.github.vovten.eventflow.lifecycle;

import io.github.vovten.eventflow.event.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.ack.*;
import io.github.vovten.eventflow.dispatcher.EventDispatcher;
import io.github.vovten.eventflow.dispatcher.HandlerResults;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.event.TraceableEvent;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.retry.RetryKind;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;
import io.github.vovten.eventflow.transport.SendResults;
import io.github.vovten.eventflow.retry.RetryMetadata;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * A decorator for {@link EventDispatcher} that publishes acknowledgment events
 * ({@link AcceptedAck}, {@link SuccessAck}, {@link FailureAck} or
 * {@link NoHandlerAck}) back to the source channels.
 * <p>
 * {@link AcceptedAck} is published before handler execution and confirms
 * delivery only. The final ack reports the processing outcome.
 * <p>
 * The decorator extracts the {@code pubSrv} from the original event's
 * {@link Envelope} metadata and passes it as {@code originalService} in ack
 * events. This enables the publisher-side {@link AckHandler} to filter acks by
 * service identity without querying the database.
 * <p>
 * Lifecycle ack events ({@link LifecycleAckEvent}) are passed through without
 * decoration to prevent infinite loops.
 *
 * @author Vladimir Aleshkov
 * @since 1.2.0
 */
public final class EventLifecycleDispatcher implements EventDispatcher {

    private static final Logger log = LoggerFactory.getLogger(EventLifecycleDispatcher.class);

    private static final String PUBLISHER_SERVICE_KEY = "pubSrv";

    /**
     * Maximum number of causes included in an error chain message. Bounds the
     * work and the log size for pathological or cyclic exception graphs. The
     * value matches {@code ResolvedRetryPolicy}: chains deeper than this are
     * rare, and a smaller limit truncated the root cause that operators need.
     */
    static final int MAX_CAUSE_DEPTH = 64;

    private final EventDispatcher origin;
    private final EventPublisher ackPublisher;
    private final LifecycleResolver lifecycleResolver;
    private final AckBatchingEventPublisher ackBatcher;

    /**
     * Creates a new EventLifecycleDispatcher with the standard lifecycle resolver.
     *
     * @param origin       the dispatcher to delegate to
     * @param ackPublisher the publisher for sending acknowledgment events
     */
    public EventLifecycleDispatcher(EventDispatcher origin, EventPublisher ackPublisher) {
        this(origin, ackPublisher, LifecycleResolver.standard());
    }

    /**
     * Creates a new EventLifecycleDispatcher with a custom lifecycle resolver.
     *
     * @param origin            the dispatcher to delegate to
     * @param ackPublisher      the publisher for sending acknowledgment events
     * @param lifecycleResolver the lifecycle resolver strategy (must not be null)
     */
    public EventLifecycleDispatcher(EventDispatcher origin, EventPublisher ackPublisher,
                                     LifecycleResolver lifecycleResolver) {
        this(origin, ackPublisher, lifecycleResolver, null);
    }

    private EventLifecycleDispatcher(EventDispatcher origin, EventPublisher ackPublisher,
                                     LifecycleResolver lifecycleResolver,
                                     AckBatchingEventPublisher ackBatcher) {
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
        this.ackPublisher = Objects.requireNonNull(ackPublisher, "ackPublisher must not be null");
        this.lifecycleResolver = Objects.requireNonNull(lifecycleResolver, "lifecycleResolver must not be null");
        this.ackBatcher = ackBatcher;
    }

    /**
     * Creates a dispatcher that publishes internal acknowledgments in batches.
     * <p>
     * Internal acks are grouped into {@link AckBatchEvent}s to keep them from
     * competing with business events for the local-queue capacity. Acks routed to
     * external transports are still published individually.
     *
     * @param origin            the dispatcher to delegate to
     * @param ackPublisher      the publisher for sending acknowledgment events
     * @param lifecycleResolver the lifecycle resolver strategy (must not be null)
     * @return a batching lifecycle dispatcher
     * @since 2.0.0
     */
    public static EventLifecycleDispatcher withAckBatching(EventDispatcher origin,
                                                           EventPublisher ackPublisher,
                                                           LifecycleResolver lifecycleResolver) {
        AckBatchingEventPublisher batcher = new AckBatchingEventPublisher(
                Objects.requireNonNull(ackPublisher, "ackPublisher must not be null"));
        return new EventLifecycleDispatcher(origin, batcher, lifecycleResolver, batcher);
    }

    @Override
    public CompletableFuture<HandlerResults> dispatch(Event event) {
        return dispatch(event, DispatchOrigin.INTERNAL);
    }

    @Override
    public CompletableFuture<HandlerResults> dispatch(Event event, DispatchOrigin dispatchOrigin) {
        // Prevent infinite loop — don't publish acks for ack events
        if (event instanceof LifecycleAckEvent) {
            log.trace("Passing through lifecycle ack event without wrapping: {}", event);
            return origin.dispatch(event, dispatchOrigin);
        }
        String originalService = extractOriginalService(event);
        RetryContext retryContext = resolveRetryContext(event);
        publishAcceptedAck(event, originalService, retryContext);
        return origin.dispatch(event, dispatchOrigin)
                .whenComplete((results, error) ->
                        publishLifecycleAck(event, originalService, retryContext, results, error));
    }

    @Override
    public long maxProcessingMs(Event event) {
        return origin.maxProcessingMs(event);
    }

    private void publishAcceptedAck(Event event, String originalService, RetryContext retryContext) {
        if (shouldSkipLifecycleAck(event)) {
            return;
        }
        UUID eventId = ((TraceableEvent) event).eventId();
        try {
            AcceptedAck accepted = new AcceptedAck(
                    UUID.randomUUID(),
                    eventId,
                    event.type().getName(),
                    originalService,
                    deliveryAttempt(retryContext),
                    origin.maxProcessingMs(event),
                    event.channels(),
                    Instant.now()
            );
            observeAckPublish("AcceptedAck", eventId, ackPublisher.publish(accepted));
            log.debug("Published AcceptedAck for event: {} ({})", eventId, event.type().getSimpleName());
        } catch (Exception e) {
            log.error("Failed to publish AcceptedAck for {}", eventId, e);
        }
    }

    private void publishLifecycleAck(Event event, String originalService, RetryContext retryContext,
                                     HandlerResults results, Throwable error) {
        if (shouldSkipLifecycleAck(event)) {
            return;
        }
        if (error != null) {
            publishFailedAck(event, originalService, retryContext, buildErrorChain(error),
                    List.of(), error.getClass().getName(), true, 0L, null);
            return;
        }
        if (results != null && results.isDuplicate()) {
            // A duplicate result is only produced once the original in-flight
            // delivery has completed successfully: IdempotentEventDispatcher
            // returns duplicateView(previous), which maps an all-success outcome
            // to HandlerResults.duplicate(). So the work is already done and the
            // event is logically HANDLED.
            //
            // For a retry re-publication the duplicate must still be acked. The
            // scheduler loop around a retried event only ends when the retry row
            // is closed, which happens on a final ack; publishing nothing left the
            // re-published copy silent, the ack timeout fired, the attempt budget
            // burned and the event dead-lettered even though it had been handled.
            // A plain (non-retry) duplicate keeps the old behaviour: the original
            // delivery owns the final ack.
            if (retryContext.explicit()) {
                publishSuccessAck(event, originalService, retryContext);
                return;
            }
            log.debug("Skipping lifecycle ack for duplicate event: {}",
                    ((TraceableEvent) event).eventId());
            return;
        }
        if (results != null && results.isEmpty()) {
            publishNoHandlerAck(event, originalService, retryContext);
            return;
        }
        if (hasHandlerFailures(results)) {
            Throwable cause = results.getFirstError().orElse(null);
            publishFailedAck(event, originalService, retryContext, buildErrorChain(cause),
                    results.getFailedHandlerNames(),
                    cause != null ? cause.getClass().getName() : null,
                    results.hasRetryableFailure(),
                    results.getMaxRetryAfterMs(),
                    results.getRetryPolicyName());
            return;
        }
        publishSuccessAck(event, originalService, retryContext);
    }

    private boolean shouldSkipLifecycleAck(Event event) {
        return !(event instanceof TraceableEvent)
                || lifecycleResolver.resolve(event) != EventLifecycle.MANAGED;
    }

    private boolean hasHandlerFailures(HandlerResults results) {
        return results != null && !results.isEmpty() && !results.isAllSuccess();
    }

    /**
     * Builds a condensed exception chain message from outermost to root cause.
     * <p>
     * Format: {@code [{ExceptionClass}] message → [{ExceptionClass}] message → [{RootClass}] root message}
     *
     * @param error the throwable to build chain from, may be null
     * @return formatted chain message, never null
     */
    static String buildErrorChain(Throwable error) {
        if (error == null) {
            return "Handler execution failed";
        }
        StringBuilder sb = new StringBuilder();
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = error;
        int depth = 0;
        while (current != null && depth < MAX_CAUSE_DEPTH) {
            if (!seen.add(current)) {
                appendSeparator(sb).append("[cycle detected: ")
                        .append(current.getClass().getSimpleName()).append("]");
                return sb.toString();
            }
            appendSeparator(sb);
            appendCause(sb, current);
            current = current.getCause();
            depth++;
        }
        if (current != null) {
            // Do not lose the root cause: a deeply wrapped exception usually
            // carries the actionable message, so jump to it after the ellipse.
            appendSeparator(sb).append("…");
            appendSeparator(sb);
            appendCause(sb, findRoot(current, seen));
        }
        return sb.toString();
    }

    /**
     * Walks to the end of the cause chain without revisiting an already rendered
     * cause, so a cyclic or extremely deep chain cannot loop forever.
     *
     * @param start the first cause after the rendered prefix
     * @param seen  causes already rendered (mutated to include the walked tail)
     * @return the root cause, or the last reachable cause before a cycle/link
     */
    private static Throwable findRoot(Throwable start, Set<Throwable> seen) {
        Throwable root = start;
        for (int i = 0; i < MAX_CAUSE_DEPTH && root.getCause() != null && root.getCause() != root; i++) {
            Throwable next = root.getCause();
            if (!seen.add(next)) {
                return root;
            }
            root = next;
        }
        return root;
    }

    private static void appendCause(StringBuilder sb, Throwable cause) {
        String msg = cause.getMessage();
        if (msg != null) {
            sb.append("[").append(cause.getClass().getSimpleName()).append("] ").append(msg);
        } else {
            sb.append(cause.getClass().getSimpleName());
        }
    }

    private static StringBuilder appendSeparator(StringBuilder sb) {
        if (!sb.isEmpty()) {
            sb.append(" → ");
        }
        return sb;
    }

    private void publishSuccessAck(Event event, String originalService, RetryContext retryContext) {
        UUID eventId = ((TraceableEvent) event).eventId();
        try {
            SuccessAck handled = new SuccessAck(
                    UUID.randomUUID(),
                    eventId,
                    event.type().getName(),
                    originalService,
                    event.channels(),
                    extractProcessId(event),
                    Instant.now(),
                    retryContext.retryKind(),
                    retryContext.attempt()
            );
            observeAckPublish("SuccessAck", eventId, ackPublisher.publish(handled));
            log.debug("Published SuccessAck for event: {} ({})", eventId, event.type().getSimpleName());
        } catch (Exception e) {
            log.error("Failed to publish SuccessAck for {}", eventId, e);
        }
    }

    /**
     * Observes the asynchronous result of an acknowledgment publication.
     * <p>
     * Acks are fire-and-forget: a full local queue or a transport failure returned
     * as an all-failure result would otherwise disappear without any diagnostic.
     * This logs the concrete first failure so a lost {@code SuccessAck} that leaves
     * an event {@code ACCEPTED} can be traced back to its cause.
     *
     * @param ackType ack event type for the diagnostic
     * @param eventId original event identifier
     * @param future  publication future, may be null from a misbehaving publisher
     */
    private void observeAckPublish(String ackType, UUID eventId,
                                   CompletableFuture<SendResults> future) {
        if (future == null) {
            log.error("Failed to publish {} for event {}: publisher returned a null future",
                    ackType, eventId);
            return;
        }
        future.whenComplete((results, error) -> {
            if (error != null) {
                log.error("Failed to publish {} for event {}: {}", ackType, eventId,
                        error.getMessage(), error);
                return;
            }
            if (results == null || results.isAllFailure()) {
                log.error("Failed to publish {} for event {}: {}", ackType, eventId,
                        describeAckFailure(results));
            }
        });
    }

    private static String describeAckFailure(SendResults results) {
        if (results == null) {
            return "publisher returned a null result";
        }
        return results.getFirstFailure()
                .map(failure -> results.getSummary() + ": "
                        + failure.destination() + ": " + failure.errorDetails())
                .orElseGet(results::getSummary);
    }

    private void publishFailedAck(Event event, String originalService, RetryContext retryContext,
                                  String errorMessage, List<String> failedHandlers, String errorType,
                                  boolean retryable, long retryAfterMs, String policyName) {
        UUID eventId = ((TraceableEvent) event).eventId();
        try {
            FailureAck failed = new FailureAck(
                    UUID.randomUUID(),
                    eventId,
                    event.type().getName(),
                    originalService,
                    errorMessage,
                    event.channels(),
                    extractProcessId(event),
                    Instant.now(),
                    retryContext.retryKind(),
                    retryContext.attempt(),
                    retryable,
                    failedHandlers,
                    errorType,
                    retryAfterMs,
                    policyName
            );
            observeAckPublish("FailureAck", eventId, ackPublisher.publish(failed));
            String eventName = event.type().getSimpleName();
            log.warn("Published FailureAck for event: {} ({}) — {}", eventId, eventName, errorMessage);
        } catch (Exception e) {
            log.error("Failed to publish FailureAck for {}", eventId, e);
        }
    }

    private void publishNoHandlerAck(Event event, String originalService, RetryContext retryContext) {
        UUID eventId = ((TraceableEvent) event).eventId();
        try {
            NoHandlerAck noHandler = new NoHandlerAck(
                    UUID.randomUUID(),
                    eventId,
                    event.type().getName(),
                    originalService,
                    deliveryAttempt(retryContext),
                    event.channels(),
                    Instant.now()
            );
            observeAckPublish("NoHandlerAck", eventId, ackPublisher.publish(noHandler));
            log.warn("Published NoHandlerAck for event: {} ({})", eventId, event.type().getSimpleName());
        } catch (Exception e) {
            log.error("Failed to publish NoHandlerAck for {}", eventId, e);
        }
    }

    private RetryContext resolveRetryContext(Event event) {
        if (!(event instanceof Envelope<?> envelope)) {
            return RetryContext.DEFAULT;
        }
        RetryKind retryKind = parseRetryKind(envelope.metadata().get(RetryMetadata.RETRY_KIND));
        int attempt = parseAttempt(envelope.metadata().get(RetryMetadata.ATTEMPT));
        boolean explicit = StringUtils.isNotBlank(envelope.metadata().get(RetryMetadata.RETRY_KIND))
                || StringUtils.isNotBlank(envelope.metadata().get(RetryMetadata.ATTEMPT));
        return new RetryContext(retryKind, attempt, explicit);
    }

    private RetryKind parseRetryKind(String value) {
        if (StringUtils.isBlank(value)) {
            return RetryKind.PROCESSING;
        }
        try {
            return RetryKind.valueOf(value);
        } catch (IllegalArgumentException e) {
            log.warn("Ignoring unknown retryKind metadata value '{}', defaulting to PROCESSING", value);
            return RetryKind.PROCESSING;
        }
    }

    private int parseAttempt(String value) {
        if (StringUtils.isBlank(value)) {
            return 1;
        }
        try {
            int attempt = Integer.parseInt(value);
            if (attempt > RetryMetadata.MAX_ATTEMPT) {
                log.warn("Ignoring out-of-range attempt metadata value '{}', clamping to {}",
                        value, RetryMetadata.MAX_ATTEMPT);
                return RetryMetadata.MAX_ATTEMPT;
            }
            return Math.max(attempt, 1);
        } catch (NumberFormatException e) {
            log.warn("Ignoring invalid attempt metadata value '{}', defaulting to 1", value);
            return 1;
        }
    }

    /**
     * Resolves the delivery attempt from the retry context.
     * <p>
     * Delivery attempts are independent from processing attempts. A
     * {@code PROCESSING} context is a new delivery for an event that was
     * already accepted, so its delivery attempt is {@code 1}.
     *
     * @param retryContext the retry context of the current dispatch
     * @return the delivery attempt number
     */
    private static int deliveryAttempt(RetryContext retryContext) {
        return retryContext.retryKind() == RetryKind.DELIVERY ? retryContext.attempt() : 1;
    }

    /**
     * Extracts the process/correlation identity of the original event so acks can
     * be correlated with the saga/process they belong to.
     *
     * @param event the original event
     * @return the process id, or null when the event has none
     */
    private UUID extractProcessId(Event event) {
        return event instanceof TraceableEvent traceable ? traceable.processId() : null;
    }

    /**
     * Extracts the publisher service name from an event's Envelope metadata.
     *
     * @param event the event
     * @return the service name, or null if not present
     */
    private String extractOriginalService(Event event) {
        if (event instanceof Envelope<?> env) {
            Object value = env.metadata().get(PUBLISHER_SERVICE_KEY);
            if (value instanceof String s && StringUtils.isNotBlank(s)) {
                return s;
            }
        }
        return null;
    }

    @Override
    public void register(Object listener) {
        origin.register(listener);
    }

    @Override
    public boolean isRegistered(Object listener) {
        return origin.isRegistered(listener);
    }

    @Override
    public void start(AsyncEventConsumer dispatchConsumer) {
        origin.start(dispatchConsumer);
    }

    @Override
    public void stop() {
        if (ackBatcher != null) {
            ackBatcher.close();
        }
        origin.stop();
    }

    /**
     * Retry context extracted from the envelope metadata.
     *
     * @param retryKind the retry kind to echo into lifecycle acks
     * @param attempt   the attempt number to echo into lifecycle acks
     * @param explicit  whether the envelope actually carried retry metadata, i.e.
     *                  this dispatch is a scheduled re-publication rather than an
     *                  original delivery. {@link RetryContext#DEFAULT} is the
     *                  implicit value used when the metadata is absent.
     */
    private record RetryContext(RetryKind retryKind, int attempt, boolean explicit) {
        private static final RetryContext DEFAULT = new RetryContext(RetryKind.PROCESSING, 1, false);
    }
}
