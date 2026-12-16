package io.github.vovten.eventflow.logging;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.logging.EventLogUtils.Outcome;
import org.slf4j.Logger;

import java.util.concurrent.CompletableFuture;

/**
 * Shared skeleton for the structured-logging decorators.
 * <p>
 * The publishing and the dispatching decorator differ only in the wrapper interface they
 * implement, in the shape of the result they log, and in the JSON fields describing that
 * result. Everything else — configuration handling, the excluded-event shortcut, the
 * emit-or-suppress decision, and the guarantee that a logging failure never disturbs the
 * caller's future — is identical and lives here.
 * <p>
 * Subclasses stay in their own packages and implement their own wrapper interface; this
 * class only depends on {@code event} and {@code logging}, so a subclass in any layer can
 * extend it without introducing a cycle.
 *
 * @param <R> the result type produced by the wrapped operation
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public abstract class AbstractLoggingDecorator<R> {

    /**
     * The validated configuration of this decorator.
     */
    protected final LoggingConfig config;

    /**
     * Create a decorator around the given configuration.
     *
     * @param config the validated configuration, must not be {@code null}
     */
    protected AbstractLoggingDecorator(LoggingConfig config) {
        this.config = config;
    }

    /**
     * Write the result fields that open the {@code event} object.
     * <p>
     * Both decorators start the object with the outcome status, so this hook runs before
     * the event identity fields.
     *
     * @param jb     builder positioned inside the {@code event} object
     * @param result the operation result, may be {@code null} when an error occurred
     * @param error  the failure, or {@code null} on success
     */
    protected abstract void appendStatus(JsonBuilder jb, R result, Throwable error);

    /**
     * Write the result details that follow the event metadata.
     * <p>
     * This is where the decorators differ most: the publisher lists destinations, the
     * dispatcher lists handlers.
     *
     * @param jb     builder positioned inside the {@code event} object
     * @param event  the handled event
     * @param result the operation result, may be {@code null} when an error occurred
     */
    protected abstract void appendDetails(JsonBuilder jb, Event event, R result);

    /**
     * Write any result fields that must come after the error information.
     * <p>
     * Default is empty; the dispatcher uses it for the processing duration.
     *
     * @param jb      builder positioned inside the {@code event} object
     * @param result  the operation result, may be {@code null} when an error occurred
     * @param context the caller-side logging context
     */
    protected void appendTrailing(JsonBuilder jb, R result, LogEventContext context) {
        // nothing by default
    }

    /**
     * The logger the entries are emitted through.
     * <p>
     * Kept abstract because each subclass must report itself as the logging source, so the
     * per-class logger cannot be created here.
     *
     * @return the subclass logger
     */
    protected abstract Logger logger();

    /**
     * Classify the result into the shared outcome vocabulary.
     *
     * @param result the operation result, may be {@code null} when an error occurred
     * @param error  the failure, or {@code null} on success
     * @return the classified outcome
     */
    protected abstract Outcome outcomeOf(R result, Throwable error);

    /**
     * Describe a logging failure on stderr.
     * <p>
     * Kept abstract so that each subclass names the operation it failed to log; the
     * behaviour — write to stderr, never to SLF4J, never throw — is fixed.
     *
     * @param e the failure raised while logging
     */
    protected abstract void reportLoggingFailure(RuntimeException e);

    /**
     * Attach the completion callback that logs the finished operation.
     * <p>
     * Call this from the subclass wrapper method after the excluded-event shortcut.
     *
     * @param future  the future returned by the wrapped operation
     * @param event   the handled event
     * @param context the caller-side logging context
     * @return a future that completes like {@code future}, after the entry is logged
     */
    protected CompletableFuture<R> logOnCompletion(CompletableFuture<R> future, Event event,
                                                  LogEventContext context) {
        return future.whenComplete((result, error) -> logSafely(event, result, error, context));
    }

    /**
     * Log the completed operation without letting a logging failure affect the caller's
     * future.
     * <p>
     * This runs inside a {@link CompletableFuture#whenComplete} callback, where a thrown
     * exception would complete the returned future exceptionally and turn a successful
     * operation into a failure. Logging is observability only, so any error raised while
     * building or emitting the entry is caught and reported on stderr instead.
     *
     * @param event   the handled event
     * @param result  the operation result, may be {@code null} when an error occurred
     * @param error   the failure, or {@code null} on success
     * @param context the caller-side logging context
     */
    protected void logSafely(Event event, R result, Throwable error, LogEventContext context) {
        try {
            logEvent(event, result, error, context);
        } catch (RuntimeException e) {
            reportLoggingFailure(e);
        }
    }

    /**
     * Decide whether to emit and do so.
     *
     * @param event   the handled event
     * @param result  the operation result, may be {@code null} when an error occurred
     * @param error   the failure, or {@code null} on success
     * @param context the caller-side logging context
     */
    protected void logEvent(Event event, R result, Throwable error, LogEventContext context) {
        LogLevel level = config.defineLogLevel(event, outcomeOf(result, error));
        if (level == null || !level.isEnabled(logger())) {
            return;
        }
        level.emit(logger(), buildLogEntry(event, result, error, context));
    }

    /**
     * Assemble the JSON envelope around the subclass-specific result fields.
     *
     * @param event   the handled event
     * @param result  the operation result, may be {@code null} when an error occurred
     * @param error   the failure, or {@code null} on success
     * @param context the caller-side logging context
     * @return the rendered JSON entry
     */
    protected String buildLogEntry(Event event, R result, Throwable error, LogEventContext context) {
        JsonBuilder jb = new JsonBuilder(256 + config.maxPayloadLength());
        jb.beginObject();
        jb.beginObject("event");
        appendStatus(jb, result, error);
        jb.appendString("eventId", EventLogUtils.extractEventId(event));
        jb.appendString("payload", EventLogUtils.extractPayloadString(event, config.maxPayloadLength()));
        EventLogUtils.appendEnvelopeMetadata(jb, event);
        appendDetails(jb, event, result);
        EventLogUtils.appendErrorInfo(jb, error);
        appendTrailing(jb, result, context);
        jb.endObject();
        EventLogUtils.appendRootContext(jb, context);
        jb.endObject();
        return jb.build();
    }
}
