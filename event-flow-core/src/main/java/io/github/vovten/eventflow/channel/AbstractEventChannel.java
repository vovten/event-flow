package io.github.vovten.eventflow.channel;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Abstract base class for event channels providing common functionality.
 * <p>
 * This class implements the shared behavior across all channel types,
 * including transport management and event sending logic. Concrete channel
 * implementations should extend this class and provide their specific
 * channel name.
 * <p>
 * A transport that throws synchronously or returns a {@code null} future does
 * not break the channel contract: the failure is converted into a failed
 * {@link SendResult}, exactly like an asynchronous transport failure.
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public abstract class AbstractEventChannel implements EventChannel {

    private static final Logger log = LoggerFactory.getLogger(AbstractEventChannel.class);

    private final List<OutTransport> transports;

    /**
     * Creates an event channel with multiple transports.
     *
     * @param transports list of transports for this channel
     * @throws IllegalArgumentException if transports is null or empty
     */
    protected AbstractEventChannel(List<OutTransport> transports) {
        validateTransports(transports);
        this.transports = transports;
    }

    /**
     * Creates an event channel with a single transport.
     *
     * @param transport the transport for this channel
     * @throws IllegalArgumentException if transport is null
     */
    protected AbstractEventChannel(OutTransport transport) {
        validateTransport(transport);
        this.transports = List.of(transport);
    }

    @Override
    public List<OutTransport> transports() {
        return transports;
    }

    @Override
    public CompletableFuture<SendResults> send(Event event) {
        String eventName = event.type().getSimpleName();
        String channelName = name();

        List<CompletableFuture<SendResult>> futures = initiateSendToAllTransports(event);

        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .handle((ignored, throwable) ->
                        collectResultsFromAllTransports(futures, eventName, channelName)
                );
    }

    private void validateTransports(List<OutTransport> transports) {
        if (transports == null || transports.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format("Channel '%s' must have at least one transport", name())
            );
        }
    }

    private void validateTransport(OutTransport transport) {
        if (transport == null) {
            throw new IllegalArgumentException(
                    String.format("Channel '%s' transport must not be null", name())
            );
        }
    }

    private List<CompletableFuture<SendResult>> initiateSendToAllTransports(Event event) {
        return transports.stream()
                .map(transport -> sendSafely(transport, event))
                .toList();
    }

    /**
     * Invokes the transport without letting a contract violation escape
     * synchronously.
     * <p>
     * Only Kafka transports guarantee a non-throwing {@code send}; a third-party
     * {@link OutTransport} may throw before it can return a future. The channel
     * promises a future, so the throw is turned into a failed future and
     * reported through the regular failure path. A {@code null} future is
     * treated the same way.
     *
     * @param transport the transport to invoke
     * @param event     the event to send
     * @return the transport future, or a failed future on a synchronous throw
     */
    private CompletableFuture<SendResult> sendSafely(OutTransport transport, Event event) {
        try {
            CompletableFuture<SendResult> future = transport.send(event);
            if (future == null) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "Transport '" + transport.name() + "' returned a null future"));
            }
            return future;
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private SendResults collectResultsFromAllTransports(List<CompletableFuture<SendResult>> futures,
                                                        String eventName,
                                                        String channelName) {
        List<SendResult> results = new ArrayList<>();
        for (int i = 0; i < transports.size(); i++) {
            CompletableFuture<SendResult> future = futures.get(i);
            SendResult result = extractResultFromTransport(future, transports.get(i), eventName, channelName);
            results.add(result);
        }
        return SendResults.of(results);
    }

    private SendResult extractResultFromTransport(CompletableFuture<SendResult> future,
                                                  OutTransport transport,
                                                  String eventName,
                                                  String channelName) {
        try {
            return future.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            logSendFailure(channelName, eventName, transport, cause);
            return SendResult.failure(transport.name(), cause, cause.getMessage());
        }
    }

    private void logSendFailure(String channelName, String eventName, OutTransport transport, Throwable cause) {
        String msg = "Channel '{}': Failed to send event '{}' via transport '{}': {}";
        log.warn(msg, channelName, eventName, transport.name(), cause.getMessage(), cause);
    }
}