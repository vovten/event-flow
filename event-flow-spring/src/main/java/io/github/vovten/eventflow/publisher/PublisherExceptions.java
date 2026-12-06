package io.github.vovten.eventflow.publisher;

import java.util.concurrent.CompletionException;

/**
 * Shared exception conversion for the transactional publishers.
 */
final class PublisherExceptions {

    private PublisherExceptions() {
    }

    /**
     * Converts an asynchronous completion error into an {@link EventPublisherException},
     * unwrapping a {@link CompletionException} and preserving an existing publisher exception.
     *
     * @param message contextual message for a new exception
     * @param error   the completion error
     * @return the original {@link EventPublisherException} or a new one wrapping the cause
     */
    static EventPublisherException asPublisherException(String message, Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null
                ? error.getCause()
                : error;
        return cause instanceof EventPublisherException publisherException
                ? publisherException
                : new EventPublisherException(message, cause);
    }
}
