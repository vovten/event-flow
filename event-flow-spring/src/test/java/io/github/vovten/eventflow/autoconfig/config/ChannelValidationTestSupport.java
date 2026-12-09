package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.EventHandler;
import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Shared fixtures for channel-validation tests: channel builder, registry stub
 * and event-type fixtures.
 */
final class ChannelValidationTestSupport {

    private ChannelValidationTestSupport() {
    }

    /**
     * Builds a channel instance of the requested type with a no-op transport.
     * Channels require transports, so reflection alone is not enough.
     *
     * @param type channel class to instantiate
     * @return channel instance
     */
    static EventChannel channel(Class<? extends EventChannel> type) {
        try {
            return type.getDeclaredConstructor(List.class).newInstance(List.of(noopTransport()));
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("cannot build " + type.getSimpleName(), e);
        }
    }

    private static OutTransport noopTransport() {
        return new OutTransport() {
            @Override
            public String name() {
                return "noop";
            }

            @Override
            public CompletableFuture<SendResult> send(Event event) {
                return CompletableFuture.completedFuture(SendResult.success("noop"));
            }
        };
    }

    /**
     * Minimal registry stub exposing a fixed set of known event types.
     */
    static class StubRegistry implements EventHandlerRegistry {

        private final Set<Class<?>> known;

        StubRegistry(Class<?>... types) {
            this.known = Set.of(types);
        }

        @Override
        public List<EventHandler> getHandlers(Event event) {
            return List.of();
        }

        @Override
        public void register(Object eventHandler) {
        }

        @Override
        public boolean unregister(Object eventHandler) {
            return false;
        }

        @Override
        public boolean isRegistered(Object eventHandler) {
            return false;
        }

        @Override
        public void merge(EventHandlerRegistry registry) {
        }

        @Override
        public int handlerCount() {
            return known.size();
        }

        @Override
        public Set<Class<?>> knownEventTypes() {
            return known;
        }

        @Override
        public String name() {
            return "stub-registry";
        }
    }

    /**
     * Event type declaring the external channel via {@code @Event}; read
     * reflectively without instantiation, so no public constructor is needed.
     */
    @io.github.vovten.eventflow.event.annotation.Event(channels = {ExternalEventChannel.class})
    static class AnnotatedExternalEvent {
    }

    /**
     * Event type implementing {@link Event} without a public no-arg constructor:
     * its channels are unreadable for startup validation and must be skipped.
     */
    static class NoArglessEvent implements Event {
        NoArglessEvent(String value) {
        }

        @Override
        public Class<?> type() {
            return NoArglessEvent.class;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(BroadcastEventChannel.class);
        }
    }
}