package io.github.vovten.eventflow.event;

import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.LifecycleResolver;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Event metadata resolver")
class EventMetadataResolverTest {

    // -------------------------------------------------------
    // Resolution parity
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(
            lifecycle = EventLifecycle.MANAGED,
            channels = {ExternalEventChannel.class, BroadcastEventChannel.class})
    static class AnnotatedPayload {
    }

    static class InterfacePayload implements Event {
        @Override
        public Class<?> type() {
            return InterfacePayload.class;
        }

        @Override
        public EventLifecycle lifecycle() {
            return EventLifecycle.NONE;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(BroadcastEventChannel.class);
        }
    }

    static class BarePayload {
    }

    @Nested
    @DisplayName("resolution")
    class Resolution {

        @Test
        @DisplayName("annotation wins over interface for lifecycle")
        void annotationWinsForLifecycle() {
            assertThat(EventMetadataResolver.resolveLifecycle(new AnnotatedPayload()))
                    .isEqualTo(EventLifecycle.MANAGED);
        }

        @Test
        @DisplayName("interface lifecycle is used when there is no annotation")
        void interfaceLifecycle() {
            assertThat(EventMetadataResolver.resolveLifecycle(new InterfacePayload()))
                    .isEqualTo(EventLifecycle.NONE);
        }

        @Test
        @DisplayName("bare payload falls back to PERSISTED")
        void barePayloadPersisted() {
            assertThat(EventMetadataResolver.resolveLifecycle(new BarePayload()))
                    .isEqualTo(EventLifecycle.PERSISTED);
        }

        @Test
        @DisplayName("channels come from the annotation")
        void channelsFromAnnotation() {
            assertThat(EventMetadataResolver.resolveChannels(new AnnotatedPayload()))
                    .containsExactly(ExternalEventChannel.class, BroadcastEventChannel.class);
        }

        @Test
        @DisplayName("channels come from the interface")
        void channelsFromInterface() {
            assertThat(EventMetadataResolver.resolveChannels(new InterfacePayload()))
                    .containsExactly(BroadcastEventChannel.class);
        }

        @Test
        @DisplayName("bare payload defaults to internal channel")
        void channelsDefaultToInternal() {
            assertThat(EventMetadataResolver.resolveChannels(new BarePayload()))
                    .containsExactly(InternalEventChannel.class);
        }

        @Test
        @DisplayName("explicit channels override everything")
        void explicitChannelsWin() {
            assertThat(EventMetadataResolver.resolveChannels(
                    new AnnotatedPayload(), List.of(InternalEventChannel.class)))
                    .containsExactly(InternalEventChannel.class);
        }

        @Test
        @DisplayName("Envelope and LifecycleResolver agree for the same payload")
        void envelopeAndResolverAgree() {
            AnnotatedPayload payload = new AnnotatedPayload();
            Envelope<AnnotatedPayload> envelope = Envelope.of(payload);

            assertThat(envelope.lifecycle())
                    .isEqualTo(LifecycleResolver.standard().resolve(envelope))
                    .isEqualTo(EventMetadataResolver.resolveLifecycle(payload));
            assertThat(envelope.channels())
                    .isEqualTo(EventMetadataResolver.resolveChannels(payload));
        }
    }

    // -------------------------------------------------------
    // Conflict detection
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(
            lifecycle = EventLifecycle.NONE,
            channels = {InternalEventChannel.class})
    static class AmbiguousEvent implements Event {
        @Override
        public Class<?> type() {
            return AmbiguousEvent.class;
        }

        @Override
        public EventLifecycle lifecycle() {
            return EventLifecycle.MANAGED;
        }
    }

    @Nested
    @DisplayName("conflict detection")
    class Conflict {

        @Test
        @DisplayName("hasConflict flags classes using both styles")
        void flagsAmbiguous() {
            assertThat(EventMetadataResolver.hasConflict(AmbiguousEvent.class)).isTrue();
            assertThat(EventMetadataResolver.hasConflict(AnnotatedPayload.class)).isFalse();
            assertThat(EventMetadataResolver.hasConflict(InterfacePayload.class)).isFalse();
            assertThat(EventMetadataResolver.hasConflict(null)).isFalse();
        }

        @Test
        @DisplayName("describeConflict explains which declaration wins")
        void describesConflict() {
            String description = EventMetadataResolver.describeConflict(AmbiguousEvent.class);
            assertThat(description)
                    .contains(AmbiguousEvent.class.getName())
                    .contains("annotation wins")
                    .contains("NONE")
                    .contains("MANAGED");
        }

        @Test
        @DisplayName("describeConflict returns null when there is no conflict")
        void nullWithoutConflict() {
            assertThat(EventMetadataResolver.describeConflict(BarePayload.class)).isNull();
        }
    }

    // -------------------------------------------------------
    // Type-level resolution (startup validation)
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(
            channels = {ExternalEventChannel.class})
    record AnnotatedRecord(String value) {
    }

    @io.github.vovten.eventflow.event.annotation.Event(
            channels = {BroadcastEventChannel.class})
    static class AnnotatedNoArglessEvent implements Event {
        AnnotatedNoArglessEvent(String value) {
        }

        @Override
        public Class<?> type() {
            return AnnotatedNoArglessEvent.class;
        }
    }

    static class NoArglessEvent implements Event {
        NoArglessEvent(String value) {
        }

        @Override
        public Class<?> type() {
            return NoArglessEvent.class;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(InternalEventChannel.class);
        }
    }

    abstract static class AbstractEvent implements Event {
        @Override
        public Class<?> type() {
            return AbstractEvent.class;
        }
    }

    interface MarkerEvent extends Event {
    }

    @Nested
    @DisplayName("type-level resolution")
    class TypeLevelResolution {

        @Test
        @DisplayName("record with @Event resolves channels without instantiation")
        void recordWithAnnotationResolves() {
            assertThat(EventMetadataResolver.resolveChannelsForType(AnnotatedRecord.class).orElseThrow())
                    .containsExactly(ExternalEventChannel.class);
        }

        @Test
        @DisplayName("@Event annotation wins for non-instantiable Event implementors")
        void annotationWinsForNoArglessImplementor() {
            assertThat(EventMetadataResolver.resolveChannelsForType(AnnotatedNoArglessEvent.class).orElseThrow())
                    .containsExactly(BroadcastEventChannel.class);
        }

        @Test
        @DisplayName("instantiable Event implementor resolves channels from the interface")
        void instantiableImplementorResolves() {
            assertThat(EventMetadataResolver.resolveChannelsForType(InstantiableTestEvent.class).orElseThrow())
                    .containsExactly(BroadcastEventChannel.class);
        }

        @Test
        @DisplayName("Event implementor without a no-arg constructor is unreadable")
        void noArglessImplementorIsUnreadable() {
            assertThat(EventMetadataResolver.resolveChannelsForType(NoArglessEvent.class)).isEmpty();
        }

        @Test
        @DisplayName("abstract class, interface and Event.class itself are unreadable")
        void abstractAndInterfaceAreUnreadable() {
            assertThat(EventMetadataResolver.resolveChannelsForType(AbstractEvent.class)).isEmpty();
            assertThat(EventMetadataResolver.resolveChannelsForType(MarkerEvent.class)).isEmpty();
            assertThat(EventMetadataResolver.resolveChannelsForType(Event.class)).isEmpty();
        }

        @Test
        @DisplayName("bare payload defaults to the internal channel without instantiation")
        void barePayloadDefaultsToInternal() {
            assertThat(EventMetadataResolver.resolveChannelsForType(BarePayload.class).orElseThrow())
                    .containsExactly(InternalEventChannel.class);
        }

        @Test
        @DisplayName("null type is unreadable")
        void nullTypeIsUnreadable() {
            assertThat(EventMetadataResolver.resolveChannelsForType(null)).isEmpty();
        }
    }
}
