package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties.ChannelValidation;
import io.github.vovten.eventflow.channel.BroadcastEventChannel;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.publisher.EventPublisherConfigException;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static io.github.vovten.eventflow.autoconfig.config.ChannelValidationTestSupport.AnnotatedExternalEvent;
import static io.github.vovten.eventflow.autoconfig.config.ChannelValidationTestSupport.NoArglessEvent;
import static io.github.vovten.eventflow.autoconfig.config.ChannelValidationTestSupport.StubRegistry;
import static io.github.vovten.eventflow.autoconfig.config.ChannelValidationTestSupport.channel;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("ChannelConfigurationValidator")
class ChannelConfigurationValidatorTest {

    @Test
    @DisplayName("passes when every declared channel is configured")
    void passesWhenChannelsConfigured() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AnnotatedInternalEvent.class), ChannelValidation.FAIL);

        assertThatCode(validator::afterSingletonsInstantiated).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("fails fast on a missing channel when fail mode is on")
    void failsOnMissingChannel() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AnnotatedExternalEvent.class), ChannelValidation.FAIL);

        assertThatThrownBy(validator::afterSingletonsInstantiated)
                .isInstanceOf(EventPublisherConfigException.class)
                .hasMessageContaining("AnnotatedExternalEvent")
                .hasMessageContaining("ExternalEventChannel")
                .hasMessageContaining("InternalEventChannel");
    }

    @Test
    @DisplayName("only warns on a missing channel in warn mode")
    void warnsOnMissingChannel() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AnnotatedExternalEvent.class), ChannelValidation.WARN);

        assertThatCode(validator::afterSingletonsInstantiated).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("off mode skips validation without even resolving the registry")
    void offModeSkipsValidationEntirely() {
        AtomicBoolean supplierInvoked = new AtomicBoolean(false);
        var validator = new ChannelConfigurationValidator(
                List.of(channel(InternalEventChannel.class)),
                () -> {
                    supplierInvoked.set(true);
                    return new StubRegistry(AnnotatedExternalEvent.class);
                },
                ChannelValidation.OFF);

        assertThatCode(validator::afterSingletonsInstantiated).doesNotThrowAnyException();
        assertThat(supplierInvoked).isFalse();
    }

    @Test
    @DisplayName("skips silently when the registry knows no event types")
    void skipsWithoutKnownTypes() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(), ChannelValidation.FAIL);

        assertThatCode(validator::afterSingletonsInstantiated).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("skips when no registry is available")
    void skipsWhenNoRegistryIsAvailable() {
        List<EventChannel> channels = List.of(channel(InternalEventChannel.class));

        assertThatCode(() -> new ChannelConfigurationValidator(channels, () -> null, ChannelValidation.FAIL)
                .afterSingletonsInstantiated()).doesNotThrowAnyException();
        assertThatCode(() -> new ChannelConfigurationValidator(channels, null, ChannelValidation.FAIL)
                .afterSingletonsInstantiated()).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("skips Event implementors without a public no-arg constructor instead of failing")
    void skipsUninstantiableEventImplementors() {
        var validator = validator(List.of(channel(BroadcastEventChannel.class)),
                new StubRegistry(NoArglessEvent.class), ChannelValidation.FAIL);

        assertThatCode(validator::afterSingletonsInstantiated).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("reads channels from the @Event annotation without instantiating the type")
    void readsChannelsFromAnnotationWithoutInstantiation() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AnnotatedNoArglessEvent.class), ChannelValidation.FAIL);

        assertThatThrownBy(validator::afterSingletonsInstantiated)
                .isInstanceOf(EventPublisherConfigException.class)
                .hasMessageContaining("AnnotatedNoArglessEvent")
                .hasMessageContaining("BroadcastEventChannel");
    }

    @Test
    @DisplayName("validates a record with @Event without instantiating it")
    void recordWithAnnotationIsValidatedWithoutInstantiation() {
        var configured = validator(List.of(channel(ExternalEventChannel.class)),
                new StubRegistry(AnnotatedRecordEvent.class), ChannelValidation.FAIL);
        assertThatCode(configured::afterSingletonsInstantiated).doesNotThrowAnyException();

        var missing = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AnnotatedRecordEvent.class), ChannelValidation.FAIL);
        assertThatThrownBy(missing::afterSingletonsInstantiated)
                .isInstanceOf(EventPublisherConfigException.class)
                .hasMessageContaining("AnnotatedRecordEvent")
                .hasMessageContaining("ExternalEventChannel");
    }

    @Test
    @DisplayName("skips interfaces, abstract classes and Event.class itself")
    void skipsInterfaceAbstractAndEventClass() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AbstractEvent.class, MarkerEvent.class, Event.class),
                ChannelValidation.FAIL);

        assertThatCode(validator::afterSingletonsInstantiated).doesNotThrowAnyException();
    }

    @Test
    @DisplayName("reports @Event plus Event-interface conflict even when channels match")
    void reportsAnnotationInterfaceConflict() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(ConflictEvent.class), ChannelValidation.FAIL);

        assertThatThrownBy(validator::afterSingletonsInstantiated)
                .isInstanceOf(EventPublisherConfigException.class)
                .hasMessageContaining("ConflictEvent")
                .hasMessageContaining("has both @Event annotation");
    }

    @Test
    @DisplayName("reports all problems at once, not just the first")
    void reportsEveryProblemAtOnce() {
        var validator = validator(List.of(channel(InternalEventChannel.class)),
                new StubRegistry(AnnotatedExternalEvent.class, AnnotatedNoArglessEvent.class),
                ChannelValidation.FAIL);

        assertThatThrownBy(validator::afterSingletonsInstantiated)
                .isInstanceOf(EventPublisherConfigException.class)
                .hasMessageContaining("AnnotatedExternalEvent")
                .hasMessageContaining("AnnotatedNoArglessEvent");
    }

    private static ChannelConfigurationValidator validator(List<EventChannel> channels,
                                                           EventHandlerRegistry registry,
                                                           ChannelValidation mode) {
        return new ChannelConfigurationValidator(channels, () -> registry, mode);
    }

    // -------------------------------------------------------
    // Inner fixtures
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(channels = {InternalEventChannel.class})
    static class AnnotatedInternalEvent {
    }

    @io.github.vovten.eventflow.event.annotation.Event(channels = {BroadcastEventChannel.class})
    static class AnnotatedNoArglessEvent {
        AnnotatedNoArglessEvent(String value) {
            // no no-arg constructor on purpose: the annotation must be read
            // without instantiating the type
        }
    }

    @io.github.vovten.eventflow.event.annotation.Event(channels = {ExternalEventChannel.class})
    record AnnotatedRecordEvent(String value) {
    }

    abstract static class AbstractEvent implements Event {
        @Override
        public Class<?> type() {
            return AbstractEvent.class;
        }
    }

    interface MarkerEvent extends Event {
    }

    @io.github.vovten.eventflow.event.annotation.Event(channels = {InternalEventChannel.class})
    static class ConflictEvent implements Event {
        @Override
        public Class<?> type() {
            return ConflictEvent.class;
        }

        @Override
        public EventLifecycle lifecycle() {
            return EventLifecycle.NONE;
        }

        @Override
        public List<Class<? extends EventChannel>> channels() {
            return List.of(InternalEventChannel.class);
        }
    }
}