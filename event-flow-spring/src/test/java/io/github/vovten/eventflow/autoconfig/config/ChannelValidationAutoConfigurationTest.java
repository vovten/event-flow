package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowAutoConfiguration;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.ExternalEventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.publisher.EventPublisherConfigException;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static io.github.vovten.eventflow.autoconfig.config.ChannelValidationTestSupport.AnnotatedExternalEvent;
import static io.github.vovten.eventflow.autoconfig.config.ChannelValidationTestSupport.channel;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Auto-configuration coverage for {@code event-flow.publisher.channel-validation}
 * across {@code off}/{@code warn}/{@code fail} modes and publisher-only setups.
 */
@DisplayName("Channel validation auto-configuration")
class ChannelValidationAutoConfigurationTest {

    private ApplicationContextRunner runnerWith(String... extraProperties) {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(EventFlowAutoConfiguration.class))
                .withPropertyValues(
                        "event-flow.enabled=true",
                        "event-flow.publisher.enabled=true",
                        "event-flow.dispatcher.listener-packages=io.github.vovten.eventflow.autoconfig.config");
        for (String property : extraProperties) {
            runner = runner.withPropertyValues(property);
        }
        return runner;
    }

    private ApplicationContextRunner withInternalChannel(ApplicationContextRunner runner) {
        return runner.withBean("channelInternal", EventChannel.class,
                () -> channel(InternalEventChannel.class));
    }

    private ApplicationContextRunner withStubRegistry(ApplicationContextRunner runner) {
        return runner.withBean("stubRegistry", EventHandlerRegistry.class,
                () -> new ChannelValidationTestSupport.StubRegistry(AnnotatedExternalEvent.class));
    }

    @Test
    @DisplayName("off mode creates the validator bean and starts without validating")
    void offModeStartsWithoutValidation() {
        withStubRegistry(withInternalChannel(
                runnerWith("event-flow.publisher.channel-validation=off")))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ChannelConfigurationValidator.class);
                });
    }

    @Test
    @DisplayName("warn mode (default) starts with a missing channel")
    void warnModeStartsWithMissingChannel() {
        withStubRegistry(withInternalChannel(runnerWith()))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(ChannelConfigurationValidator.class);
                });
    }

    @Test
    @DisplayName("fail mode aborts startup when a known event type misses a channel")
    void failModeAbortsOnMissingChannel() {
        withStubRegistry(withInternalChannel(
                runnerWith("event-flow.publisher.channel-validation=fail")))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .isInstanceOf(EventPublisherConfigException.class)
                            .hasMessageContaining("AnnotatedExternalEvent")
                            .hasMessageContaining("ExternalEventChannel");
                });
    }

    @Test
    @DisplayName("publisher setup without known event types starts even in fail mode")
    void emptyRegistrySkipsValidationInFailMode() {
        // No stub registry: the composite knows no event types, so validation skips.
        // The "no registry bean at all" path is covered by the unit-level
        // skipsWhenNoRegistryIsAvailable test.
        withInternalChannel(runnerWith("event-flow.publisher.channel-validation=fail"))
                .run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    @DisplayName("registry depending on other beans starts (lazy resolution)")
    void registryDependingOnOtherBeansStarts() {
        runnerWith("event-flow.publisher.channel-validation=fail")
                .withBean("channelInternal", EventChannel.class,
                        () -> channel(InternalEventChannel.class))
                .withBean("channelExternal", EventChannel.class,
                        () -> channel(ExternalEventChannel.class))
                .withUserConfiguration(DependentRegistryConfiguration.class)
                .run(context -> assertThat(context).hasNotFailed());
    }

    @Configuration(proxyBeanMethods = false)
    static class DependentRegistryConfiguration {

        /**
         * Registry stub that depends on the publisher bean: proves lazy registry
         * resolution in the validator (no force-initialization during bean creation).
         *
         * @param eventPublisher the publisher bean this registry depends on
         * @return stub registry with no known event types
         */
        @Bean("dependentStubRegistry")
        EventHandlerRegistry dependentStubRegistry(EventPublisher eventPublisher) {
            return new ChannelValidationTestSupport.StubRegistry();
        }
    }
}