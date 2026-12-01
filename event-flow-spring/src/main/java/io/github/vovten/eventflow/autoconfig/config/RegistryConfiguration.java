package io.github.vovten.eventflow.autoconfig.config;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import io.github.vovten.eventflow.registry.CompositeEventHandlerRegistry;
import io.github.vovten.eventflow.registry.EventHandlerRegistry;
import io.github.vovten.eventflow.registry.SpringEventListenerRegistry;
import io.github.vovten.eventflow.registry.SpringEventSubscriberRegistry;
import io.github.vovten.eventflow.retry.policy.ListenerRetryPolicyResolver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

import static java.util.stream.Collectors.joining;

/**
 * Auto-configuration for event listener registries.
 * <p>
 * Configures:
 * <ul>
 *   <li>{@link SpringEventListenerRegistry} - for @EventListener annotated beans</li>
 *   <li>{@link SpringEventSubscriberRegistry} - for interface-based subscribers</li>
 *   <li>{@link CompositeEventHandlerRegistry} - combines all registries</li>
 * </ul>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "event-flow", name = "enabled", havingValue = "true")
public class RegistryConfiguration {

    private static final Logger log = LoggerFactory.getLogger(RegistryConfiguration.class);

    private final EventFlowProperties properties;

    public RegistryConfiguration(EventFlowProperties properties) {
        this.properties = properties;
    }

    /**
     * Creates Spring-aware annotation-based listener registry.
     *
     * @param appContext    Spring application context
     * @param retryPolicies shared listener retry-policy resolver
     * @return annotation-based event listener registry
     * @throws IllegalStateException if listener-packages is not configured
     */
    @Bean
    @ConditionalOnMissingBean(name = "springEventListenerRegistry")
    public EventHandlerRegistry springEventListenerRegistry(ApplicationContext appContext,
                                                            ListenerRetryPolicyResolver retryPolicies) {
        String listenerPackage = properties.getDispatcher().getListenerPackages();
        if (listenerPackage == null || listenerPackage.isEmpty()) {
            throw new IllegalStateException("event-flow.dispatcher.listener-packages must be configured");
        }
        log.info("Creating SpringEventListenerRegistry with listener package: {}", listenerPackage);
        return new SpringEventListenerRegistry(appContext, listenerPackage, retryPolicies);
    }

    /**
     * Creates Spring-aware interface-based subscriber registry.
     *
     * @param appContext    Spring application context
     * @param retryPolicies shared listener retry-policy resolver
     * @return interface-based event subscriber registry
     */
    @Bean
    @ConditionalOnMissingBean(name = "springEventSubscriberRegistry")
    public EventHandlerRegistry springEventSubscriberRegistry(ApplicationContext appContext,
                                                              ListenerRetryPolicyResolver retryPolicies) {
        log.info("Creating SpringEventSubscriberRegistry");
        return new SpringEventSubscriberRegistry(appContext, retryPolicies);
    }

    /**
     * Creates composite listener registry from all available registries.
     *
     * @param registries list of event listener registries to combine
     * @return composite event listener registry
     */
    @Bean("eventHandlerRegistry")
    public EventHandlerRegistry eventHandlerRegistry(List<EventHandlerRegistry> registries) {
        String registryNames = registries.stream()
                .map(EventHandlerRegistry::name)
                .collect(joining(", "));
        log.info("Creating CompositeEventHandlerRegistry with {} registries: {}",
                registries.size(), registryNames);
        return new CompositeEventHandlerRegistry(registries);
    }
}
