package io.github.vovten.eventflow.registry;

import io.github.vovten.eventflow.support.AbstractTestEvent;
import io.github.vovten.eventflow.event.Envelope;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.EventHandler;
import io.github.vovten.eventflow.EventListener;
import io.github.vovten.eventflow.registry.EventListenerRegistry.MethodInvokingEventHandler;
import io.github.vovten.eventflow.retry.policy.ListenerRetryPolicyResolver;
import io.github.vovten.eventflow.retry.policy.ResolvedRetryPolicy;
import io.github.vovten.eventflow.retry.policy.RetryPolicy;
import io.github.vovten.eventflow.retry.policy.RetryPolicyRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationContext;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for SpringEventListenerRegistry.
 * @since 1.0.0
 */
@DisplayName("SpringEventListenerRegistry Tests")
class SpringEventListenerRegistryTest {

    private ApplicationContext applicationContext;

    @BeforeEach
    void setUp() {
        applicationContext = mock(ApplicationContext.class);
        when(applicationContext.getBeanDefinitionNames()).thenReturn(new String[]{});
    }

    @Test
    @DisplayName("Should throw exception for null context")
    void shouldThrowExceptionForNullContext() {
        assertThrows(IllegalArgumentException.class, () ->
                new SpringEventListenerRegistry(null, "com.example"));
    }

    @Test
    @DisplayName("Should throw exception for null scan package")
    void shouldThrowExceptionForNullScanPackage() {
        assertThrows(IllegalStateException.class, () ->
                new SpringEventListenerRegistry(applicationContext, null));
    }

    @Test
    @DisplayName("Should throw exception for empty scan package")
    void shouldThrowExceptionForEmptyScanPackage() {
        assertThrows(IllegalStateException.class, () ->
                new SpringEventListenerRegistry(applicationContext, ""));
    }

    @Test
    @DisplayName("Should throw exception for invalid scan package")
    void shouldThrowExceptionForInvalidScanPackage() {
        assertThrows(IllegalArgumentException.class, () ->
                new SpringEventListenerRegistry(applicationContext, "invalid-package"));
    }

    @Test
    @DisplayName("Should create registry with valid parameters")
    void shouldCreateRegistryWithValidParameters() {
        assertDoesNotThrow(() ->
                new SpringEventListenerRegistry(applicationContext, "com.example"));
    }

    @Test
    @DisplayName("Should register annotated method")
    void shouldRegisterAnnotatedMethod() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        TestAnnotatedListener listener = new TestAnnotatedListener();

        registry.register(listener);

        assertEquals(1, registry.handlerCount());
        assertTrue(registry.isRegistered(listener));
    }

    @Test
    @DisplayName("Should register multiple annotated methods")
    void shouldRegisterMultipleAnnotatedMethods() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        MultiMethodListener listener = new MultiMethodListener();

        registry.register(listener);

        assertEquals(2, registry.handlerCount());
    }

    @Test
    @DisplayName("Should ignore methods without annotation")
    void shouldIgnoreMethodsWithoutAnnotation() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        NoAnnotationListener listener = new NoAnnotationListener();

        registry.register(listener);

        assertEquals(0, registry.handlerCount());
    }

    @Test
    @DisplayName("Should throw exception for invalid method signature")
    void shouldThrowExceptionForInvalidMethodSignature() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        InvalidSignatureListener listener = new InvalidSignatureListener();

        assertThrows(InvalidEventListenerMethodSignatureException.class, () -> registry.register(listener));
    }

    @Test
    @DisplayName("Should return handlers for event type")
    void shouldReturnHandlersForEventType() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        TestAnnotatedListener listener = new TestAnnotatedListener();
        registry.register(listener);

        List<EventHandler> handlers = registry.getHandlers(new TestEvent());
        assertEquals(1, handlers.size());
    }

    @Test
    @DisplayName("Should register listener with annotation value for domain event type")
    void shouldRegisterListenerWithAnnotationValueForEvent() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        EnvelopeWithAnnotationListener listener = new EnvelopeWithAnnotationListener();

        registry.register(listener);

        assertEquals(1, registry.handlerCount());
    }

    @Test
    @DisplayName("Should find handler by payload type when annotated with domain event")
    void shouldFindHandlerByPayloadTypeWhenAnnotatedWithEvent() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        EnvelopeWithAnnotationListener listener = new EnvelopeWithAnnotationListener();
        registry.register(listener);

        Envelope<DomainOrderEvent> envelope =
                Envelope.of(new DomainOrderEvent("order-123"));

        List<EventHandler> handlers = registry.getHandlers(envelope);
        assertEquals(1, handlers.size());
    }

    @Test
    @DisplayName("Should infer the payload type from the Envelope generic signature")
    void shouldInferPayloadTypeFromEnvelopeGeneric() {
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(applicationContext, "com.example");
        EnvelopeInferredListener listener = new EnvelopeInferredListener();

        registry.register(listener);

        Envelope<DomainOrderEvent> envelope = Envelope.of(new DomainOrderEvent("order-123"));
        List<EventHandler> handlers = registry.getHandlers(envelope);

        assertEquals(1, handlers.size());
        handlers.forEach(handler -> handler.onEvent(envelope));
        assertEquals("order-123", listener.capturedEnvelope.payload().orderId());
    }

    @Test
    @DisplayName("Should resolve a Spring method-level named policy")
    void shouldResolveSpringMethodLevelPolicy() {
        RetryPolicyRegistry policyRegistry = new RetryPolicyRegistry();
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(
                applicationContext, "com.example",
                new ListenerRetryPolicyResolver(policyRegistry, ResolvedRetryPolicy.defaults()));

        registry.register(new SpringMethodPolicyListener());

        assertThat(policyRegistry.contains("spring-method")).isTrue();
        assertThat(handlerFor(registry, new TestEvent()).resolvedRetryPolicy().name())
                .isEqualTo("spring-method");
    }

    @Test
    @DisplayName("Should resolve a policy reference across beans with a two-phase scan")
    void shouldResolvePolicyReferenceAcrossBeans() {
        SpringReferenceListener listener = new SpringReferenceListener();
        SpringSharedPolicies policies = new SpringSharedPolicies();
        when(applicationContext.getBeanDefinitionNames())
                .thenReturn(new String[]{"listener", "policies"});
        when(applicationContext.getBean("listener")).thenReturn(listener);
        when(applicationContext.getBean("policies")).thenReturn(policies);

        RetryPolicyRegistry policyRegistry = new RetryPolicyRegistry();
        SpringEventListenerRegistry registry = new SpringEventListenerRegistry(
                applicationContext, "io.github.vovten.eventflow.registry",
                new ListenerRetryPolicyResolver(policyRegistry, ResolvedRetryPolicy.defaults()));

        registry.postConstructInitialize();

        assertThat(policyRegistry.contains("shared")).isTrue();
        assertThat(handlerFor(registry, new TestEvent()).resolvedRetryPolicy().name())
                .isEqualTo("shared");
    }

    private MethodInvokingEventHandler handlerFor(SpringEventListenerRegistry registry, Event event) {
        return registry.getHandlers(event).stream()
                .filter(MethodInvokingEventHandler.class::isInstance)
                .map(MethodInvokingEventHandler.class::cast)
                .findFirst()
                .orElseThrow();
    }

    static class TestEvent extends AbstractTestEvent {
        @Override
        public Class<? extends Event> type() {
            return TestEvent.class;
        }
    }

    static class TestAnnotatedListener {
        @EventListener
        public void handleTestEvent(TestEvent event) {
        }
    }

    static class MultiMethodListener {
        @EventListener
        public void handleTestEvent(TestEvent event) {
        }

        @EventListener
        public void handleSpecificEvent(SpecificEvent event) {
        }
    }

    static class NoAnnotationListener {
        public void handleEvent(TestEvent event) {
        }
    }

    static class InvalidSignatureListener {
        @EventListener
        public void handleEvent(TestEvent event, String secondParam) {
        }
    }

    static class SpecificEvent extends AbstractTestEvent {
        @Override
        public Class<? extends Event> type() {
            return SpecificEvent.class;
        }
    }

    static class DomainOrderEvent {
        private final String orderId;

        DomainOrderEvent(String orderId) {
            this.orderId = orderId;
        }

        String orderId() {
            return orderId;
        }
    }

    static class EnvelopeWithAnnotationListener {
        Envelope<DomainOrderEvent> capturedEnvelope;

        @EventListener(DomainOrderEvent.class)
        public void handleDomainOrderEvent(Envelope<DomainOrderEvent> event) {
            this.capturedEnvelope = event;
        }
    }

    static class EnvelopeInferredListener {
        Envelope<DomainOrderEvent> capturedEnvelope;

        @EventListener
        public void handleEnvelope(Envelope<DomainOrderEvent> event) {
            this.capturedEnvelope = event;
        }
    }

    static class SpringMethodPolicyListener {

        @EventListener(TestEvent.class)
        @RetryPolicy(name = "spring-method", totalRetries = 1, localMaxRetries = 0,
                initialDelay = "10ms", jitter = 0.0)
        public void handleTestEvent(TestEvent event) {
        }
    }

    @RetryPolicy(name = "shared", totalRetries = 2, localMaxRetries = 0,
            initialDelay = "10ms", jitter = 0.0)
    static class SpringSharedPolicies {
    }

    static class SpringReferenceListener {

        @EventListener(value = TestEvent.class, retryPolicy = "shared")
        public void handleTestEvent(TestEvent event) {
        }
    }
}
