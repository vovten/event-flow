package io.github.vovten.eventflowstrict;

import io.github.vovten.eventflow.autoconfig.EventFlowProperties;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.support.TestPropertySourceUtils;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies that unknown event-flow configuration properties fail at startup.
 * <p>
 * Lives outside the {@code io.github.vovten.eventflow} component-scan root so
 * the test configuration is not picked up by integration-test application
 * scanning.
 */
@DisplayName("Strict EventFlow configuration binding")
class StrictConfigurationBindingTest {

    @Test
    @DisplayName("DEF-21: Should reject an unknown configuration property")
    void shouldRejectUnknownConfigurationProperty() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "event-flow.enabled=true",
                    "event-flow.publisher.retry.max-atempts=5");

            context.register(PropertiesConfig.class);

            assertThatThrownBy(context::refresh)
                    .rootCause()
                    .hasMessageContaining("max-atempts");
        }
    }

    @Configuration
    @EnableConfigurationProperties(EventFlowProperties.class)
    static class PropertiesConfig {
    }
}
