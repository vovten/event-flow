package io.github.vovten.eventflow.publisher;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.vovten.eventflow.TestEvent;
import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.publisher.transaction.TransactionSupport;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link SpringEventPublisherBuilder} decorator placement.
 *
 * @since 2.0.0
 */
@DisplayName("SpringEventPublisherBuilder Tests")
class SpringEventPublisherBuilderTest {

    @Test
    @DisplayName("POLLING mode logs dispatches through the app-facing chain")
    void pollingModeLogsDispatchOnAppChain() {
        Logger logger = (Logger) LoggerFactory.getLogger(LoggingEventPublisher.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            AtomicBoolean sent = new AtomicBoolean(false);
            OutTransport transport = new OutTransport() {
                @Override
                public String name() {
                    return "test-transport";
                }

                @Override
                public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                    sent.set(true);
                    return CompletableFuture.completedFuture(SendResult.success("test-destination"));
                }
            };
            EventChannel channel = new InternalEventChannel(transport);
            EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                    .lifecycleAware(new InMemoryEventStore())
                    .service("test-service")
                    .loggable(500)
                    .outboxMode(OutboxMode.POLLING)
                    .build();

            assertThat(publisher).isInstanceOf(PersistOnlyEventPublisher.class);

            // TestEvent is PERSISTED by default: polling dispatches it immediately,
            // and that dispatch must pass through the logging decorator.
            publisher.publish(TestEvent.create("polling-logged")).join();

            assertThat(sent).as("the PERSISTED dispatch must reach the transport").isTrue();
            assertThat(appender.list)
                    .as("POLLING dispatch must be logged through the app-facing chain")
                    .isNotEmpty();
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    @DisplayName("Spring builder rejects the core transactional(TransactionSupport) API")
    void springBuilderRejectsCoreTransactionalApi() {
        SpringEventPublisherBuilder builder = SpringEventPublisherBuilder.create();

        // The core API would fill core builder state and double-wrap the chain:
        // the Spring override must fail fast instead.
        assertThatThrownBy(() -> builder.transactional(TransactionSupport.none()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("event-flow.publisher");
    }

    @Test
    @DisplayName("Spring builder rejects the core outboxDeferredExecutor API")
    void springBuilderRejectsCoreOutboxDeferredExecutorApi() {
        SpringEventPublisherBuilder builder = SpringEventPublisherBuilder.create();

        // The core field would stay unread by Spring decoration: fail fast
        // instead of silently ignoring the executor.
        assertThatThrownBy(() -> builder.outboxDeferredExecutor(task -> { }))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("dbTaskExecutor");
    }

    @Test
    @DisplayName("Wires the publish-failure listener into the lifecycle chain")
    void wiresPublishFailureListenerIntoLifecycleChain() {
        AtomicBoolean sent = new AtomicBoolean(false);
        OutTransport failingTransport = new OutTransport() {
            @Override
            public String name() {
                return "failing";
            }

            @Override
            public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                sent.set(true);
                return CompletableFuture.completedFuture(
                        SendResult.failure("failing", new IllegalStateException("down"), "down"));
            }
        };
        EventChannel channel = new InternalEventChannel(failingTransport);
        List<PublishFailure> failures = new ArrayList<>();
        EventPublisher publisher = SpringEventPublisherBuilder.create(channel)
                .lifecycleAware(new InMemoryEventStore())
                .service("test-service")
                .publishFailureListener(failures::add)
                .build();

        publisher.publish(TestEvent.create("failing")).join();

        assertThat(sent).isTrue();
        assertThat(failures)
                .as("The builder-wired listener must receive the failed attempt")
                .hasSize(1);
        assertThat(failures.get(0).lifecycle()).isEqualTo(EventLifecycle.PERSISTED);
        assertThat(failures.get(0).service()).isEqualTo("test-service");
    }
}