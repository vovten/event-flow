package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.channel.InternalEventChannel;
import io.github.vovten.eventflow.lifecycle.EventLifecycle;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.lifecycle.store.EventStatus;
import io.github.vovten.eventflow.lifecycle.store.InMemoryEventStore;
import io.github.vovten.eventflow.test.TestEvent;
import io.github.vovten.eventflow.transport.OutTransport;
import io.github.vovten.eventflow.transport.SendResult;
import io.github.vovten.eventflow.transport.SendResults;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("EventPublisherBuilder outbox decoration Tests")
class EventPublisherBuilderOutboxTest {

    private InMemoryEventStore store;
    private AtomicBoolean sendCalled;

    @BeforeEach
    void setUp() {
        store = new InMemoryEventStore();
        sendCalled = new AtomicBoolean(false);
    }

    private EventChannel channel() {
        OutTransport transport = new OutTransport() {
            @Override
            public String name() {
                return "test-transport";
            }

            @Override
            public CompletableFuture<SendResult> send(io.github.vovten.eventflow.event.Event event) {
                sendCalled.set(true);
                return CompletableFuture.completedFuture(SendResult.success("test-destination"));
            }
        };
        return new InternalEventChannel(transport);
    }

    @Test
    @DisplayName("Without outbox calls the chain keeps its plain lifecycle behavior")
    void plainChainWithoutOutboxCalls() {
        EventPublisher publisher = EventPublisherBuilder.create(channel())
                .lifecycleAware(store)
                .build();

        assertThat(publisher)
                .isInstanceOf(EventLifecyclePublisher.class)
                .isNotInstanceOf(PersistOnlyEventPublisher.class)
                .isNotInstanceOf(OutboxTransactionalEventPublisher.class);
    }

    @Test
    @DisplayName("outboxMode(POLLING) wraps the lifecycle chain in the persist-only publisher")
    void pollingModeWrapsPersistOnly() {
        EventPublisher publisher = EventPublisherBuilder.create(channel())
                .lifecycleAware(store)
                .outboxMode(OutboxMode.POLLING)
                .build();

        assertThat(publisher).isInstanceOf(PersistOnlyEventPublisher.class);

        publisher.publish(TestEvent.create("polling")).join();

        assertThat(sendCalled)
                .as("PERSISTED events dispatch immediately even in POLLING mode")
                .isTrue();
    }

    @Test
    @DisplayName("transactional(support) implies IMMEDIATE: MANAGED dispatch waits for commit")
    void transactionalImpliesImmediateAndDefersUntilCommit() {
        FakeTransactionSupport support = new FakeTransactionSupport();
        support.beginTransaction();
        EventPublisher publisher = EventPublisherBuilder.create(channel())
                .lifecycleAware(store)
                .transactional(support)
                .build();

        assertThat(publisher).isInstanceOf(OutboxTransactionalEventPublisher.class);

        CompletableFuture<SendResults> future = publisher.publish(new ManagedAnnotatedEvent());

        assertThat(sendCalled)
                .as("MANAGED dispatch must wait for the commit")
                .isFalse();
        assertThat(store.findByStatuses(List.of(EventStatus.NEW), Instant.now().plusSeconds(1), 10))
                .as("Phase A persisted the intent inside the active transaction")
                .hasSize(1);

        support.fireAfterCommit();
        future.join();

        assertThat(sendCalled).isTrue();
    }

    @Test
    @DisplayName("An explicit outboxMode wins over the implied IMMEDIATE of transactional(support)")
    void explicitModeWinsOverImpliedImmediate() {
        EventPublisher publisher = EventPublisherBuilder.create(channel())
                .lifecycleAware(store)
                .transactional(new FakeTransactionSupport())
                .outboxMode(OutboxMode.POLLING)
                .build();

        assertThat(publisher).isInstanceOf(PersistOnlyEventPublisher.class);
    }

    @Test
    @DisplayName("outboxDeferredExecutor bounds the IMMEDIATE after-commit dispatch")
    void customDeferredExecutorUsedForImmediateDispatch() {
        AtomicBoolean executorUsed = new AtomicBoolean(false);
        Executor deferredExecutor = task -> {
            executorUsed.set(true);
            task.run();
        };
        FakeTransactionSupport support = new FakeTransactionSupport();
        support.beginTransaction();
        EventPublisher publisher = EventPublisherBuilder.create(channel())
                .lifecycleAware(store)
                .transactional(support)
                .outboxDeferredExecutor(deferredExecutor)
                .build();

        CompletableFuture<SendResults> future = publisher.publish(new ManagedAnnotatedEvent());

        assertThat(sendCalled)
                .as("MANAGED dispatch must wait for the commit")
                .isFalse();

        support.fireAfterCommit();
        future.join();

        assertThat(executorUsed)
                .as("After-commit dispatch must use the caller-supplied executor")
                .isTrue();
        assertThat(sendCalled).isTrue();
    }

    @Test
    @DisplayName("IMMEDIATE without TransactionSupport fails fast at build time")
    void immediateWithoutSupportFailsFast() {
        assertThatThrownBy(() -> EventPublisherBuilder.create(channel())
                .lifecycleAware(store)
                .outboxMode(OutboxMode.IMMEDIATE)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("IMMEDIATE requires");
    }

    @Test
    @DisplayName("Any outbox mode without lifecycle configuration fails fast at build time")
    void outboxWithoutLifecycleFailsFast() {
        assertThatThrownBy(() -> EventPublisherBuilder.create(channel())
                .outboxMode(OutboxMode.POLLING)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requires lifecycle-aware");
    }

    // -------------------------------------------------------
    // Inner fixtures
    // -------------------------------------------------------

    @io.github.vovten.eventflow.event.annotation.Event(lifecycle = EventLifecycle.MANAGED)
    static class ManagedAnnotatedEvent {
    }
}