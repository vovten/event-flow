package io.github.vovten.eventflow.lifecycle.ack;

import io.github.vovten.eventflow.channel.EventChannel;
import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.publisher.EventPublisher;
import io.github.vovten.eventflow.transport.SendResults;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Publishes lifecycle acknowledgments in batches.
 * <p>
 * Every acknowledgment is still tracked by its own future: the future completes
 * when the batch that contains it is published. Under load the consumer loop
 * drains whatever is already queued, so hundreds of acknowledgments travel as
 * one queue entry; at low load a single acknowledgment is flushed immediately
 * and semantics are unchanged.
 * <p>
 * Acknowledgments are grouped by their source channels, so internal acks are
 * batched for the local queue and external acks are batched for Kafka. Non-ack
 * events are delegated to the origin one by one.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public final class AckBatchingEventPublisher implements EventPublisher, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AckBatchingEventPublisher.class);

    /**
     * Default upper bound for one batch.
     */
    public static final int DEFAULT_MAX_BATCH_SIZE = 100;

    private static final long POLL_TIMEOUT_MS = 50L;

    private final EventPublisher origin;
    private final int maxBatchSize;
    private final BlockingQueue<PendingAck> queue = new LinkedBlockingQueue<>();
    private final Thread worker;
    private volatile boolean running = true;

    /**
     * Creates a batcher with the default batch size.
     *
     * @param origin publisher that delivers the produced batch events
     */
    public AckBatchingEventPublisher(EventPublisher origin) {
        this(origin, DEFAULT_MAX_BATCH_SIZE);
    }

    /**
     * Creates a batcher with an explicit batch size.
     *
     * @param origin       publisher that delivers the produced batch events
     * @param maxBatchSize maximum number of acknowledgments per batch (positive)
     */
    public AckBatchingEventPublisher(EventPublisher origin, int maxBatchSize) {
        if (maxBatchSize <= 0) {
            throw new IllegalArgumentException("maxBatchSize must be positive");
        }
        this.origin = Objects.requireNonNull(origin, "origin must not be null");
        this.maxBatchSize = maxBatchSize;
        this.worker = Thread.ofVirtual()
                .name("event-flow-ack-batcher")
                .start(this::drainLoop);
    }

    @Override
    public CompletableFuture<SendResults> publish(Event event) {
        Objects.requireNonNull(event, "event must not be null");
        if (!isBatchable(event)) {
            return origin.publish(event);
        }
        CompletableFuture<SendResults> result = new CompletableFuture<>();
        queue.add(new PendingAck((LifecycleAckEvent) event, result));
        return result;
    }

    /**
     * Stops the worker and flushes every queued acknowledgment.
     */
    @Override
    public void close() {
        running = false;
        worker.interrupt();
        flushRemaining();
        try {
            worker.join(1_000L);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean isBatchable(Event event) {
        return event instanceof LifecycleAckEvent && !(event instanceof AckBatchEvent);
    }

    private void drainLoop() {
        while (running || !queue.isEmpty()) {
            PendingAck first;
            try {
                first = queue.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (first == null) {
                continue;
            }
            List<PendingAck> batch = new ArrayList<>(maxBatchSize);
            batch.add(first);
            queue.drainTo(batch, maxBatchSize - 1);
            publishBatch(batch);
        }
    }

    private void publishBatch(List<PendingAck> batch) {
        Map<List<Class<? extends EventChannel>>, List<PendingAck>> groups = batch.stream()
                .collect(Collectors.groupingBy(pending -> pending.ack().channels()));
        groups.forEach(this::publishGroup);
    }

    private void publishGroup(List<Class<? extends EventChannel>> channels,
                              List<PendingAck> group) {
        List<LifecycleAckEvent> acks = group.stream().map(PendingAck::ack).toList();
        CompletableFuture<SendResults> result;
        try {
            result = origin.publish(new AckBatchEvent(acks, channels));
        } catch (RuntimeException e) {
            log.error("Failed to publish a batch of {} ack events", acks.size(), e);
            group.forEach(pending -> pending.result().completeExceptionally(e));
            return;
        }
        result.whenComplete((results, error) -> {
            if (error == null) {
                group.forEach(pending -> pending.result().complete(results));
            } else {
                group.forEach(pending -> pending.result().completeExceptionally(error));
            }
        });
    }

    private void flushRemaining() {
        List<PendingAck> rest = new ArrayList<>();
        queue.drainTo(rest);
        for (int from = 0; from < rest.size(); from += maxBatchSize) {
            int to = Math.min(from + maxBatchSize, rest.size());
            publishBatch(rest.subList(from, to));
        }
    }

    private record PendingAck(LifecycleAckEvent ack, CompletableFuture<SendResults> result) {
    }
}
