package io.github.vovten.eventflow.transport.incoming;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.transport.AsyncEventConsumer;
import io.github.vovten.eventflow.transport.InTransport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.util.concurrent.BlockingDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Local-queue dispatcher transport for receiving internal events.
 * <p>
 * This transport listens to a bounded {@link BlockingDeque} and delivers events
 * to the registered consumer. It provides backpressure support by rejecting events
 * when the queue is full.
 * <p>
 * <b>When to use:</b>
 * <ul>
 *   <li>In-application event communication</li>
 *   <li>Asynchronous processing within a single JVM</li>
 *   <li>Lightweight event queuing without external dependencies</li>
 * </ul>
 * <p>
 * <b>Configuration example:</b>
 * <pre>{@code
 * BlockingDeque<Event> queue = new LinkedBlockingDeque<>(1000);
 * DispatcherTransport transport = new LocalQueueDispatcherTransport(queue);
 * transport.start(event -> dispatcher.dispatch(event));
 * }</pre>
 *
 * @author Vladimir Aleshkov
 * @since 1.0.0
 */
public class LocalQueueInTransport implements InTransport {

    private static final Logger log = LoggerFactory.getLogger(LocalQueueInTransport.class);

    private final BlockingDeque<Event> eventQueue;
    private final ExecutorService executorService;
    private final int consumerCount;
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * Create local-queue transport with existing queue and a virtual-thread executor.
     * <p>
     * The number of consumer loops can be tuned with the system property
     * {@code event-flow.local-queue.consumers} (default {@code 1}).
     *
     * @param eventQueue        the event queue to listen to
     */
    public LocalQueueInTransport(BlockingDeque<Event> eventQueue) {
        this(eventQueue,
                Executors.newVirtualThreadPerTaskExecutor(),
                Integer.getInteger("event-flow.local-queue.consumers", 1));
    }

    /**
     * Create local-queue transport with existing queue and executor service.
     *
     * @param eventQueue        the event queue to listen to
     * @param executorService   executor service for running the consumer loop
     */
    public LocalQueueInTransport(BlockingDeque<Event> eventQueue, ExecutorService executorService) {
        this(eventQueue, executorService, 1);
    }

    /**
     * Create local-queue transport with existing queue, executor service and consumer count.
     *
     * @param eventQueue        the event queue to listen to
     * @param executorService   executor service for running the consumer loops
     * @param consumerCount     number of concurrent consumer loops (at least 1)
     */
    public LocalQueueInTransport(BlockingDeque<Event> eventQueue, ExecutorService executorService,
                                 int consumerCount) {
        this.eventQueue = eventQueue;
        this.executorService = executorService;
        this.consumerCount = Math.max(1, consumerCount);
    }

    @Override
    public String name() {
        return "local-queue";
    }

    @Override
    public void start(AsyncEventConsumer eventConsumer) {
        if (running.compareAndSet(false, true)) {
            for (int i = 0; i < consumerCount; i++) {
                executorService.execute(() -> consumeLoop(eventConsumer));
            }
            log.debug("LocalQueueDispatcherTransport started with {} consumer(s)", consumerCount);
        } else {
            log.warn("LocalQueueDispatcherTransport is already running");
        }
    }

    @Override
    public void stop() {
        if (running.compareAndSet(true, false)) {
            log.info("LocalQueueDispatcherTransport stopped");
            if (executorService != null && !executorService.isShutdown()) {
                executorService.shutdownNow();
            }
        }
    }

    private void consumeLoop(AsyncEventConsumer eventConsumer) {
        try {
            while (running.get() && !Thread.currentThread().isInterrupted()) {
                try {
                    Event event = eventQueue.take();
                    tryDeliver(event, eventConsumer);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.debug("LocalQueueDispatcherTransport consumer loop interrupted");
                    break;
                } catch (Exception e) {
                    if (running.get()) {
                        log.error("Error consuming event from queue", e);
                    }
                }
            }
        } catch (Exception e) {
            if (running.get()) {
                log.error("LocalQueueDispatcherTransport loop error", e);
            }
        }
    }

    private void tryDeliver(Event event, AsyncEventConsumer eventConsumer) {
        try {
            MDC.put("deliveredFrom", name());
            CompletableFuture<?> processing = eventConsumer.accept(event);
            if (processing != null) {
                processing.whenComplete((result, error) -> {
                    if (error != null) {
                        log.error("Event processing failed after local-queue delivery: {}", event, error);
                    }
                });
            }
            log.debug("Event delivered from local-queue: {}", event.type().getSimpleName());
        } catch (Exception e) {
            log.error("Error delivering event from local-queue: {}", event, e);
        } finally {
            MDC.remove("deliveredFrom");
        }
    }
}
