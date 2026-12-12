package io.github.vovten.eventflow.publisher;

import io.github.vovten.eventflow.event.Event;
import io.github.vovten.eventflow.lifecycle.EventLifecyclePublisher;
import io.github.vovten.eventflow.transport.SendResults;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Application-facing publisher for {@link OutboxMode#POLLING}: persists durable
 * intent inside the business transaction and leaves delivery to the relay —
 * the watchdog and the delivery retry scheduler pick up committed {@code NEW}
 * rows and re-publish them through a dispatch-capable publisher.
 * <p>
 * Unlike {@link OutboxTransactionalEventPublisher}, no transaction callback is
 * required: publishing never waits for or observes commit, so the mode works
 * on any stack. The price is latency — delivery happens on the relay cadence,
 * not immediately after commit.
 * <p>
 * <b>The publish future completes BEFORE the business transaction commits.</b>
 * POLLING has no transaction callback, so the commit outcome is simply unknown
 * here: {@link SendResults#empty()} means "the persist phase ran" — not "the
 * transaction committed" and not "the event was delivered". Code that answers
 * a client based on this future (for example a 2xx response) answers before the
 * commit that makes the data durable; if the transaction rolls back afterwards,
 * the row disappears while the client was told it succeeded. This is the
 * inherent price of POLLING without a transaction adapter — use
 * {@link OutboxMode#IMMEDIATE} when commit-aware futures are required.
 * <p>
 * <b>Semantics per persist decision:</b>
 * <ul>
 *   <li>{@code MANAGED} — the row is persisted with status {@code NEW} and the
 *       future completes immediately with empty results: the persist phase ran,
 *       commit is not observed and delivery is not attempted. Delivery, retries
 *       and dead-lettering belong to the relay.</li>
 *   <li>{@code PERSISTED} — the row is persisted as {@code UNDEFINED} and the
 *       event is dispatched immediately: the relay only ever re-publishes
 *       tracked rows (stale {@code NEW}, {@code PUBLISHED}, {@code ACCEPTED})
 *       and never an {@code UNDEFINED} terminal row, so waiting would mean the
 *       event is never delivered. Fire-and-forget semantics are preserved;
 *       dispatch happens before commit, acceptable because {@code PERSISTED}
 *       events are not delivery-tracked.</li>
 *   <li>{@code PLAIN} (lifecycle {@code NONE} or lifecycle acks) — dispatched
 *       immediately, nothing persisted.</li>
 *   <li>{@code NO_DISPATCH} — completes empty without dispatching.</li>
 * </ul>
 * <p>
 * Persistence exceptions propagate to the caller: inside a business transaction
 * they must roll it back atomically, so this publisher does not swallow them
 * into a failed future.
 * <p>
 * <b>Wiring contract:</b> relay schedulers must NOT receive this publisher —
 * re-publishing stored events through it would re-persist instead of dispatch.
 * They need a dispatch-capable publisher (the lifecycle chain).
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public class PersistOnlyEventPublisher implements EventPublisher {

    private final EventLifecyclePublisher lifecyclePublisher;

    /**
     * Creates a persist-only publisher over the lifecycle chain.
     *
     * @param lifecyclePublisher lifecycle publisher providing the persist and
     *                           dispatch phases (must not be null)
     */
    public PersistOnlyEventPublisher(EventLifecyclePublisher lifecyclePublisher) {
        this.lifecyclePublisher =
                Objects.requireNonNull(lifecyclePublisher, "lifecyclePublisher must not be null");
    }

    @Override
    public CompletableFuture<SendResults> publish(Event event) {
        Objects.requireNonNull(event, "event must not be null");
        EventLifecyclePublisher.PersistDecision decision = lifecyclePublisher.persistPhase(event);
        if (decision.kind() == EventLifecyclePublisher.DispatchKind.MANAGED) {
            // The relay delivers committed NEW rows; the future reports that the
            // persist phase ran — neither commit nor delivery.
            return CompletableFuture.completedFuture(SendResults.empty());
        }
        // PLAIN/PERSISTED/NO_DISPATCH rows are not relay targets (no row,
        // UNDEFINED terminal, or nothing to do) — dispatch them now.
        return lifecyclePublisher.dispatchPhase(decision);
    }
}