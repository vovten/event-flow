package io.github.vovten.eventflow.transport.incoming.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Commits offset frontiers to Kafka and reports which ones were confirmed.
 * <p>
 * A confirm-based contract lets the caller update its bookkeeping and prune the
 * pending buffer only after Kafka actually accepted the commit: a transient
 * failure keeps the same frontier recoverable and it is retried on the next loop
 * iteration.
 * <p>
 * Every commit is bounded by a timeout. Kafka's {@code default.api.timeout.ms}
 * (60 s) is close to {@code max.poll.interval.ms}, so a slow broker could block
 * the consume loop long enough to trigger a rebalance storm. A timed-out commit
 * is reported as unconfirmed and retried with the same frontier.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
public final class KafkaOffsetCommitter {

    /**
     * Default upper bound for a single commit. Kept well below the default
     * {@code max.poll.interval.ms} (5 min) so a slow broker cannot block the
     * consume loop long enough to trigger a rebalance.
     */
    public static final Duration DEFAULT_COMMIT_TIMEOUT = Duration.ofSeconds(5);

    private static final Logger log = LoggerFactory.getLogger(KafkaOffsetCommitter.class);

    private final Duration commitTimeout;

    /**
     * Creates a committer with the {@link #DEFAULT_COMMIT_TIMEOUT default} timeout.
     */
    public KafkaOffsetCommitter() {
        this(DEFAULT_COMMIT_TIMEOUT);
    }

    /**
     * Creates a committer with a bounded commit timeout.
     *
     * @param commitTimeout upper bound for a single commit; must be positive
     * @throws IllegalArgumentException if the timeout is null, zero or negative
     */
    public KafkaOffsetCommitter(Duration commitTimeout) {
        if (commitTimeout == null || commitTimeout.isNegative() || commitTimeout.isZero()) {
            throw new IllegalArgumentException("commitTimeout must be positive");
        }
        this.commitTimeout = commitTimeout;
    }

    /**
     * Commits the given frontiers, waiting no longer than the configured timeout.
     *
     * @param consumer  the Kafka consumer
     * @param frontiers  partition to offset (exclusive) to commit
     * @param retryHint explanation of what happens after a failed commit
     * @return the frontiers Kafka confirmed; empty when nothing was committed or
     *         the commit failed or timed out
     * @throws WakeupException if the consumer is woken up while committing
     */
    public Map<TopicPartition, Long> commit(Consumer<String, byte[]> consumer,
                                            Map<TopicPartition, Long> frontiers, String retryHint) {
        if (frontiers.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        frontiers.forEach((partition, offset) -> toCommit.put(partition, new OffsetAndMetadata(offset)));
        try {
            consumer.commitSync(toCommit, commitTimeout);
            if (log.isDebugEnabled()) {
                log.debug("Committed offsets: {}", toCommit);
            }
            return frontiers;
        } catch (WakeupException e) {
            throw e;
        } catch (Exception e) {
            // A timeout or any other commit failure leaves the frontier
            // unconfirmed: the caller keeps the pending buffer and retries it on
            // the next loop iteration.
            log.warn("Failed to commit offsets {} ({}): {}: {}",
                    toCommit.keySet(), retryHint, e.getClass().getSimpleName(), e.getMessage());
            return Map.of();
        }
    }
}
