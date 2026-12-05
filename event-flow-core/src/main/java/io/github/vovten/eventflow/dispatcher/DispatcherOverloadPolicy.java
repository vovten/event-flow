package io.github.vovten.eventflow.dispatcher;

/**
 * Overload policy applied when the dispatcher's concurrency limit is exhausted
 * on a transport-initiated dispatch.
 * <ul>
 *   <li>{@link #BLOCK} (default) — the calling (poll) thread waits for a permit.
 *       Real backpressure to the event source, zero event loss. Recommended for
 *       LocalQueue transports.</li>
 *   <li>{@link #REJECT} — non-blocking: {@code tryAcquire}; a rejected dispatch
 *       completes immediately with an {@code OVERLOAD} failure. The durable
 *       handoff requires lifecycle tracking enabled <b>and</b> a managed-lifecycle
 *       event ({@code @Event(lifecycle = MANAGED)}) — only managed events produce
 *       the failure acks that create durable retry rows; other events fall back to
 *       the transport failure policy (Kafka: re-delivered after restart; LocalQueue:
 *       lost for that handler). The poll loop is never blocked — recommended for
 *       Kafka transports where a stalled poll risks {@code max.poll.interval.ms}
 *       and a rebalance.</li>
 * </ul>
 * The policy applies only to the transport entry point
 * ({@code dispatch(event, DispatchOrigin.TRANSPORT)}); framework-internal
 * re-publications and retry attempts always acquire the permit inside the
 * submitted task regardless of the policy.
 *
 * @author Vladimir Aleshkov
 * @since 2.0.0
 */
public enum DispatcherOverloadPolicy {

    BLOCK,
    REJECT;

    private static final String CONFIG_BLOCK = "block";
    private static final String CONFIG_REJECT = "reject";

    /**
     * Parses the {@code event-flow.dispatcher.thread-pool.overload-policy} value.
     *
     * @param value configured value ({@code block} or {@code reject});
     *              null/blank is treated as {@code block}
     * @return the parsed policy
     * @throws IllegalArgumentException on an unknown value
     */
    public static DispatcherOverloadPolicy fromConfig(String value) {
        if (value == null || value.isBlank() || CONFIG_BLOCK.equalsIgnoreCase(value)) {
            return BLOCK;
        }
        if (CONFIG_REJECT.equalsIgnoreCase(value)) {
            return REJECT;
        }
        throw new IllegalArgumentException(
                "Unknown overload policy '" + value + "'; allowed values: block, reject");
    }
}
