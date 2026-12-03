package io.github.vovten.eventflow.lifecycle.retry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * Keeps a periodic scheduler task alive after a recoverable failure.
 * <p>
 * {@link java.util.concurrent.ScheduledExecutorService#scheduleWithFixedDelay}
 * cancels all subsequent executions when the task throws. A transient database
 * error would therefore stop a retry scheduler until the application restarts,
 * without even logging the cause. This guard converts recoverable failures into
 * an error log entry so the next cycle still runs.
 * <p>
 * Fatal JVM errors are never swallowed: {@link VirtualMachineError} and
 * {@link ThreadDeath} are rethrown to preserve the executor's fail-fast
 * behaviour.
 *
 * @author Vladimir Aleshkov
 * @since 1.4.0
 */
final class SchedulerGuard {

    private static final Logger log = LoggerFactory.getLogger(SchedulerGuard.class);

    private SchedulerGuard() {
    }

    /**
     * Wraps a periodic task so a recoverable failure does not cancel it.
     *
     * @param name the scheduler name used in the error log
     * @param task the periodic task
     * @return the guarded task
     */
    static Runnable guard(String name, Runnable task) {
        Objects.requireNonNull(name, "name must not be null");
        Objects.requireNonNull(task, "task must not be null");
        return () -> {
            try {
                task.run();
            } catch (VirtualMachineError | ThreadDeath fatal) {
                throw fatal;
            } catch (Error error) {
                log.error("{} cycle failed; the scheduler will continue", name, error);
            } catch (Exception error) {
                log.error("{} cycle failed; the scheduler will continue", name, error);
            }
        };
    }
}
