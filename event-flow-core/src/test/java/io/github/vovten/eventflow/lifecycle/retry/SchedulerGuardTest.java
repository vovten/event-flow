package io.github.vovten.eventflow.lifecycle.retry;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("SchedulerGuard Tests")
class SchedulerGuardTest {

    @Test
    @DisplayName("Should continue with the next cycle after a runtime failure")
    void continuesAfterRuntimeFailure() {
        AtomicInteger runs = new AtomicInteger();
        Runnable guarded = SchedulerGuard.guard("test-scheduler", () -> {
            if (runs.incrementAndGet() == 1) {
                throw new IllegalStateException("boom");
            }
        });

        assertThatCode(guarded::run).doesNotThrowAnyException();
        guarded.run();

        assertThat(runs).hasValue(2);
    }

    @Test
    @DisplayName("Should continue with the next cycle after a non-fatal error")
    void continuesAfterNonFatalError() {
        AtomicInteger runs = new AtomicInteger();
        Runnable guarded = SchedulerGuard.guard("test-scheduler", () -> {
            if (runs.incrementAndGet() == 1) {
                throw new AssertionError("boom");
            }
        });

        assertThatCode(guarded::run).doesNotThrowAnyException();
        guarded.run();

        assertThat(runs).hasValue(2);
    }

    @Test
    @DisplayName("Should rethrow a virtual machine error")
    void rethrowsVirtualMachineError() {
        Runnable guarded = SchedulerGuard.guard("test-scheduler", () -> {
            throw new FatalError();
        });

        assertThatThrownBy(guarded::run).isInstanceOf(FatalError.class);
    }

    @Test
    @DisplayName("Should rethrow thread death")
    void rethrowsThreadDeath() {
        Runnable guarded = SchedulerGuard.guard("test-scheduler", () -> {
            throw new ThreadDeath();
        });

        assertThatThrownBy(guarded::run).isInstanceOf(ThreadDeath.class);
    }

    private static final class FatalError extends VirtualMachineError {

        private FatalError() {
            super("fatal");
        }
    }
}
