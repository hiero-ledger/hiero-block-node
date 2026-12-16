// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.function.Supplier;
import org.hiero.metrics.core.MetricRegistry;
import org.hiero.metrics.core.MetricRegistrySnapshot;
import org.hiero.metrics.core.MetricsExporter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Verifies one method's node-wide gate: the ceiling, idempotent release, and the permit reaper.
class GlobalConcurrencyGateTest {
    private static final long NOW = 1_000_000_000L;
    private static final long SECOND = 1_000_000_000L;

    private ThrottleMetrics throttleMetrics;

    @BeforeEach
    void setUp() {
        throttleMetrics = new ThrottleMetrics(MetricRegistry.builder()
                .setMetricsExporter(new NoOpMetricsExporter())
                .build());
    }

    @Test
    @DisplayName("Calls are admitted up to the ceiling and rejected beyond it")
    void admitsUpToCeilingThenRejects() {
        final GlobalConcurrencyGate gate = gateWith(2, 0);

        assertTrue(gate.tryAdmit(NOW).admitted());
        assertTrue(gate.tryAdmit(NOW).admitted());
        final AdmissionResult rejected = gate.tryAdmit(NOW);

        assertFalse(rejected.admitted());
        assertEquals("node-wide concurrency limit reached for svc.method", rejected.rejectionReason());
    }

    @Test
    @DisplayName("Releasing a permit frees its slot for the next call")
    void releaseFreesSlot() {
        final GlobalConcurrencyGate gate = gateWith(1, 0);
        final AdmissionResult first = gate.tryAdmit(NOW);

        first.releasePermit().run();

        assertTrue(gate.tryAdmit(NOW).admitted());
    }

    @Test
    @DisplayName("Releasing the same permit twice frees only one slot")
    void releaseIsIdempotent() {
        final GlobalConcurrencyGate gate = gateWith(2, 0);
        final AdmissionResult first = gate.tryAdmit(NOW);
        gate.tryAdmit(NOW);

        first.releasePermit().run();
        first.releasePermit().run();

        assertEquals(1, gate.inFlight());
    }

    @Test
    @DisplayName("The reaper releases only permits held for at least the hold limit")
    void reapsOnlyPermitsPastHoldLimit() {
        final GlobalConcurrencyGate gate = gateWith(5, 10);
        gate.tryAdmit(NOW);
        gate.tryAdmit(NOW + 5 * SECOND);

        final int reaped = gate.reapExpiredPermits(NOW + 10 * SECOND);

        assertEquals(1, reaped);
        assertEquals(1, gate.inFlight());
    }

    @Test
    @DisplayName("A hold limit of 0 never reaps")
    void zeroHoldNeverReaps() {
        final GlobalConcurrencyGate gate = gateWith(5, 0);
        gate.tryAdmit(NOW);

        final int reaped = gate.reapExpiredPermits(NOW + 1_000_000 * SECOND);

        assertEquals(0, reaped);
        assertEquals(1, gate.inFlight());
    }

    @Test
    @DisplayName("A real completion after a reap does not release a second slot")
    void completionAfterReapIsNoOp() {
        final GlobalConcurrencyGate gate = gateWith(5, 10);
        final AdmissionResult reapedCall = gate.tryAdmit(NOW);
        gate.tryAdmit(NOW + 5 * SECOND);
        gate.reapExpiredPermits(NOW + 10 * SECOND);

        reapedCall.releasePermit().run();

        assertEquals(1, gate.inFlight());
    }

    @Test
    @DisplayName("A ceiling below 1 is refused")
    void ceilingBelowOneIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> new ConcurrencyLimit(0, 0));
    }

    @Test
    @DisplayName("A negative hold limit is refused")
    void negativeHoldIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> new ConcurrencyLimit(1, -1));
    }

    private GlobalConcurrencyGate gateWith(final int maxConcurrent, final int maxPermitHoldSeconds) {
        return new GlobalConcurrencyGate(
                new ConcurrencyLimit(maxConcurrent, maxPermitHoldSeconds), throttleMetrics, "svc", "method");
    }

    /// A no-op metrics exporter so tests don't need a real metrics backend.
    private static final class NoOpMetricsExporter implements MetricsExporter {
        @Override
        public void setSnapshotSupplier(final Supplier<MetricRegistrySnapshot> supplier) {}

        @Override
        public void close() {}
    }
}
