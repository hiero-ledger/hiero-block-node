// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import org.hiero.metrics.core.LongMeasurementSnapshot;
import org.hiero.metrics.core.MeasurementSnapshot;
import org.hiero.metrics.core.MetricRegistry;
import org.hiero.metrics.core.MetricRegistrySnapshot;
import org.hiero.metrics.core.MetricSnapshot;
import org.hiero.metrics.core.MetricsExporter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/// Verifies the throttle metric names and values: no counter carries a `_total` suffix (the
/// exporter appends it), and the in-flight gauge and reaped counter report what the mechanism did.
class ThrottleMetricsTest {
    private static final long NOW = 1_000_000_000L;
    private static final long SECOND = 1_000_000_000L;
    /// The registry prefixes every metric name with the node's metrics namespace.
    private static final String PREFIX = "blocknode_";
    private static final int CEILING = 10;
    private static final String ADMITTED = "admitted";
    private static final String REJECTED = "rejected_global_concurrency";

    private SumReadingExporter exporter;
    private GlobalConcurrencyGate gate;

    @BeforeEach
    void setUp() {
        exporter = new SumReadingExporter();
        final MetricRegistry registry =
                MetricRegistry.builder().setMetricsExporter(exporter).build();
        final ThrottleMetrics metrics = new ThrottleMetrics(registry);
        gate = new GlobalConcurrencyGate(new ConcurrencyLimit(CEILING, 10), metrics, "svc", "method");
        metrics.observeGate("svc", "method", gate);
    }

    @Test
    @DisplayName("No throttle metric name ends in _total, since the exporter appends it to counters")
    void metricNamesDoNotCarryTotalSuffix() {
        gate.tryAdmit(NOW);
        gate.reapExpiredPermits(NOW + 11 * SECOND);

        final Map<String, Long> values = exporter.sums();
        assertTrue(values.containsKey(PREFIX + "throttle_calls"));
        assertTrue(values.containsKey(PREFIX + "throttle_permits_reaped"));
        assertTrue(values.containsKey(PREFIX + "throttle_in_flight"));
        assertTrue(values.containsKey(PREFIX + "throttle_in_flight_limit"));
        assertFalse(
                values.keySet().stream().anyMatch(name -> name.endsWith("_total")),
                "counter names must not include _total, the exporter adds it");
    }

    @Test
    @DisplayName("The in-flight gauge and the reaped counter track admitted, held and reaped permits")
    void inFlightGaugeAndReapedCounterTrackPermits() {
        gate.tryAdmit(NOW);
        gate.tryAdmit(NOW);
        gate.tryAdmit(NOW);

        assertEquals(3, exporter.sums().get(PREFIX + "throttle_in_flight"));
        assertEquals(3, exporter.sums().get(PREFIX + "throttle_calls"));

        gate.reapExpiredPermits(NOW + 11 * SECOND);

        assertEquals(0, exporter.sums().get(PREFIX + "throttle_in_flight"));
        assertEquals(3, exporter.sums().get(PREFIX + "throttle_permits_reaped"));
    }

    @Test
    @DisplayName("throttle_in_flight_limit reports the gate's ceiling and does not move with admitted calls")
    void inFlightLimitGaugeReportsGateCeiling() {
        gate.tryAdmit(NOW);

        assertEquals(10, exporter.sums().get(PREFIX + "throttle_in_flight_limit"));
    }

    @Test
    @DisplayName("Both throttle_calls outcome series exist at 0 before any call, so alerts see them from startup")
    void callOutcomeSeriesExistBeforeAnyCall() {
        assertEquals(Map.of(ADMITTED, 0L, REJECTED, 0L), exporter.callsByOutcome());
    }

    @Test
    @DisplayName("An admitted call is counted under outcome admitted only")
    void admittedCallCountedAsAdmitted() {
        gate.tryAdmit(NOW);

        assertEquals(Map.of(ADMITTED, 1L, REJECTED, 0L), exporter.callsByOutcome());
    }

    @Test
    @DisplayName("A call over the ceiling is counted under outcome rejected_global_concurrency only")
    void rejectedCallCountedAsRejected() {
        for (int admitted = 0; admitted < CEILING; admitted++) {
            gate.tryAdmit(NOW);
        }
        gate.tryAdmit(NOW);

        assertEquals(Map.of(ADMITTED, (long) CEILING, REJECTED, 1L), exporter.callsByOutcome());
    }

    /// A test [MetricsExporter] that sums each metric's long measurements across its label sets, or
    /// reads `throttle_calls` per outcome.
    private static final class SumReadingExporter implements MetricsExporter {
        private Supplier<MetricRegistrySnapshot> snapshotSupplier;

        @Override
        public void setSnapshotSupplier(final Supplier<MetricRegistrySnapshot> snapshotSupplier) {
            this.snapshotSupplier = snapshotSupplier;
        }

        /// @return each `throttle_calls` series that exists, by its `outcome` label value
        Map<String, Long> callsByOutcome() {
            final Map<String, Long> byOutcome = new HashMap<>();
            for (final MetricSnapshot snapshot : snapshotSupplier.get()) {
                if (!snapshot.name().equals(PREFIX + "throttle_calls")) {
                    continue;
                }
                final int outcomeIndex = snapshot.dynamicLabelNames().indexOf("outcome");
                for (final MeasurementSnapshot measurement : snapshot) {
                    final String outcome = measurement.getDynamicLabelValues().get(outcomeIndex);
                    byOutcome.merge(outcome, ((LongMeasurementSnapshot) measurement).get(), Long::sum);
                }
            }
            return byOutcome;
        }

        Map<String, Long> sums() {
            final Map<String, Long> sums = new HashMap<>();
            for (final MetricSnapshot snapshot : snapshotSupplier.get()) {
                long sum = 0;
                for (final MeasurementSnapshot measurement : snapshot) {
                    if (measurement instanceof LongMeasurementSnapshot lm) {
                        sum += lm.get();
                    }
                }
                sums.put(snapshot.name(), sum);
            }
            return sums;
        }

        @Override
        public void close() {}
    }
}
