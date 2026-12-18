// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.Locale;
import org.hiero.block.node.spi.BlockNodePlugin;
import org.hiero.metrics.LongCounter;
import org.hiero.metrics.ObservableGauge;
import org.hiero.metrics.core.MetricKey;
import org.hiero.metrics.core.MetricRegistry;

/// Registers the throttle mechanism's call-outcome, in-flight, capacity and reaper metrics exactly once,
/// shared by every [GlobalConcurrencyGate] instance the node creates. See
/// `docs/design/apis/api-throttling.md`'s Metrics section.
///
/// Every call outcome is recorded against one counter, `throttle_calls`, labeled by
/// `service`, `method`, and `outcome`, rather than a separate counter per outcome.
///
/// Must be constructed exactly once per [MetricRegistry], shared across every throttled service
/// registration, since registering the same metric name twice throws.
public final class ThrottleMetrics {
    static final String LABEL_SERVICE = "service";
    static final String LABEL_METHOD = "method";
    static final String LABEL_OUTCOME = "outcome";

    private final LongCounter callsCounter;
    private final LongCounter permitsReapedCounter;
    private final ObservableGauge inFlightGauge;
    private final ObservableGauge inFlightLimitGauge;

    /// @param metricRegistry the registry to register this mechanism's shared metrics with
    public ThrottleMetrics(@NonNull final MetricRegistry metricRegistry) {
        callsCounter = metricRegistry.register(LongCounter.builder(
                        MetricKey.of("throttle_calls", LongCounter.class).addCategory(BlockNodePlugin.METRICS_CATEGORY))
                .setDescription("Calls to a throttled method, by outcome")
                .addDynamicLabelNames(LABEL_SERVICE, LABEL_METHOD, LABEL_OUTCOME));
        permitsReapedCounter =
                metricRegistry.register(LongCounter.builder(MetricKey.of("throttle_permits_reaped", LongCounter.class)
                                .addCategory(BlockNodePlugin.METRICS_CATEGORY))
                        .setDescription("Concurrency permits force-released after exceeding the permit hold limit")
                        .addDynamicLabelNames(LABEL_SERVICE, LABEL_METHOD));
        inFlightGauge = metricRegistry.register(
                ObservableGauge.builder(MetricKey.of("throttle_in_flight", ObservableGauge.class)
                                .addCategory(BlockNodePlugin.METRICS_CATEGORY))
                        .setDescription("Node-wide in-flight calls holding a concurrency permit, per method")
                        .addDynamicLabelNames(LABEL_SERVICE, LABEL_METHOD));
        inFlightLimitGauge = metricRegistry.register(
                ObservableGauge.builder(MetricKey.of("throttle_in_flight_limit", ObservableGauge.class)
                                .addCategory(BlockNodePlugin.METRICS_CATEGORY))
                        .setDescription("Node-wide concurrency ceiling for a method, the limit for throttle_in_flight")
                        .addDynamicLabelNames(LABEL_SERVICE, LABEL_METHOD));
    }

    /// Returns the shared counter's measurement for one method and outcome. A gate looks this up once
    /// at construction and increments it per call, so the call path never builds label values or
    /// searches the counter's measurements.
    ///
    /// @param service the throttled service's name, e.g. `delegate.serviceName()`
    /// @param method the specific method the calls hit
    /// @param outcome what happened to the calls
    /// @return the measurement to increment once per call with that outcome
    @NonNull
    LongCounter.Measurement callsMeasurement(
            @NonNull final String service, @NonNull final String method, @NonNull final Outcome outcome) {
        return callsCounter.getOrCreateLabeled(
                LABEL_SERVICE,
                service,
                LABEL_METHOD,
                method,
                LABEL_OUTCOME,
                outcome.name().toLowerCase(Locale.ROOT));
    }

    /// Registers one [GlobalConcurrencyGate]'s in-flight count and its ceiling under the same
    /// `(service, method)` labels, so dashboards can divide one by the other. Called exactly once per
    /// gate, after its construction.
    ///
    /// @param service the throttled service's name
    /// @param method the method the gate enforces a ceiling for
    /// @param gate the gate to observe
    void observeGate(
            @NonNull final String service, @NonNull final String method, @NonNull final GlobalConcurrencyGate gate) {
        inFlightGauge.observe(gate::inFlight, LABEL_SERVICE, service, LABEL_METHOD, method);
        inFlightLimitGauge.observe(gate::limit, LABEL_SERVICE, service, LABEL_METHOD, method);
    }

    /// Records permits force-released by the reaper for one `(service, method)`.
    ///
    /// @param service the throttled service's name
    /// @param method the method the permits belonged to
    /// @param count how many permits were reaped
    void recordReaped(@NonNull final String service, @NonNull final String method, final long count) {
        permitsReapedCounter
                .getOrCreateLabeled(LABEL_SERVICE, service, LABEL_METHOD, method)
                .increment(count);
    }

    /// What happened to one call, for [#callsMeasurement]'s `outcome` label.
    enum Outcome {
        /// The call was admitted under its method's node-wide ceiling.
        ADMITTED,
        /// Rejected because the node-wide concurrency ceiling was already reached.
        REJECTED_GLOBAL_CONCURRENCY
    }
}
