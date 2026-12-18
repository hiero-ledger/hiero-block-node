// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import edu.umd.cs.findbugs.annotations.NonNull;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.hiero.metrics.LongCounter;

/// The node-wide concurrency ceiling for one throttled method, shared by every client of that
/// method. Each method has its own gate, since each represents its own allocation of the node's
/// shared capacity.
///
/// [#tryAdmit] reserves with a lock-free CAS loop, so concurrent callers can never collectively
/// overshoot the ceiling. Every admitted call holds a [Permit] until it completes, or until
/// [#reapExpiredPermits] force-releases it after [ConcurrencyLimit#maxPermitHoldSeconds].
final class GlobalConcurrencyGate {
    private final ConcurrencyLimit limit;
    private final ThrottleMetrics throttleMetrics;
    private final String service;
    private final String method;
    private final long maxPermitHoldNanos;
    private final LongCounter.Measurement admittedCalls;
    private final LongCounter.Measurement rejectedCalls;
    private final AtomicInteger inFlight = new AtomicInteger();
    /// Permits admitted and not yet released. Membership ends on release, so the set is bounded by
    /// in-flight calls, never by traffic; [#reapExpiredPermits] scans it for permits held too long.
    private final Set<Permit> livePermits = ConcurrentHashMap.newKeySet();

    /// @param limit the ceiling and permit hold limit this gate enforces
    /// @param throttleMetrics the shared metrics this gate's calls and reaps report into
    /// @param service the throttled service's name, for metric labels and rejection reasons
    /// @param method the one method this gate enforces a ceiling for
    GlobalConcurrencyGate(
            @NonNull final ConcurrencyLimit limit,
            @NonNull final ThrottleMetrics throttleMetrics,
            @NonNull final String service,
            @NonNull final String method) {
        this.limit = limit;
        this.throttleMetrics = throttleMetrics;
        this.service = service;
        this.method = method;
        this.maxPermitHoldNanos =
                Duration.ofSeconds(limit.maxPermitHoldSeconds()).toNanos();
        this.admittedCalls = throttleMetrics.callsMeasurement(service, method, ThrottleMetrics.Outcome.ADMITTED);
        this.rejectedCalls =
                throttleMetrics.callsMeasurement(service, method, ThrottleMetrics.Outcome.REJECTED_GLOBAL_CONCURRENCY);
    }

    /// Admits a call if the ceiling has not been reached.
    ///
    /// Reservation and release happen at two different points in time this method has no
    /// visibility into: the permit is reserved now, but must stay held for the whole call, which
    /// may be a long-lived stream. So an admitted call is handed a `Runnable` (wrapped in
    /// [AdmissionResult#admitted]) that the caller runs when the call completes. Running it more
    /// than once, or after a reap, is a no-op.
    ///
    /// @param nowNanos the current time from a monotonic clock (e.g. [System#nanoTime()])
    /// @return the admission result, see [AdmissionResult]
    @NonNull
    AdmissionResult tryAdmit(final long nowNanos) {
        if (!tryReserve()) {
            rejectedCalls.increment();
            return AdmissionResult.rejected("node-wide concurrency limit reached for " + service + "." + method);
        }
        admittedCalls.increment();
        final Permit permit = new Permit(nowNanos);
        livePermits.add(permit);
        return AdmissionResult.admitted(permit::release);
    }

    /// Force-releases every live permit held for at least `maxPermitHoldSeconds`, a no-op when
    /// that limit is `0`. See [PermitReapable#reapExpiredPermits].
    ///
    /// @param nowNanos the current time from a monotonic clock (e.g. [System#nanoTime()])
    /// @return the number of permits force-released
    int reapExpiredPermits(final long nowNanos) {
        if (maxPermitHoldNanos <= 0) {
            return 0;
        }
        int reaped = 0;
        for (final Permit permit : livePermits) {
            if (nowNanos - permit.admittedAtNanos >= maxPermitHoldNanos && permit.release()) {
                reaped++;
            }
        }
        if (reaped > 0) {
            throttleMetrics.recordReaped(service, method, reaped);
        }
        return reaped;
    }

    /// @return this gate's permit hold limit in seconds, `0` if it never reaps
    int permitHoldSeconds() {
        return limit.maxPermitHoldSeconds();
    }

    /// @return the number of permits currently held, for the in-flight gauge
    long inFlight() {
        return inFlight.get();
    }

    /// @return this gate's node-wide ceiling, for the in-flight limit gauge
    long limit() {
        return limit.maxConcurrent();
    }

    private boolean tryReserve() {
        while (true) {
            final int current = inFlight.get();
            if (current >= limit.maxConcurrent()) {
                return false;
            }
            if (inFlight.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    /// One admitted call's hold on this gate. [#release] is idempotent, so a real completion
    /// racing or following a reap releases at most once.
    private final class Permit {
        private final long admittedAtNanos;
        private final AtomicBoolean released = new AtomicBoolean(false);

        private Permit(final long admittedAtNanos) {
            this.admittedAtNanos = admittedAtNanos;
        }

        /// @return `true` if this call released the permit, `false` if it was already released
        private boolean release() {
            if (!released.compareAndSet(false, true)) {
                return false;
            }
            livePermits.remove(this);
            inFlight.decrementAndGet();
            return true;
        }
    }
}
