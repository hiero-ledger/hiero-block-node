// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import java.util.concurrent.atomic.AtomicInteger;

/// The node-wide concurrency ceiling for one throttled method, shared by every client of that
/// method, whether or not the method also has its own per-client gate ([ClientThrottle]). Each
/// method has its own ceiling, since each represents its own allocation of the node's shared
/// capacity.
///
/// [#tryReserve] is a lock-free CAS loop (like [GcraLimiter]) so concurrent callers can never
/// collectively overshoot the ceiling. [ClientThrottle] reserves this gate first and rolls back
/// via [#release] if a later check rejects the call.
final class GlobalConcurrencyGate {
    private final int maxConcurrentGlobal;
    private final AtomicInteger inFlight = new AtomicInteger();

    /// @param maxConcurrentGlobal the node-wide concurrency ceiling this gate enforces
    GlobalConcurrencyGate(final int maxConcurrentGlobal) {
        this.maxConcurrentGlobal = maxConcurrentGlobal;
    }

    /// Atomically reserves a permit if the ceiling has not been reached.
    ///
    /// @return {@code true} if a permit was reserved (the caller must [#release] it exactly once,
    ///     including rolling it back if a later check goes on to reject the call); {@code false}
    ///     if the ceiling was already reached
    boolean tryReserve() {
        while (true) {
            final int current = inFlight.get();
            if (current >= maxConcurrentGlobal) {
                return false;
            }
            if (inFlight.compareAndSet(current, current + 1)) {
                return true;
            }
        }
    }

    /// @return the number of permits currently held, for the in-flight gauge
    int inFlight() {
        return inFlight.get();
    }

    /// Releases a permit previously committed via [#tryReserve].
    void release() {
        inFlight.decrementAndGet();
    }
}
