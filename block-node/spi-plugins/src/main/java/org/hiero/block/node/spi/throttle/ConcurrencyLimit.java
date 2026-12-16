// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

/// The node-wide admission limits for one throttled gRPC method, shared by every client of that
/// method.
///
/// @param maxConcurrent maximum calls (or, for streaming methods, open sessions) in flight at once
///     across all clients
/// @param maxPermitHoldSeconds age after which a still-held permit is force-released by the
///     periodic reaper, as a backstop for calls whose completion signal never arrives (e.g. a
///     connection that dropped mid-request); `0` means never reap, as for long-lived streams. This
///     only corrects the throttle's accounting, it never terminates the call.
public record ConcurrencyLimit(int maxConcurrent, int maxPermitHoldSeconds) {
    public ConcurrencyLimit {
        if (maxConcurrent < 1) {
            throw new IllegalArgumentException("maxConcurrent must be at least 1, was " + maxConcurrent);
        }
        if (maxPermitHoldSeconds < 0) {
            throw new IllegalArgumentException(
                    "maxPermitHoldSeconds must not be negative, was " + maxPermitHoldSeconds);
        }
    }
}
