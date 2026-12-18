// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.Map;

/// Implemented by a plugin's `ServiceInterface`, alongside it, to opt that service into node-wide
/// admission control without a separate registration call. `ServiceBuilder.registerGrpcService`
/// checks `instanceof ThrottleSpec` and wraps the service automatically when present.
public interface ThrottleSpec {
    /// This service's node-wide admission limits, keyed by method name (e.g. `"serverStatus"`),
    /// read from the centrally owned node-level config (`GlobalThrottleConfig` in `app-config`)
    /// rather than chosen by the plugin. Each method has its own ceiling, its own share of the
    /// node's capacity. A method with no entry is not throttled; an empty map means the plugin's
    /// configuration turned throttling off for the whole service.
    ///
    /// @return the admission limits per method name; may be empty
    @NonNull
    Map<String, ConcurrencyLimit> concurrencyLimits();
}
