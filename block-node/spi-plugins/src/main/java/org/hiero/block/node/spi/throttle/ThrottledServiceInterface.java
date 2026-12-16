// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import com.hedera.pbj.runtime.grpc.GrpcException;
import com.hedera.pbj.runtime.grpc.GrpcStatus;
import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.Pipelines;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/// Wraps a plugin's [ServiceInterface] with node-wide admission control, as described in
/// `docs/design/apis/api-throttling.md`. Attaches at `open()`, the one method every gRPC call
/// (unary or streaming) passes through, so the mechanism doesn't depend on which web server hosts
/// the service.
///
/// Each method named in the limits map gets its own [GlobalConcurrencyGate]; a method with no
/// entry is not throttled. A call over its method's ceiling is answered `RESOURCE_EXHAUSTED` and
/// never reaches the delegate.
///
/// The concurrency permit is released via the *outgoing* `replies` pipeline passed into `open()`,
/// not the pipeline `open()` returns: for a server-streaming call the returned pipeline can
/// complete well before the call itself is done, so releasing on it would free the permit too
/// early. `onComplete`/`onError` on the outgoing pipeline are the only signals reliable for every
/// call shape.
///
/// This is the only class in the throttle mechanism that references PBJ's
/// `ServiceInterface`/`Pipeline` types; [GlobalConcurrencyGate] takes only a clock reading.
public final class ThrottledServiceInterface implements ServiceInterface, PermitReapable {
    private final ServiceInterface delegate;
    private final Map<String, GlobalConcurrencyGate> gates;

    /// @param delegate the real plugin service implementation to protect
    /// @param concurrencyLimits the admission limits per method name, see
    ///     [ThrottleSpec#concurrencyLimits]
    /// @param throttleMetrics the shared, once-registered metrics this instance's calls report into
    public ThrottledServiceInterface(
            @NonNull final ServiceInterface delegate,
            @NonNull final Map<String, ConcurrencyLimit> concurrencyLimits,
            @NonNull final ThrottleMetrics throttleMetrics) {
        this.delegate = delegate;
        final Map<String, GlobalConcurrencyGate> gatesByMethod = new HashMap<>();
        for (final Map.Entry<String, ConcurrencyLimit> entry : concurrencyLimits.entrySet()) {
            final String method = entry.getKey();
            final GlobalConcurrencyGate gate =
                    new GlobalConcurrencyGate(entry.getValue(), throttleMetrics, delegate.serviceName(), method);
            throttleMetrics.observeGate(delegate.serviceName(), method, gate);
            gatesByMethod.put(method, gate);
        }
        this.gates = Map.copyOf(gatesByMethod);
    }

    @NonNull
    @Override
    public String serviceName() {
        return delegate.serviceName();
    }

    @NonNull
    @Override
    public String fullName() {
        return delegate.fullName();
    }

    @NonNull
    @Override
    public List<Method> methods() {
        return delegate.methods();
    }

    @NonNull
    @Override
    public Pipeline<? super Bytes> open(
            @NonNull final Method method,
            @NonNull final RequestOptions options,
            @NonNull final Pipeline<? super Bytes> replies) {
        final GlobalConcurrencyGate gate = gates.get(method.name());
        if (gate == null) {
            return delegate.open(method, options, replies);
        }
        final AdmissionResult result = gate.tryAdmit(System.nanoTime());
        if (!result.admitted()) {
            replies.onError(new GrpcException(GrpcStatus.RESOURCE_EXHAUSTED, result.rejectionReason()));
            return Pipelines.noop();
        }
        try {
            return delegate.open(method, options, new ReleasingPipeline(replies, result.releasePermit()));
        } catch (final RuntimeException | Error e) {
            // PBJ answers a throwing open() itself and never completes the pipeline handed in, so the
            // ReleasingPipeline would never release. The release is idempotent, so this is safe even
            // if the delegate already completed `replies` before throwing.
            result.releasePermit().run();
            throw e;
        }
    }

    /// {@inheritDoc}
    @Override
    public int reapExpiredPermits(final long nowNanos) {
        int reaped = 0;
        for (final GlobalConcurrencyGate gate : gates.values()) {
            reaped += gate.reapExpiredPermits(nowNanos);
        }
        return reaped;
    }

    /// {@inheritDoc}
    @Override
    public int smallestPermitHoldSeconds() {
        return gates.values().stream()
                .mapToInt(GlobalConcurrencyGate::permitHoldSeconds)
                .filter(seconds -> seconds > 0)
                .min()
                .orElse(0);
    }
}
