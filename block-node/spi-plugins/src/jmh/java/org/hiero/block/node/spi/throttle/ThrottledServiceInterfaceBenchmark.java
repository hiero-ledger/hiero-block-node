// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.spi.throttle;

import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.ServiceInterface;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import org.hiero.metrics.core.MetricRegistry;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/// Cost of node-wide admission control on one unary call: the same call through the raw service
/// and through [ThrottledServiceInterface], admitted and rejected. The service answers at once, so
/// the difference is the wrapper's own cost: the gate's CAS, the permit set, the call counter and
/// the releasing pipeline.
///
/// Run at 1 and 8 threads, with allocation per call:
/// ```
/// ./gradlew :spi-plugins:jmhJarWithMergedServiceFiles
/// java -jar block-node/spi-plugins/build/libs/spi-plugins-*-jmh-merged.jar \
///     ThrottledServiceInterfaceBenchmark -t 1 -prof gc
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(2)
public class ThrottledServiceInterfaceBenchmark {
    private static final String METHOD_NAME = "getBlock";
    private static final Bytes REQUEST = Bytes.wrap(new byte[] {8, 1});
    private static final Bytes RESPONSE = Bytes.wrap(new byte[] {8, 1, 18, 0});
    private static final ServiceInterface.RequestOptions OPTIONS =
            new Options(Optional.empty(), ServiceInterface.RequestOptions.APPLICATION_GRPC_PROTO);

    /// The services under test, shared by every benchmark thread like the real server's.
    @State(Scope.Benchmark)
    public static class Services {
        /// High enough that no thread count used here reaches it.
        private static final int CEILING_NEVER_REACHED = 1_000_000;
        /// The unary default, so admitted calls take the same path as `getBlock`'s.
        private static final int UNARY_HOLD_SECONDS = 60;

        private ServiceInterface raw;
        private ThrottledServiceInterface admitting;
        private ThrottledServiceInterface rejecting;

        @Setup(Level.Trial)
        public void setUp() {
            raw = new AnsweringService();
            // Each wrapper gets its own registry: both report the same service and method labels.
            admitting = new ThrottledServiceInterface(
                    raw,
                    Map.of(METHOD_NAME, new ConcurrencyLimit(CEILING_NEVER_REACHED, UNARY_HOLD_SECONDS)),
                    new ThrottleMetrics(MetricRegistry.builder().build()));
            rejecting = new ThrottledServiceInterface(
                    new SilentService(),
                    Map.of(METHOD_NAME, new ConcurrencyLimit(1, UNARY_HOLD_SECONDS)),
                    new ThrottleMetrics(MetricRegistry.builder().build()));
            // The silent service never completes, so this call holds the only permit for the whole run.
            rejecting.open(BenchmarkMethod.getBlock, OPTIONS, new Replies()).onNext(REQUEST);
        }
    }

    /// One response sink per benchmark thread, as each real call has its own.
    @State(Scope.Thread)
    public static class Caller {
        private final Replies replies = new Replies();
    }

    @Benchmark
    public long rawCall(final Services services, final Caller caller) {
        return call(services.raw, caller.replies);
    }

    @Benchmark
    public long admittedCall(final Services services, final Caller caller) {
        return call(services.admitting, caller.replies);
    }

    @Benchmark
    public long rejectedCall(final Services services, final Caller caller) {
        return call(services.rejecting, caller.replies);
    }

    private static long call(final ServiceInterface service, final Replies replies) {
        service.open(BenchmarkMethod.getBlock, OPTIONS, replies).onNext(REQUEST);
        return replies.events;
    }

    private enum BenchmarkMethod implements ServiceInterface.Method {
        getBlock
    }

    private record Options(Optional<String> authority, String contentType) implements ServiceInterface.RequestOptions {}

    /// A unary service that answers each request at once, so the call costs as little as possible.
    private static final class AnsweringService implements ServiceInterface {
        @Override
        public String serviceName() {
            return "BenchmarkService";
        }

        @Override
        public String fullName() {
            return "org.hiero.block.api.BenchmarkService";
        }

        @Override
        public List<Method> methods() {
            return List.of(BenchmarkMethod.getBlock);
        }

        @Override
        public Pipeline<? super Bytes> open(
                final Method method, final RequestOptions options, final Pipeline<? super Bytes> replies) {
            return new AnsweringRequests(replies);
        }
    }

    /// A service that accepts a request and never answers it.
    private static final class SilentService implements ServiceInterface {
        @Override
        public String serviceName() {
            return "BenchmarkService";
        }

        @Override
        public String fullName() {
            return "org.hiero.block.api.BenchmarkService";
        }

        @Override
        public List<Method> methods() {
            return List.of(BenchmarkMethod.getBlock);
        }

        @Override
        public Pipeline<? super Bytes> open(
                final Method method, final RequestOptions options, final Pipeline<? super Bytes> replies) {
            return new Replies();
        }
    }

    /// The request side of one unary call: answers the request and completes the call.
    private static final class AnsweringRequests implements Pipeline<Bytes> {
        private final Pipeline<? super Bytes> replies;

        private AnsweringRequests(final Pipeline<? super Bytes> replies) {
            this.replies = replies;
        }

        @Override
        public void onSubscribe(final Flow.Subscription subscription) {
            // Nothing to do: requests are never flow controlled here.
        }

        @Override
        public void onNext(final Bytes request) {
            replies.onNext(RESPONSE);
            replies.onComplete();
        }

        @Override
        public void onError(final Throwable throwable) {
            // Nothing to do: the request side never fails here.
        }

        @Override
        public void onComplete() {
            // Nothing to do: the call completes when the response is sent.
        }
    }

    /// Counts every signal a call's response side receives, so no call can be optimized away.
    private static final class Replies implements Pipeline<Bytes> {
        private long events;

        @Override
        public void onSubscribe(final Flow.Subscription subscription) {
            events++;
        }

        @Override
        public void onNext(final Bytes item) {
            events++;
        }

        @Override
        public void onError(final Throwable throwable) {
            events++;
        }

        @Override
        public void onComplete() {
            events++;
        }
    }
}
