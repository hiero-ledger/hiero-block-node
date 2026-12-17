// SPDX-License-Identifier: Apache-2.0
package org.hiero.block.node.stream.subscriber;

import static java.util.Objects.requireNonNull;

import com.hedera.pbj.runtime.grpc.Pipeline;
import com.hedera.pbj.runtime.grpc.Pipelines.ServerStreamingMethod;
import com.hedera.pbj.runtime.io.buffer.Bytes;
import edu.umd.cs.findbugs.annotations.NonNull;
import java.util.concurrent.Flow;
import org.hiero.block.api.SubscribeStreamRequest;
import org.hiero.block.internal.SubscribeStreamResponseUnparsed;
import org.hiero.block.node.stream.subscriber.SubscriberServicePlugin.SubscribeBlockStreamHandler;

/**
 * One {@code subscribeBlockStream} call, linked to the session that serves it.
 * <p>
 * A call can end from the client side while its session is running: the call's deadline passes, or a
 * client reset reaches the server. PBJ reports that end through the call's request pipeline
 * ({@code onError} or {@code onComplete}) and drops every later response, so without this link the
 * session would keep reading and sending blocks that nobody receives. A client half-close does not end
 * the call; every server-streaming call half-closes right after its one request.
 */
final class SubscribeCall implements ServerStreamingMethod<SubscribeStreamRequest, SubscribeStreamResponseUnparsed> {
    /** The handler that starts a session for this call's request. */
    private final SubscribeBlockStreamHandler handler;
    /** The session serving this call, or null until the handler attaches it. */
    private volatile BlockStreamSubscriberSession session;
    /** Whether this call ended from the client side. */
    private volatile boolean ended;

    SubscribeCall(@NonNull final SubscribeBlockStreamHandler handler) {
        this.handler = requireNonNull(handler);
    }

    @Override
    public void apply(
            @NonNull final SubscribeStreamRequest request,
            @NonNull final Pipeline<? super SubscribeStreamResponseUnparsed> replies)
            throws InterruptedException {
        handler.apply(request, replies, this);
    }

    /**
     * Wrap the request pipeline built for this call, so the end of the call also ends its session.
     *
     * @param requests the request pipeline built for this call
     * @return a pipeline that forwards everything to {@code requests}
     */
    @NonNull
    Pipeline<Bytes> endSessionWithCall(@NonNull final Pipeline<? super Bytes> requests) {
        return new RequestPipeline(requests);
    }

    /**
     * Attach the session serving this call. If the call has already ended, the session is cancelled
     * right away.
     * <p>
     * {@code attach} and {@link #end()} each write their own field before reading the other's, so at
     * least one of them sees both and cancels the session. Both may; {@code cancel()} is idempotent.
     *
     * @param session the session serving this call
     */
    void attach(@NonNull final BlockStreamSubscriberSession session) {
        this.session = requireNonNull(session);
        // PBJ 0.16.5 holds a call's end until its request is handled, so this cannot happen on it. PBJ 0.15.x
        // (release/0.44) delivers the end at once, which can be while the handler is still starting the session.
        if (ended) {
            session.cancel();
        }
    }

    /** Mark this call ended from the client side and cancel its session, if one is attached. */
    void end() {
        ended = true;
        final BlockStreamSubscriberSession attached = session;
        if (attached != null) {
            attached.cancel();
        }
    }

    /** The request pipeline of this call: forwards every signal, and ends the call on a terminal signal. */
    private final class RequestPipeline implements Pipeline<Bytes> {
        private final Pipeline<? super Bytes> requests;

        private RequestPipeline(@NonNull final Pipeline<? super Bytes> requests) {
            this.requests = requireNonNull(requests);
        }

        @Override
        public void onSubscribe(@NonNull final Flow.Subscription subscription) {
            requests.onSubscribe(subscription);
        }

        @Override
        public void onNext(@NonNull final Bytes item) {
            requests.onNext(item);
        }

        @Override
        public void onError(@NonNull final Throwable throwable) {
            end();
            requests.onError(throwable);
        }

        @Override
        public void onComplete() {
            end();
            requests.onComplete();
        }

        @Override
        public void clientEndStreamReceived() {
            requests.clientEndStreamReceived();
        }

        @Override
        public void closeConnection() {
            requests.closeConnection();
        }
    }
}
