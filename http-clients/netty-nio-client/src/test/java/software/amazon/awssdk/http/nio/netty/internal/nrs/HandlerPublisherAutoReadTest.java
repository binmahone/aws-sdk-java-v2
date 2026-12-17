/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * A copy of the License is located at
 *
 *  http://aws.amazon.com/apache2.0
 *
 * or in the "license" file accompanying this file. This file is distributed
 * on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing
 * permissions and limitations under the License.
 */

package software.amazon.awssdk.http.nio.netty.internal.nrs;

import static org.assertj.core.api.Assertions.assertThat;
import static software.amazon.awssdk.http.nio.netty.internal.ChannelAttributeKey.PROTOCOL_FUTURE;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.util.ReferenceCountUtil;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.http.Protocol;

/**
 * Verifies when {@link HandlerPublisher} turns on channel auto-read for unbounded demand, and that it turns it off again.
 */
class HandlerPublisherAutoReadTest {
    private EmbeddedChannel channel;

    @BeforeEach
    void setUp() {
        channel = new EmbeddedChannel();
        channel.config().setAutoRead(false);
    }

    @AfterEach
    void tearDown() {
        channel.finishAndReleaseAll();
    }

    @Test
    void request_whenDemandIsUnboundedAndAllowed_enablesAutoReadUntilComplete() {
        RecordingSubscriber<String> subscriber = subscribe(publisher(true), Long.MAX_VALUE);
        assertThat(channel.config().isAutoRead()).isTrue();

        channel.pipeline().fireChannelRead("element");
        channel.pipeline().fireChannelInactive();
        channel.runPendingTasks();

        assertThat(subscriber.elements).containsExactly("element");
        assertThat(subscriber.completed).isTrue();
        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void request_whenCumulativeDemandBecomesUnbounded_enablesAutoRead() {
        RecordingSubscriber<String> subscriber = subscribe(publisher(true), 1);
        assertThat(channel.config().isAutoRead()).isFalse();

        subscriber.subscription.request(Long.MAX_VALUE);
        channel.runPendingTasks();

        assertThat(channel.config().isAutoRead()).isTrue();
    }

    @Test
    void request_whenDemandIsBounded_keepsAutoReadDisabled() {
        subscribe(publisher(true), 16);

        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void request_whenAutoReadIsNotAllowed_keepsAutoReadDisabled() {
        subscribe(publisher(false), Long.MAX_VALUE);

        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void cancel_afterUnboundedDemand_disablesAutoRead() {
        RecordingSubscriber<String> subscriber = subscribe(publisher(true), Long.MAX_VALUE);

        subscriber.subscription.cancel();
        channel.runPendingTasks();

        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void exceptionCaught_afterUnboundedDemand_disablesAutoReadAndSignalsError() {
        RecordingSubscriber<String> subscriber = subscribe(publisher(true), Long.MAX_VALUE);
        RuntimeException failure = new RuntimeException("read failure");

        channel.pipeline().fireExceptionCaught(failure);
        channel.runPendingTasks();

        assertThat(subscriber.error).isSameAs(failure);
        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void complete_whenChannelAlreadyAutoReads_leavesAutoReadEnabled() {
        channel.config().setAutoRead(true);
        RecordingSubscriber<String> subscriber = subscribe(publisher(true), Long.MAX_VALUE);

        channel.pipeline().fireChannelInactive();
        channel.runPendingTasks();

        assertThat(subscriber.completed).isTrue();
        assertThat(channel.config().isAutoRead()).isTrue();
    }

    @Test
    void httpStreamsClientHandler_whenHttp11ResponseBodyHasUnboundedDemand_enablesAutoReadUntilLastContent() {
        RecordingSubscriber<HttpContent> subscriber = subscribeToResponseBody(Protocol.HTTP1_1);
        assertThat(channel.config().isAutoRead()).isTrue();

        channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[] {1, 2, 3})));
        channel.runPendingTasks();

        assertThat(subscriber.elements).hasSize(1);
        subscriber.elements.forEach(ReferenceCountUtil::release);
        assertThat(subscriber.completed).isTrue();
        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void httpStreamsClientHandler_whenProtocolIsHttp2_keepsAutoReadDisabled() {
        subscribeToResponseBody(Protocol.HTTP2);

        assertThat(channel.config().isAutoRead()).isFalse();
    }

    @Test
    void channelReadComplete_whenAutoReadEnabledForDemand_doesNotIssueRedundantRead() {
        AtomicInteger outboundReads = new AtomicInteger();
        channel.pipeline().addLast(new ChannelOutboundHandlerAdapter() {
            @Override
            public void read(ChannelHandlerContext ctx) throws Exception {
                outboundReads.incrementAndGet();
                super.read(ctx);
            }
        });
        subscribe(publisher(true), Long.MAX_VALUE);
        int readsBeforeBody = outboundReads.get();

        channel.pipeline().fireChannelRead("chunk-1");
        channel.pipeline().fireChannelReadComplete();
        channel.runPendingTasks();

        // EmbeddedChannel itself reads once on fireChannelReadComplete when autoRead is true; HandlerPublisher must not add
        // a second read via requestDemand().
        assertThat(outboundReads.get() - readsBeforeBody).isLessThanOrEqualTo(1);
    }

    @Test
    void httpStreamsClientHandler_whenKeepAliveConnectionReusedAfterUnboundedRead_preservesBoundedBackpressure() {
        channel.attr(PROTOCOL_FUTURE).set(CompletableFuture.completedFuture(Protocol.HTTP1_1));
        channel.pipeline().addLast(new HttpStreamsClientHandler());

        // First request: unbounded demand turns autoRead on, then LastHttpContent restores autoRead=false.
        StreamedHttpResponse firstStreamed = startResponse(3);
        RecordingSubscriber<HttpContent> firstSubscriber = subscribe(firstStreamed, Long.MAX_VALUE);
        assertThat(channel.config().isAutoRead()).isTrue();

        channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[] {1, 2, 3})));
        channel.runPendingTasks();
        assertThat(firstSubscriber.completed).isTrue();
        firstSubscriber.elements.forEach(ReferenceCountUtil::release);
        assertThat(channel.config().isAutoRead()).isFalse();

        // Second request on the same keep-alive channel: bounded demand(1) must keep autoRead disabled and buffer chunk 2.
        StreamedHttpResponse secondStreamed = startResponse(6);
        RecordingSubscriber<HttpContent> secondSubscriber = subscribe(secondStreamed, 1);
        assertThat(channel.config().isAutoRead()).isFalse();

        channel.writeInbound(new DefaultHttpContent(Unpooled.wrappedBuffer(new byte[] {4, 5, 6})));
        channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(new byte[] {7, 8, 9})));
        channel.runPendingTasks();

        assertThat(secondSubscriber.elements).hasSize(1);
        assertThat(secondSubscriber.completed).isFalse();

        secondSubscriber.subscription.request(2);
        channel.runPendingTasks();

        assertThat(secondSubscriber.elements).hasSize(2);
        assertThat(secondSubscriber.completed).isTrue();
        secondSubscriber.elements.forEach(ReferenceCountUtil::release);
    }

    private StreamedHttpResponse startResponse(int contentLength) {
        channel.writeOutbound(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"));
        ReferenceCountUtil.release(channel.readOutbound());

        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, contentLength);
        channel.writeInbound(response);
        return channel.readInbound();
    }

    private HandlerPublisher<String> publisher(boolean autoReadAllowed) {
        HandlerPublisher<String> publisher = new HandlerPublisher<String>(channel.eventLoop(), String.class) {
            @Override
            protected boolean autoReadOnUnboundedDemand() {
                return autoReadAllowed;
            }
        };
        channel.pipeline().addLast(publisher);
        return publisher;
    }

    private RecordingSubscriber<HttpContent> subscribeToResponseBody(Protocol protocol) {
        channel.attr(PROTOCOL_FUTURE).set(CompletableFuture.completedFuture(protocol));
        channel.pipeline().addLast(new HttpStreamsClientHandler());
        channel.writeOutbound(new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/"));
        ReferenceCountUtil.release(channel.readOutbound());

        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_LENGTH, 3);
        channel.writeInbound(response);
        StreamedHttpResponse streamed = channel.readInbound();
        return subscribe(streamed, Long.MAX_VALUE);
    }

    private <T> RecordingSubscriber<T> subscribe(Publisher<T> publisher, long demand) {
        RecordingSubscriber<T> subscriber = new RecordingSubscriber<>();
        publisher.subscribe(subscriber);
        channel.runPendingTasks();
        subscriber.subscription.request(demand);
        channel.runPendingTasks();
        return subscriber;
    }

    private static final class RecordingSubscriber<T> implements Subscriber<T> {
        private final List<T> elements = new ArrayList<>();
        private Subscription subscription;
        private Throwable error;
        private boolean completed;

        @Override
        public void onSubscribe(Subscription subscription) {
            this.subscription = subscription;
        }

        @Override
        public void onNext(T element) {
            elements.add(element);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onComplete() {
            completed = true;
        }
    }
}
