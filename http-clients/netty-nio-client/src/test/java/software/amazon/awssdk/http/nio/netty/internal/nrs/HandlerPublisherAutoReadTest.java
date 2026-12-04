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
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultFullHttpRequest;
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
