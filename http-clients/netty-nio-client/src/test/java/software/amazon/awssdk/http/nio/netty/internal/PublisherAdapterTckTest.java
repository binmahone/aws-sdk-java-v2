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

package software.amazon.awssdk.http.nio.netty.internal;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static software.amazon.awssdk.http.nio.netty.internal.ChannelAttributeKey.EXECUTE_FUTURE_KEY;
import static software.amazon.awssdk.http.nio.netty.internal.ChannelAttributeKey.KEEP_ALIVE;
import static software.amazon.awssdk.http.nio.netty.internal.ChannelAttributeKey.PROTOCOL_FUTURE;
import static software.amazon.awssdk.http.nio.netty.internal.ChannelAttributeKey.REQUEST_CONTEXT_KEY;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoopGroup;
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;
import io.reactivex.Flowable;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import org.reactivestreams.Publisher;
import org.reactivestreams.tck.PublisherVerification;
import org.reactivestreams.tck.TestEnvironment;
import software.amazon.awssdk.http.Protocol;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.http.async.AsyncExecuteRequest;
import software.amazon.awssdk.http.async.SdkAsyncHttpResponseHandler;
import software.amazon.awssdk.http.nio.netty.internal.nrs.DefaultStreamedHttpResponse;

/**
 * TCK verification test for {@link ResponseHandler.PublisherAdapter} when the response handler accepts lent buffers.
 */
public class PublisherAdapterTckTest extends PublisherVerification<ByteBuffer> {

    public PublisherAdapterTckTest() {
        super(new TestEnvironment());
    }

    @Override
    public Publisher<ByteBuffer> createPublisher(long elements) {
        return publisherAdapter(Flowable.rangeLong(0, elements).map(PublisherAdapterTckTest::content));
    }

    @Override
    public Publisher<ByteBuffer> createFailedPublisher() {
        return publisherAdapter(Flowable.error(new RuntimeException("response body failure")));
    }

    private static HttpContent content(long index) {
        return new DefaultHttpContent(Unpooled.directBuffer(1).writeByte((int) index));
    }

    private static Publisher<ByteBuffer> publisherAdapter(Publisher<HttpContent> body) {
        try {
            CompletableFuture<Void> executeFuture = new CompletableFuture<>();
            RequestContext requestContext =
                new RequestContext(mock(SdkChannelPool.class),
                                   mock(EventLoopGroup.class),
                                   AsyncExecuteRequest.builder()
                                                      .request(SdkHttpRequest.builder()
                                                                             .uri(URI.create("https://localhost"))
                                                                             .method(SdkHttpMethod.GET)
                                                                             .build())
                                                      .responseHandler(new LendingResponseHandler())
                                                      .build(),
                                   null);

            MockChannel channel = new MockChannel();
            channel.attr(PROTOCOL_FUTURE).set(CompletableFuture.completedFuture(Protocol.HTTP1_1));
            channel.attr(REQUEST_CONTEXT_KEY).set(requestContext);
            channel.attr(EXECUTE_FUTURE_KEY).set(executeFuture);
            channel.attr(KEEP_ALIVE).set(true);
            ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
            when(ctx.channel()).thenReturn(channel);

            DefaultStreamedHttpResponse response =
                new DefaultStreamedHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, body);
            return new ResponseHandler.PublisherAdapter(response, ctx, requestContext, executeFuture);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static final class LendingResponseHandler implements SdkAsyncHttpResponseHandler {
        @Override
        public boolean consumesResponseBodySynchronously() {
            return true;
        }

        @Override
        public void onHeaders(SdkHttpResponse headers) {
        }

        @Override
        public void onStream(Publisher<ByteBuffer> stream) {
        }

        @Override
        public void onError(Throwable error) {
        }
    }
}
