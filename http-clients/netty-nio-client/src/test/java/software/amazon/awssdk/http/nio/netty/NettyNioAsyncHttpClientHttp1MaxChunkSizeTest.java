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

package software.amazon.awssdk.http.nio.netty;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClientTestUtils.createProvider;
import static software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClientTestUtils.createRequest;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.http.async.AsyncExecuteRequest;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;
import software.amazon.awssdk.http.async.SdkAsyncHttpResponseHandler;

/**
 * Verifies that {@link NettyNioAsyncHttpClient.Builder#http1MaxChunkSize(Integer)} bounds the HTTP/1.1 response body
 * buffers delivered to the response handler.
 */
class NettyNioAsyncHttpClientHttp1MaxChunkSizeTest {
    private static final int BODY_SIZE = 8 * 1024 * 1024;
    private static final byte[] BODY = new byte[BODY_SIZE];
    private static WireMockServer server;

    @BeforeAll
    static void startServer() {
        new Random(0).nextBytes(BODY);
        server = new WireMockServer(wireMockConfig().dynamicPort());
        server.start();
        server.stubFor(any(urlPathEqualTo("/")).willReturn(aResponse().withBody(BODY)));
    }

    @AfterAll
    static void stopServer() {
        server.stop();
    }

    @Test
    void execute_withDefaultChunkSize_deliversChunksOfAtMost8192Bytes() throws Exception {
        try (SdkAsyncHttpClient client = NettyNioAsyncHttpClient.builder().build()) {
            ChunkRecordingHandler handler = download(client);

            assertThat(handler.totalBytes.get()).isEqualTo(BODY_SIZE);
            assertThat(handler.largestChunk.get()).isLessThanOrEqualTo(8192);
        }
    }

    @Test
    void execute_withLargerChunkSize_deliversChunksLargerThanTheDefaultButWithinTheLimit() throws Exception {
        try (SdkAsyncHttpClient client = NettyNioAsyncHttpClient.builder().http1MaxChunkSize(65536).build()) {
            ChunkRecordingHandler handler = download(client);

            assertThat(handler.totalBytes.get()).isEqualTo(BODY_SIZE);
            assertThat(handler.largestChunk.get()).isGreaterThan(8192).isLessThanOrEqualTo(65536);
        }
    }

    @Test
    void http1MaxChunkSize_whenNotPositive_throwsIllegalArgumentException() {
        assertThatThrownBy(() -> NettyNioAsyncHttpClient.builder().http1MaxChunkSize(0))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("http1MaxChunkSize");
    }

    private static ChunkRecordingHandler download(SdkAsyncHttpClient client) throws Exception {
        ChunkRecordingHandler handler = new ChunkRecordingHandler();
        client.execute(AsyncExecuteRequest.builder()
                                          .request(createRequest(URI.create("http://localhost:" + server.port())))
                                          .requestContentPublisher(createProvider(""))
                                          .responseHandler(handler)
                                          .build());
        handler.complete.get(30, TimeUnit.SECONDS);
        return handler;
    }

    private static final class ChunkRecordingHandler implements SdkAsyncHttpResponseHandler {
        private final CompletableFuture<Void> complete = new CompletableFuture<>();
        private final AtomicLong totalBytes = new AtomicLong();
        private final AtomicInteger largestChunk = new AtomicInteger();

        @Override
        public void onHeaders(SdkHttpResponse headers) {
        }

        @Override
        public void onStream(Publisher<ByteBuffer> stream) {
            stream.subscribe(new Subscriber<ByteBuffer>() {
                @Override
                public void onSubscribe(Subscription subscription) {
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(ByteBuffer byteBuffer) {
                    totalBytes.addAndGet(byteBuffer.remaining());
                    largestChunk.accumulateAndGet(byteBuffer.remaining(), Math::max);
                }

                @Override
                public void onError(Throwable t) {
                    complete.completeExceptionally(t);
                }

                @Override
                public void onComplete() {
                    complete.complete(null);
                }
            });
        }

        @Override
        public void onError(Throwable error) {
            complete.completeExceptionally(error);
        }
    }
}
