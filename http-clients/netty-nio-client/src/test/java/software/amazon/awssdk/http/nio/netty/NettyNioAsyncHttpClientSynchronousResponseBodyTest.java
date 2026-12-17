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
import static software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClientTestUtils.createProvider;
import static software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClientTestUtils.createRequest;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
 * Verifies end-to-end socket buffer lending on {@link NettyNioAsyncHttpClient} when a handler opts into synchronous response
 * body consumption.
 */
class NettyNioAsyncHttpClientSynchronousResponseBodyTest {
    private static final int BODY_SIZE = 64 * 1024;
    private static final byte[] EXPECTED_BODY = new byte[BODY_SIZE];
    private static WireMockServer server;

    @BeforeAll
    static void startServer() {
        new Random(42).nextBytes(EXPECTED_BODY);
        server = new WireMockServer(wireMockConfig().dynamicPort());
        server.start();
        server.stubFor(any(urlPathEqualTo("/")).willReturn(aResponse().withStatus(200).withBody(EXPECTED_BODY)));
    }

    @AfterAll
    static void stopServer() {
        server.stop();
    }

    @Test
    void execute_whenHandlerConsumesSynchronously_lendsDirectNettyBuffersAcrossKeepAliveRequests() throws Exception {
        try (SdkAsyncHttpClient client = NettyNioAsyncHttpClient.builder().build()) {
            BufferKindRecordingHandler first = download(client, true);
            BufferKindRecordingHandler second = download(client, true);

            assertThat(first.directChunks.get()).isPositive();
            assertThat(first.heapChunks.get()).isZero();
            assertThat(first.receivedBytes()).isEqualTo(EXPECTED_BODY);

            assertThat(second.directChunks.get()).isPositive();
            assertThat(second.heapChunks.get()).isZero();
            assertThat(second.receivedBytes()).isEqualTo(EXPECTED_BODY);
        }
    }

    @Test
    void execute_whenHandlerUsesDefault_deliversHeapCopies() throws Exception {
        try (SdkAsyncHttpClient client = NettyNioAsyncHttpClient.builder().build()) {
            BufferKindRecordingHandler recorded = download(client, false);

            assertThat(recorded.heapChunks.get()).isPositive();
            assertThat(recorded.directChunks.get()).isZero();
            assertThat(recorded.receivedBytes()).isEqualTo(EXPECTED_BODY);
        }
    }

    private static BufferKindRecordingHandler download(SdkAsyncHttpClient client, boolean synchronous) throws Exception {
        BufferKindRecordingHandler handler = new BufferKindRecordingHandler(synchronous);
        CompletableFuture<Void> executeFuture =
            client.execute(AsyncExecuteRequest.builder()
                                              .request(createRequest(URI.create("http://localhost:" + server.port())))
                                              .requestContentPublisher(createProvider(""))
                                              .responseHandler(handler)
                                              .build());
        executeFuture.get(15, TimeUnit.SECONDS);
        handler.completed.get(15, TimeUnit.SECONDS);
        return handler;
    }

    private static final class BufferKindRecordingHandler implements SdkAsyncHttpResponseHandler {
        private final boolean synchronous;
        private final CompletableFuture<Void> completed = new CompletableFuture<>();
        private final AtomicInteger directChunks = new AtomicInteger();
        private final AtomicInteger heapChunks = new AtomicInteger();
        private final ByteArrayOutputStream copied = new ByteArrayOutputStream(BODY_SIZE);

        private BufferKindRecordingHandler(boolean synchronous) {
            this.synchronous = synchronous;
        }

        @Override
        public boolean consumesResponseBodySynchronously() {
            return synchronous;
        }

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
                    if (byteBuffer.isDirect()) {
                        directChunks.incrementAndGet();
                    } else {
                        heapChunks.incrementAndGet();
                    }
                    byte[] chunk = new byte[byteBuffer.remaining()];
                    byteBuffer.get(chunk);
                    copied.write(chunk, 0, chunk.length);
                }

                @Override
                public void onError(Throwable t) {
                    completed.completeExceptionally(t);
                }

                @Override
                public void onComplete() {
                    completed.complete(null);
                }
            });
        }

        @Override
        public void onError(Throwable error) {
            completed.completeExceptionally(error);
        }

        private byte[] receivedBytes() {
            return copied.toByteArray();
        }
    }
}
