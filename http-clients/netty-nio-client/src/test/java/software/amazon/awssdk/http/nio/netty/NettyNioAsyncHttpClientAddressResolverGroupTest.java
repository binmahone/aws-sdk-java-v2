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
import io.netty.resolver.AbstractAddressResolver;
import io.netty.resolver.AddressResolver;
import io.netty.resolver.AddressResolverGroup;
import io.netty.resolver.DefaultNameResolver;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Promise;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
 * Verifies that {@link NettyNioAsyncHttpClient.Builder#addressResolverGroup} resolves new connections and stays owned by
 * the caller.
 */
class NettyNioAsyncHttpClientAddressResolverGroupTest {
    private static WireMockServer server;
    private static WireMockServer secondServer;

    @BeforeAll
    static void startServer() {
        server = new WireMockServer(wireMockConfig().dynamicPort());
        server.start();
        server.stubFor(any(urlPathEqualTo("/")).willReturn(aResponse().withBody("body-a")));

        secondServer = new WireMockServer(wireMockConfig().dynamicPort());
        secondServer.start();
        secondServer.stubFor(any(urlPathEqualTo("/")).willReturn(aResponse().withBody("body-b")));
    }

    @AfterAll
    static void stopServer() {
        server.stop();
        secondServer.stop();
    }

    @Test
    void execute_withAddressResolverGroup_resolvesThroughItAndDoesNotCloseIt() throws Exception {
        RecordingResolverGroup resolverGroup = new RecordingResolverGroup();
        SdkAsyncHttpClient client = NettyNioAsyncHttpClient.builder()
                                                           .useNonBlockingDnsResolver(true)
                                                           .addressResolverGroup(resolverGroup)
                                                           .build();
        try {
            RecordingResponseHandler recorder = new RecordingResponseHandler();
            client.execute(AsyncExecuteRequest.builder()
                                              .request(createRequest(URI.create("http://localhost:" + server.port())))
                                              .requestContentPublisher(createProvider(""))
                                              .responseHandler(recorder)
                                              .build());
            recorder.completeFuture.get(10, TimeUnit.SECONDS);

            assertThat(recorder.fullResponseAsString()).isEqualTo("body-a");
            assertThat(resolverGroup.resolversCreated.get()).isPositive();
        } finally {
            client.close();
        }
        assertThat(resolverGroup.closed.get()).isFalse();
        resolverGroup.close();
    }

    @Test
    void execute_withRoundRobinResolverGroup_spreadsConcurrentConnectionsAcrossResolvedEndpoints() throws Exception {
        List<InetSocketAddress> backends = Arrays.asList(
            new InetSocketAddress("127.0.0.1", server.port()),
            new InetSocketAddress("127.0.0.1", secondServer.port()));
        RoundRobinBackendResolverGroup resolverGroup = new RoundRobinBackendResolverGroup(backends);

        try (SdkAsyncHttpClient client = NettyNioAsyncHttpClient.builder()
                                                                .maxConcurrency(4)
                                                                .addressResolverGroup(resolverGroup)
                                                                .build()) {
            CountDownLatch bothHeadersArrived = new CountDownLatch(2);
            CountDownLatch releaseBodies = new CountDownLatch(1);
            BarrierBodyHandler first = new BarrierBodyHandler(bothHeadersArrived, releaseBodies);
            BarrierBodyHandler second = new BarrierBodyHandler(bothHeadersArrived, releaseBodies);
            URI logicalEndpoint = URI.create("http://s3.logical-endpoint.test:80/");

            CompletableFuture<Void> f1 = client.execute(AsyncExecuteRequest.builder()
                                                                           .request(createRequest(logicalEndpoint))
                                                                           .requestContentPublisher(createProvider(""))
                                                                           .responseHandler(first)
                                                                           .build());
            CompletableFuture<Void> f2 = client.execute(AsyncExecuteRequest.builder()
                                                                           .request(createRequest(logicalEndpoint))
                                                                           .requestContentPublisher(createProvider(""))
                                                                           .responseHandler(second)
                                                                           .build());

            assertThat(bothHeadersArrived.await(10, TimeUnit.SECONDS)).isTrue();
            releaseBodies.countDown();
            f1.get(10, TimeUnit.SECONDS);
            f2.get(10, TimeUnit.SECONDS);

            Set<String> bodies = new HashSet<>(Arrays.asList(first.body.get(5, TimeUnit.SECONDS),
                                                             second.body.get(5, TimeUnit.SECONDS)));
            assertThat(bodies).containsExactlyInAnyOrder("body-a", "body-b");
        } finally {
            resolverGroup.close();
        }
    }

    private static final class RecordingResolverGroup extends AddressResolverGroup<InetSocketAddress> {
        private final AtomicInteger resolversCreated = new AtomicInteger();
        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        protected AddressResolver<InetSocketAddress> newResolver(EventExecutor executor) {
            resolversCreated.incrementAndGet();
            return new DefaultNameResolver(executor).asAddressResolver();
        }

        @Override
        public void close() {
            closed.set(true);
            super.close();
        }
    }

    private static final class RoundRobinBackendResolverGroup extends AddressResolverGroup<InetSocketAddress> {
        private final List<InetSocketAddress> backends;
        private final AtomicInteger nextIndex = new AtomicInteger();

        private RoundRobinBackendResolverGroup(List<InetSocketAddress> backends) {
            this.backends = backends;
        }

        @Override
        protected AddressResolver<InetSocketAddress> newResolver(EventExecutor executor) {
            return new AbstractAddressResolver<InetSocketAddress>(executor, InetSocketAddress.class) {
                @Override
                protected boolean doIsResolved(InetSocketAddress address) {
                    return !address.isUnresolved();
                }

                @Override
                protected void doResolve(InetSocketAddress unresolvedAddress, Promise<InetSocketAddress> promise) {
                    int idx = Math.floorMod(nextIndex.getAndIncrement(), backends.size());
                    promise.setSuccess(backends.get(idx));
                }

                @Override
                protected void doResolveAll(InetSocketAddress unresolvedAddress, Promise<List<InetSocketAddress>> promise) {
                    promise.setSuccess(Collections.unmodifiableList(backends));
                }
            };
        }
    }

    private static final class BarrierBodyHandler implements SdkAsyncHttpResponseHandler {
        private final CountDownLatch headersArrived;
        private final CountDownLatch releaseBodies;
        private final CompletableFuture<String> body = new CompletableFuture<>();
        private final StringBuilder chunks = new StringBuilder();

        private BarrierBodyHandler(CountDownLatch headersArrived, CountDownLatch releaseBodies) {
            this.headersArrived = headersArrived;
            this.releaseBodies = releaseBodies;
        }

        @Override
        public void onHeaders(SdkHttpResponse headers) {
            headersArrived.countDown();
        }

        @Override
        public void onStream(Publisher<ByteBuffer> stream) {
            stream.subscribe(new Subscriber<ByteBuffer>() {
                @Override
                public void onSubscribe(Subscription subscription) {
                    CompletableFuture.runAsync(() -> {
                        try {
                            releaseBodies.await(10, TimeUnit.SECONDS);
                            subscription.request(Long.MAX_VALUE);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            body.completeExceptionally(e);
                        }
                    });
                }

                @Override
                public void onNext(ByteBuffer byteBuffer) {
                    chunks.append(StandardCharsets.UTF_8.decode(byteBuffer));
                }

                @Override
                public void onError(Throwable t) {
                    body.completeExceptionally(t);
                }

                @Override
                public void onComplete() {
                    body.complete(chunks.toString());
                }
            });
        }

        @Override
        public void onError(Throwable error) {
            body.completeExceptionally(error);
        }
    }
}
