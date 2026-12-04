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
import io.netty.resolver.AddressResolver;
import io.netty.resolver.AddressResolverGroup;
import io.netty.resolver.DefaultNameResolver;
import io.netty.util.concurrent.EventExecutor;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.http.async.AsyncExecuteRequest;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;

/**
 * Verifies that {@link NettyNioAsyncHttpClient.Builder#addressResolverGroup} resolves new connections and stays owned by
 * the caller.
 */
class NettyNioAsyncHttpClientAddressResolverGroupTest {
    private static WireMockServer server;

    @BeforeAll
    static void startServer() {
        server = new WireMockServer(wireMockConfig().dynamicPort());
        server.start();
        server.stubFor(any(urlPathEqualTo("/")).willReturn(aResponse().withBody("body")));
    }

    @AfterAll
    static void stopServer() {
        server.stop();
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

            assertThat(recorder.fullResponseAsString()).isEqualTo("body");
            assertThat(resolverGroup.resolversCreated.get()).isPositive();
        } finally {
            client.close();
        }
        assertThat(resolverGroup.closed.get()).isFalse();
        resolverGroup.close();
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
}
