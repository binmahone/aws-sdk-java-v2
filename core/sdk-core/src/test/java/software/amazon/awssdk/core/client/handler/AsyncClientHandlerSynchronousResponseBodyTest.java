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

package software.amazon.awssdk.core.client.handler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.reactivex.Flowable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import software.amazon.awssdk.core.SdkRequest;
import software.amazon.awssdk.core.SdkResponse;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.async.AsyncResponseTransformerUtils;
import software.amazon.awssdk.core.async.DrainingSubscriber;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.core.async.listener.AsyncResponseTransformerListener;
import software.amazon.awssdk.core.client.config.SdkClientConfiguration;
import software.amazon.awssdk.core.client.config.SdkClientOption;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.core.http.HttpResponseHandler;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.core.protocol.VoidSdkResponse;
import software.amazon.awssdk.core.runtime.transform.Marshaller;
import software.amazon.awssdk.http.SdkHttpFullResponse;
import software.amazon.awssdk.http.async.AsyncExecuteRequest;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;
import software.amazon.awssdk.http.async.SdkAsyncHttpResponseHandler;
import software.amazon.awssdk.retries.DefaultRetryStrategy;
import utils.HttpTestUtils;
import utils.ValidSdkObjects;

/**
 * Verifies the value of {@link SdkAsyncHttpResponseHandler#consumesResponseBodySynchronously()} that an HTTP client sees
 * through the complete async response handler chain built by {@link SdkAsyncClientHandler}.
 */
class AsyncClientHandlerSynchronousResponseBodyTest {
    private final SdkRequest request = mock(SdkRequest.class);
    private final Marshaller<SdkRequest> marshaller = mock(Marshaller.class);
    private final HttpResponseHandler<SdkResponse> responseHandler = mock(HttpResponseHandler.class);
    private final HttpResponseHandler<SdkServiceException> errorResponseHandler = mock(HttpResponseHandler.class);
    private final SdkAsyncHttpClient httpClient = mock(SdkAsyncHttpClient.class);

    @BeforeEach
    void setUp() throws Exception {
        when(request.overrideConfiguration()).thenReturn(Optional.empty());
        when(marshaller.marshall(any(SdkRequest.class))).thenReturn(ValidSdkObjects.sdkHttpFullRequest().build());
        when(responseHandler.handle(any(), any())).thenReturn(VoidSdkResponse.builder().build());
        when(errorResponseHandler.handle(any(), any()))
            .thenReturn(SdkServiceException.builder().statusCode(500).message("failure").build());
    }

    @Test
    void execute_whenTransformerConsumesSynchronously_httpClientMayLendBuffers() throws Exception {
        Observation observation = execute(200, new DrainingTransformer(true), Collections.emptyList());

        assertThat(observation.atSubscription).isTrue();
    }

    @Test
    void execute_whenTransformerIsWrappedForEndOfStreamLikeGeneratedClients_httpClientMayLendBuffers() throws Exception {
        AsyncResponseTransformer<SdkResponse, Void> wrapped =
            AsyncResponseTransformerUtils.wrapWithEndOfStreamFuture(new DrainingTransformer(true)).left();

        Observation observation = execute(200, wrapped, Collections.emptyList());

        assertThat(observation.atSubscription).isTrue();
    }

    @Test
    void execute_whenTransformerIsWrappedWithDefaultListener_httpClientMustNotLendBuffers() throws Exception {
        AsyncResponseTransformer<SdkResponse, Void> wrapped =
            AsyncResponseTransformerListener.wrap(new DrainingTransformer(true),
                                                  new AsyncResponseTransformerListener<SdkResponse>() {
                                                  });

        Observation observation = execute(200, wrapped, Collections.emptyList());

        assertThat(observation.atSubscription).isFalse();
    }

    @Test
    void execute_whenTransformerUsesDefault_httpClientMustNotLendBuffers() throws Exception {
        Observation observation = execute(200, new DrainingTransformer(false), Collections.emptyList());

        assertThat(observation.atSubscription).isFalse();
    }

    @Test
    void execute_beforeResponseHeaders_httpClientMustNotLendBuffers() throws Exception {
        Observation observation = execute(200, new DrainingTransformer(true), Collections.emptyList());

        assertThat(observation.beforeHeaders).isFalse();
    }

    @Test
    void execute_whenInterceptorReplacesResponsePublisher_httpClientMustNotLendBuffers() throws Exception {
        Observation observation = execute(200, new DrainingTransformer(true),
                                          Collections.singletonList(new ResponsePublisherInterceptor(true)));

        assertThat(observation.atSubscription).isFalse();
    }

    @Test
    void execute_whenInterceptorKeepsResponsePublisher_httpClientMayLendBuffers() throws Exception {
        Observation observation = execute(200, new DrainingTransformer(true),
                                          Collections.singletonList(new ResponsePublisherInterceptor(false)));

        assertThat(observation.atSubscription).isTrue();
    }

    @Test
    void execute_whenResponseIsError_httpClientMustNotLendBuffers() throws Exception {
        Observation observation = execute(500, new DrainingTransformer(true), Collections.emptyList());

        assertThat(observation.atSubscription).isFalse();
    }

    private Observation execute(int statusCode,
                                AsyncResponseTransformer<SdkResponse, Void> transformer,
                                List<ExecutionInterceptor> interceptors) throws Exception {
        Observation observation = new Observation();
        when(httpClient.execute(any(AsyncExecuteRequest.class))).thenAnswer(invocation -> {
            SdkAsyncHttpResponseHandler handler = invocation.getArgument(0, AsyncExecuteRequest.class).responseHandler();
            observation.beforeHeaders = handler.consumesResponseBodySynchronously();
            handler.onHeaders(SdkHttpFullResponse.builder().statusCode(statusCode).build());
            // HTTP clients read the value when the body is subscribed to, after onStream has run through the chain.
            handler.onStream(subscriber -> {
                observation.atSubscription = handler.consumesResponseBodySynchronously();
                Flowable.just(ByteBuffer.wrap(new byte[] {1, 2, 3})).subscribe(subscriber);
            });
            return CompletableFuture.completedFuture(null);
        });

        SdkClientConfiguration config =
            HttpTestUtils.testClientConfiguration().toBuilder()
                         .option(SdkClientOption.ASYNC_HTTP_CLIENT, httpClient)
                         .option(SdkClientOption.RETRY_STRATEGY, DefaultRetryStrategy.doNotRetry())
                         .option(SdkClientOption.EXECUTION_INTERCEPTORS, new ArrayList<>(interceptors))
                         .build();
        ClientExecutionParams<SdkRequest, SdkResponse> params =
            new ClientExecutionParams<SdkRequest, SdkResponse>().withInput(request)
                                                                 .withMarshaller(marshaller)
                                                                 .withResponseHandler(responseHandler)
                                                                 .withErrorResponseHandler(errorResponseHandler);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        new SdkAsyncClientHandler(config).execute(params, transformer)
                                         .handle((r, t) -> {
                                             failure.set(t);
                                             return null;
                                         })
                                         .get(10, TimeUnit.SECONDS);
        if (statusCode < 300) {
            assertThat(failure.get()).isNull();
        } else {
            assertThat(failure.get()).hasRootCauseInstanceOf(SdkServiceException.class);
        }
        assertThat(observation.atSubscription).isNotNull();
        return observation;
    }

    private static final class Observation {
        private volatile Boolean beforeHeaders;
        private volatile Boolean atSubscription;
    }

    private static final class DrainingTransformer implements AsyncResponseTransformer<SdkResponse, Void> {
        private final boolean consumesSynchronously;
        private volatile CompletableFuture<Void> future;

        private DrainingTransformer(boolean consumesSynchronously) {
            this.consumesSynchronously = consumesSynchronously;
        }

        @Override
        public boolean consumesResponseBodySynchronously() {
            return consumesSynchronously;
        }

        @Override
        public CompletableFuture<Void> prepare() {
            future = new CompletableFuture<>();
            return future;
        }

        @Override
        public void onResponse(SdkResponse response) {
        }

        @Override
        public void onStream(SdkPublisher<ByteBuffer> publisher) {
            publisher.subscribe(new DrainingSubscriber<ByteBuffer>() {
                @Override
                public void onError(Throwable t) {
                    future.completeExceptionally(t);
                }

                @Override
                public void onComplete() {
                    future.complete(null);
                }
            });
        }

        @Override
        public void exceptionOccurred(Throwable error) {
            future.completeExceptionally(error);
        }
    }

    private static final class ResponsePublisherInterceptor implements ExecutionInterceptor {
        private final boolean replace;

        private ResponsePublisherInterceptor(boolean replace) {
            this.replace = replace;
        }

        @Override
        public Optional<Publisher<ByteBuffer>> modifyAsyncHttpResponseContent(Context.ModifyHttpResponse context,
                                                                             ExecutionAttributes executionAttributes) {
            if (!replace) {
                return context.responsePublisher();
            }
            Publisher<ByteBuffer> original = context.responsePublisher().get();
            return Optional.of(subscriber -> original.subscribe(subscriber));
        }
    }
}
