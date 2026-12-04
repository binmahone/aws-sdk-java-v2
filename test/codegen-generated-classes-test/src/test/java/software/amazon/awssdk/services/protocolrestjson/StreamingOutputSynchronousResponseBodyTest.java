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

package software.amazon.awssdk.services.protocolrestjson;

import static org.assertj.core.api.Assertions.assertThat;

import io.reactivex.Flowable;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.async.SdkPublisher;
import software.amazon.awssdk.http.SdkHttpFullResponse;
import software.amazon.awssdk.http.async.AsyncExecuteRequest;
import software.amazon.awssdk.http.async.SdkAsyncHttpClient;
import software.amazon.awssdk.http.async.SdkAsyncHttpResponseHandler;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.protocolrestjson.model.StreamingOutputOperationResponse;

/**
 * Verifies the value of {@link SdkAsyncHttpResponseHandler#consumesResponseBodySynchronously()} that an HTTP client sees
 * for a streaming operation of a generated async client.
 */
class StreamingOutputSynchronousResponseBodyTest {

    @Test
    void streamingOutputOperation_whenTransformerConsumesSynchronously_httpClientMayLendBuffers() throws Exception {
        assertThat(flagSeenByHttpClient(new DrainingTransformer(true))).isTrue();
    }

    @Test
    void streamingOutputOperation_whenTransformerUsesDefault_httpClientMustNotLendBuffers() throws Exception {
        assertThat(flagSeenByHttpClient(new DrainingTransformer(false))).isFalse();
    }

    @Test
    void streamingOutputOperation_withToBytes_httpClientMustNotLendBuffers() throws Exception {
        assertThat(flagSeenByHttpClient(AsyncResponseTransformer.toBytes())).isFalse();
    }

    private static Boolean flagSeenByHttpClient(AsyncResponseTransformer<StreamingOutputOperationResponse, ?> transformer)
        throws Exception {
        AtomicReference<Boolean> seen = new AtomicReference<>();
        SdkAsyncHttpClient httpClient = new SdkAsyncHttpClient() {
            @Override
            public CompletableFuture<Void> execute(AsyncExecuteRequest request) {
                SdkAsyncHttpResponseHandler handler = request.responseHandler();
                handler.onHeaders(SdkHttpFullResponse.builder().statusCode(200).build());
                handler.onStream(subscriber -> {
                    seen.set(handler.consumesResponseBodySynchronously());
                    Flowable.just(ByteBuffer.wrap(new byte[] {1, 2, 3})).subscribe(subscriber);
                });
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void close() {
            }
        };
        try (ProtocolRestJsonAsyncClient client =
                 ProtocolRestJsonAsyncClient.builder()
                                            .region(Region.US_EAST_1)
                                            .credentialsProvider(StaticCredentialsProvider.create(
                                                AwsBasicCredentials.create("akid", "skid")))
                                            .httpClient(httpClient)
                                            .build()) {
            client.streamingOutputOperation(r -> { }, transformer).get(10, TimeUnit.SECONDS);
        }
        return seen.get();
    }

    private static final class DrainingTransformer
        implements AsyncResponseTransformer<StreamingOutputOperationResponse, Void> {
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
        public void onResponse(StreamingOutputOperationResponse response) {
        }

        @Override
        public void onStream(SdkPublisher<ByteBuffer> publisher) {
            publisher.subscribe(new Subscriber<ByteBuffer>() {
                @Override
                public void onSubscribe(Subscription subscription) {
                    subscription.request(Long.MAX_VALUE);
                }

                @Override
                public void onNext(ByteBuffer byteBuffer) {
                }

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
}
