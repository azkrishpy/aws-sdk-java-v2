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

package software.amazon.awssdk.http.auth.aws.internal.signer.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

class InMemoryPublisherTest {

    private static List<ByteBuffer> chunks(int count) {
        List<ByteBuffer> data = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            data.add(ByteBuffer.wrap(("chunk-" + i).getBytes(StandardCharsets.UTF_8)));
        }
        return data;
    }

    /**
     * Reproduces the live-lock fixed by gating {@code fulfillDemand()} with an acquire-or-return CAS.
     *
     * <p>A conformant subscriber is allowed to call {@link Subscription#request(long)} synchronously from
     * within {@link Subscriber#onNext} (Reactive Streams Rule 3.3). {@code ByteBufferStoringSubscriber},
     * used by the CRT async HTTP client, does exactly this. With the previous "spin until acquired"
     * implementation of {@code fulfillDemand()}, the re-entrant request could never win the {@code sending}
     * CAS (the outer frame held it while parked in {@code onNext}), yet {@code demand > 0} kept the loop
     * spinning forever on the same thread, hanging the calling thread.
     *
     * <p>The preemptive timeout turns that hang into a test failure rather than an indefinite block.
     */
    @Test
    void subscriberThatReRequestsFromOnNext_deliversAllElementsWithoutLiveLock() {
        List<ByteBuffer> data = chunks(8);

        AtomicInteger received = new AtomicInteger(0);
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicBoolean errored = new AtomicBoolean(false);

        InMemoryPublisher publisher = new InMemoryPublisher(data);

        assertTimeoutPreemptively(Duration.ofSeconds(10), () ->
            publisher.subscribe(new Subscriber<ByteBuffer>() {
                private Subscription subscription;

                @Override
                public void onSubscribe(Subscription s) {
                    this.subscription = s;
                    s.request(1);
                }

                @Override
                public void onNext(ByteBuffer byteBuffer) {
                    received.incrementAndGet();
                    // Synchronous re-request from within onNext - the case that previously live-locked.
                    subscription.request(1);
                }

                @Override
                public void onError(Throwable t) {
                    errored.set(true);
                }

                @Override
                public void onComplete() {
                    completed.set(true);
                }
            }));

        assertThat(received.get()).isEqualTo(8);
        assertThat(completed.get()).isTrue();
        assertThat(errored.get()).isFalse();
    }
}
