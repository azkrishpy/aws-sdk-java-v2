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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import software.amazon.awssdk.utils.async.ByteBufferStoringSubscriber;
import software.amazon.awssdk.utils.async.ByteBufferStoringSubscriber.TransferResult;

class InMemoryPublisherTest {

    private static List<ByteBuffer> chunks(int count) {
        List<ByteBuffer> data = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            data.add(ByteBuffer.wrap(("chunk-" + i + ";").getBytes(UTF_8)));
        }
        return data;
    }

    private static String contentOf(List<ByteBuffer> chunks) {
        StringBuilder sb = new StringBuilder();
        chunks.forEach(b -> sb.append(UTF_8.decode(b.duplicate())));
        return sb.toString();
    }

    /**
     * Reproduces the live-lock fixed by gating {@code fulfillDemand()} with an acquire-or-return CAS, using the
     * <em>actual</em> consumer that exposed the bug: {@link ByteBufferStoringSubscriber}, driven exactly the way the
     * CRT HTTP client's {@code CrtRequestBodyAdapter.sendRequestBody} drives it (subscribe once, then repeatedly
     * {@code transferTo} a buffer until {@code END_OF_STREAM}).
     *
     * <p>{@link ByteBufferStoringSubscriber} calls {@link Subscription#request(long)} synchronously from within
     * {@link Subscriber#onNext} (via {@code maybeRequestMore}) - permitted by Reactive Streams Rule 3.3. With the
     * previous "spin until acquired" {@code fulfillDemand()}, that re-entrant request could never win the
     * {@code sending} CAS while the outer frame held it parked in {@code onNext}, yet {@code demand > 0} kept the
     * loop spinning forever on the calling thread - hanging {@code subscribe()} itself.
     *
     * <p>The {@code minimumBytesBuffered} is set well above the total payload so the subscriber re-requests on every
     * {@code onNext}, which is the condition that triggered the hang. The preemptive timeout turns a regression back
     * into a failing (rather than indefinitely hanging) test.
     */
    @Test
    void crtStyleSubscriberDrainsAllData_withoutLiveLock() {
        List<ByteBuffer> data = chunks(8);
        String expected = contentOf(data);

        // Larger than the whole payload, so maybeRequestMore() re-requests inside every onNext (the hang condition).
        ByteBufferStoringSubscriber subscriber = new ByteBufferStoringSubscriber(1024 * 1024);
        InMemoryPublisher publisher = new InMemoryPublisher(data);

        String received = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            // CrtRequestBodyAdapter subscribes the ByteBufferStoringSubscriber exactly once.
            // On the buggy publisher this call never returns (single-thread live-lock).
            publisher.subscribe(subscriber);

            // Then it pulls bytes synchronously, like sendRequestBody(bodyBytesOut) does.
            StringBuilder sb = new StringBuilder();
            ByteBuffer out = ByteBuffer.allocate(16);
            TransferResult result;
            do {
                out.clear();
                result = subscriber.transferTo(out);
                out.flip();
                byte[] bytes = new byte[out.remaining()];
                out.get(bytes);
                sb.append(new String(bytes, UTF_8));
            } while (result != TransferResult.END_OF_STREAM);
            return sb.toString();
        });

        assertThat(received).isEqualTo(expected);
    }
}
