/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.ai.guardrail;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.apache.camel.util.concurrent.ThreadType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * With virtual threads the Camel pool is one thread per task, bounded by its queue size only: the guardrail must still
 * run at most {@code concurrency} calls, reject a call beyond {@code concurrency + queueCapacity} at once, and fail a
 * waiting call closed when the route stops.
 */
@Isolated
class AiGuardrailVirtualThreadsTest extends CamelTestSupport {

    private static final String VIRTUAL_THREADS_PROPERTY = "camel.threads.virtual.enabled";
    private static String previousVirtualThreadsProperty;

    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicInteger running = new AtomicInteger();
    private final AtomicInteger maxRunning = new AtomicInteger();
    private final AtomicBoolean virtual = new AtomicBoolean(true);

    @BeforeAll
    static void enableVirtualThreads() throws Exception {
        previousVirtualThreadsProperty = System.getProperty(VIRTUAL_THREADS_PROPERTY);
        System.setProperty(VIRTUAL_THREADS_PROPERTY, "true");
        resetThreadType();
    }

    @AfterAll
    static void restoreVirtualThreads() throws Exception {
        if (previousVirtualThreadsProperty == null) {
            System.clearProperty(VIRTUAL_THREADS_PROPERTY);
        } else {
            System.setProperty(VIRTUAL_THREADS_PROPERTY, previousVirtualThreadsProperty);
        }
        resetThreadType();
    }

    private static void resetThreadType() throws Exception {
        Field field = ThreadType.class.getDeclaredField("current");
        field.setAccessible(true);
        field.set(null, null);
    }

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("ai-guardrail:hold?type=input&tags=hold&concurrency=2&queueCapacity=1&implicitSuccess=true")
                        .routeId("hold")
                        .process(e -> {
                            virtual.compareAndSet(true, Thread.currentThread().isVirtual());
                            maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                            try {
                                release.await(10, TimeUnit.SECONDS);
                            } finally {
                                running.decrementAndGet();
                            }
                        });
            }
        };
    }

    private AiGuardrailResult run() {
        return AiGuardrailExecutor.execute(context, List.of("hold"), AiGuardrailType.input, AiGuardrailRequest.of("q"));
    }

    private AiGuardrailConsumer holdConsumer() {
        return (AiGuardrailConsumer) context.getRoute("hold").getConsumer();
    }

    @Test
    void boundsHoldWithVirtualThreads() throws Exception {
        ExecutorService callers = Executors.newFixedThreadPool(3);
        try {
            List<Future<AiGuardrailResult>> admitted = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                admitted.add(callers.submit(this::run));
            }
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(running).hasValue(2));
            await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> holdConsumer().getPool().slots().availablePermits() == 0);

            AiGuardrailResult rejected = run();
            assertThat(rejected).isInstanceOf(AiGuardrailResult.Fatal.class);
            assertThat(((AiGuardrailResult.Fatal) rejected).message()).contains("was rejected");
            // rejected while the admitted calls still hold their slots: it did not wait for one
            assertThat(admitted).noneMatch(Future::isDone);
            assertThat(running).hasValue(2);

            release.countDown();
            for (Future<AiGuardrailResult> call : admitted) {
                assertThat(call.get(10, TimeUnit.SECONDS)).isInstanceOf(AiGuardrailResult.Success.class);
            }
            assertThat(maxRunning).hasValue(2);
            assertThat(virtual).as("the route ran on virtual threads").isTrue();
            assertThat(holdConsumer().getRejectedCount()).isEqualTo(1);
        } finally {
            release.countDown();
            callers.shutdownNow();
        }
    }

    @Test
    void waitingCallFailsClosedWhenTheRouteStops() throws Exception {
        ExecutorService callers = Executors.newFixedThreadPool(3);
        try {
            List<Future<AiGuardrailResult>> calls = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                calls.add(callers.submit(this::run));
            }
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(running).hasValue(2));
            await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> holdConsumer().getPool().slots().availablePermits() == 0);
            holdConsumer().stop();
            List<String> messages = new ArrayList<>();
            for (Future<AiGuardrailResult> call : calls) {
                AiGuardrailResult result = call.get(10, TimeUnit.SECONDS);
                assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
                messages.add(((AiGuardrailResult.Fatal) result).message());
            }
            // the waiting call is stopped, the running ones are interrupted
            assertThat(messages).contains("Guardrail 'hold' was stopped");
        } finally {
            release.countDown();
            callers.shutdownNow();
        }
    }
}
