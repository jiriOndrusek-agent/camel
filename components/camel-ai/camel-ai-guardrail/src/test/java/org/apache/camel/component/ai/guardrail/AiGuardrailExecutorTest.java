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

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.camel.Exchange;
import org.apache.camel.Processor;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.spi.Registry;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.junit.jupiter.api.Test;

import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.MESSAGE;
import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.OUTCOME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class AiGuardrailExecutorTest extends CamelTestSupport {

    private final CountDownLatch busyEntered = new CountDownLatch(1);
    private final CountDownLatch busyRelease = new CountDownLatch(1);
    private final CountDownLatch stoppingEntered = new CountDownLatch(1);
    private final CountDownLatch stoppingRelease = new CountDownLatch(1);
    private final CountDownLatch drainingEntered = new CountDownLatch(1);
    private final CountDownLatch drainingRelease = new CountDownLatch(1);
    private final AtomicInteger flakyCalls = new AtomicInteger();

    // fails every first attempt, so the first redelivery succeeds
    private Processor flaky() {
        return e -> {
            if (flakyCalls.getAndIncrement() % 2 == 0) {
                throw new IllegalStateException("flaky backend");
            }
        };
    }

    @Override
    protected void bindToRegistry(Registry registry) {
        CircuitBreaker open = CircuitBreaker.ofDefaults("open");
        open.transitionToForcedOpenState();
        registry.bind("openBreaker", open);
    }

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("ai-guardrail:pass?type=input&tags=pass").routeId("pass")
                        .log("checked")
                        .setHeader(OUTCOME, constant("success"));

                // no outcome: fatal, unless the route opts in to implicitSuccess
                from("ai-guardrail:no-outcome?type=input&tags=no-outcome")
                        .log("checked");
                from("ai-guardrail:implicit?type=input&tags=implicit&implicitSuccess=true")
                        .log("checked");

                // an HTTP-like step replaces the body, with no outcome: the text must stay unchanged
                from("ai-guardrail:http-like?type=input&tags=http&implicitSuccess=true")
                        .setBody(constant("{\"status\":200}"));

                from("ai-guardrail:upper?type=input&tags=rewrite")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("!"));

                from("ai-guardrail:emptied?type=input&tags=rewrite-no-body")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .setBody(constant(null));

                from("ai-guardrail:reject?type=input&tags=failure")
                        .setHeader(OUTCOME, constant("failure"))
                        .setHeader(MESSAGE, constant("SSN is not allowed"));

                from("ai-guardrail:stop?type=output&tags=fatal")
                        .setHeader(OUTCOME, constant("Fatal"))
                        .setHeader(MESSAGE, constant("Answer is fatal"));

                from("ai-guardrail:broken?type=input&tags=error")
                        .throwException(new IllegalStateException("backend down"));

                // the route handles its own exception: with no outcome it must fail closed, also with implicitSuccess
                from("ai-guardrail:handled?type=input&tags=handled&implicitSuccess=true")
                        .onException(Exception.class).handled(true).end()
                        .throwException(new IllegalStateException("backend down"));
                from("ai-guardrail:dlc?type=input&tags=dlc&implicitSuccess=true")
                        .errorHandler(deadLetterChannel("mock:dlc"))
                        .throwException(new IllegalStateException("backend down"));
                from("ai-guardrail:caught?type=input&tags=caught&implicitSuccess=true")
                        .doTry()
                            .throwException(new IllegalStateException("backend down"))
                        .doCatch(Exception.class)
                            .log("ignored")
                        .end();
                // an exception handled by the error handler is fatal whatever the outcome
                from("ai-guardrail:handled-failure?type=input&tags=handled-failure")
                        .onException(Exception.class).handled(true)
                            .setHeader(OUTCOME, constant("failure"))
                            .setHeader(MESSAGE, constant("backend down, rejected"))
                        .end()
                        .throwException(new IllegalStateException("backend down"));
                from("ai-guardrail:success-handled?type=input&tags=success-handled")
                        .onException(Exception.class).handled(true).end()
                        .setHeader(OUTCOME, constant("success"))
                        .throwException(new IllegalStateException("backend down"));
                from("ai-guardrail:success-dlc?type=input&tags=success-dlc")
                        .errorHandler(deadLetterChannel("mock:dlc"))
                        .setHeader(OUTCOME, constant("success"))
                        .throwException(new IllegalStateException("backend down"));
                // doCatch turns an exception into an outcome
                from("ai-guardrail:caught-failure?type=input&tags=caught-failure")
                        .doTry()
                            .throwException(new IllegalStateException("backend down"))
                        .doCatch(Exception.class)
                            .setHeader(OUTCOME, constant("failure"))
                            .setHeader(MESSAGE, constant("backend down, rejected"))
                        .end();

                // never started: registered, so its tag fails closed until it starts
                from("ai-guardrail:lazy?type=input&tags=lazy").routeId("lazy").autoStartup(false)
                        .setHeader(OUTCOME, constant("success"));
                from("ai-guardrail:eager?type=input&tags=lazy")
                        .setHeader(OUTCOME, constant("success"));

                // a failure handled with no outcome: a handler that also drops the caught exception
                from("ai-guardrail:handled-dropped?type=input&tags=handled-dropped&implicitSuccess=true")
                        .onException(Exception.class).handled(true).removeProperty(Exchange.EXCEPTION_CAUGHT).end()
                        .throwException(new IllegalStateException("backend down"));
                from("ai-guardrail:continued?type=input&tags=continued&implicitSuccess=true")
                        .onException(Exception.class).continued(true).end()
                        .throwException(new IllegalStateException("backend down"));

                // redeliveries: a recovered failure looks like a handled one, so only an explicit outcome passes
                from("ai-guardrail:redelivered?type=input&tags=redelivered&implicitSuccess=true")
                        .errorHandler(defaultErrorHandler().maximumRedeliveries(2).redeliveryDelay(0))
                        .process(flaky());
                from("ai-guardrail:redelivered-dlc?type=input&tags=redelivered-dlc&implicitSuccess=true")
                        .errorHandler(deadLetterChannel("mock:dlc").maximumRedeliveries(2).redeliveryDelay(0))
                        .process(flaky());
                from("ai-guardrail:redelivered-success?type=input&tags=redelivered-success")
                        .errorHandler(defaultErrorHandler().maximumRedeliveries(2).redeliveryDelay(0))
                        .process(flaky())
                        .setHeader(OUTCOME, constant("success"));
                from("ai-guardrail:redelivered-dlc-success?type=input&tags=redelivered-dlc-success")
                        .errorHandler(deadLetterChannel("mock:dlc").maximumRedeliveries(2).redeliveryDelay(0))
                        .process(flaky())
                        .setHeader(OUTCOME, constant("success"));
                from("ai-guardrail:exhausted?type=input&tags=exhausted&implicitSuccess=true")
                        .onException(Exception.class).maximumRedeliveries(2).redeliveryDelay(0).handled(true).end()
                        .throwException(new IllegalStateException("backend down"));
                from("ai-guardrail:dlc-exhausted?type=input&tags=dlc-exhausted&implicitSuccess=true")
                        .errorHandler(deadLetterChannel("mock:dlc").maximumRedeliveries(2).redeliveryDelay(0))
                        .throwException(new IllegalStateException("backend down"));
                // a redelivery succeeds, then a later step fails and is handled
                from("ai-guardrail:redelivered-caught?type=input&tags=redelivered-caught&implicitSuccess=true")
                        .errorHandler(defaultErrorHandler().maximumRedeliveries(2).redeliveryDelay(0))
                        .process(flaky())
                        .doTry()
                            .throwException(new IllegalArgumentException("backend down"))
                        .doCatch(Exception.class)
                            .log("ignored")
                        .end();
                from("ai-guardrail:redelivered-handled?type=input&tags=redelivered-handled&implicitSuccess=true")
                        .errorHandler(defaultErrorHandler().maximumRedeliveries(2).redeliveryDelay(0))
                        .onException(IllegalArgumentException.class).maximumRedeliveries(0).handled(true).end()
                        .process(flaky())
                        .throwException(new IllegalArgumentException("backend down"));
                // a failure is caught, then a later step succeeds on redelivery
                from("ai-guardrail:caught-redelivered?type=input&tags=caught-redelivered&implicitSuccess=true")
                        .errorHandler(defaultErrorHandler().maximumRedeliveries(2).redeliveryDelay(0))
                        .doTry()
                            .throwException(new IllegalArgumentException("backend down"))
                        .doCatch(Exception.class)
                            .log("ignored")
                        .end()
                        .process(flaky());
                from("ai-guardrail:redelivered-failure?type=input&tags=redelivered-failure")
                        .onException(Exception.class).maximumRedeliveries(2).redeliveryDelay(0).handled(true)
                            .setHeader(OUTCOME, constant("failure"))
                            .setHeader(MESSAGE, constant("backend down, rejected"))
                        .end()
                        .throwException(new IllegalStateException("backend down"));

                from("ai-guardrail:slow?type=input&tags=slow&timeout=200")
                        .delay(10000).syncDelayed();

                // one thread, one queued call: a third call is rejected
                from("ai-guardrail:busy?type=input&tags=busy&concurrency=1&queueCapacity=1")
                        .process(e -> {
                            busyEntered.countDown();
                            busyRelease.await(10, TimeUnit.SECONDS);
                        })
                        .setHeader(OUTCOME, constant("success"));

                from("ai-guardrail:unknown?type=input&tags=unknown")
                        .setHeader(OUTCOME, constant("allow"));

                from("ai-guardrail:retry?type=output&tags=retry")
                        .setHeader(OUTCOME, constant("retry"));

                from("ai-guardrail:context?type=output&tags=context")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .setBody(simple("${exchangeProperty.CamelAiGuardrailType}|${exchangeProperty.CamelAiGuardrailName}"
                                        + "|${exchangeProperty.CamelAiGuardrailMemoryId}"
                                        + "|${exchangeProperty.CamelAiGuardrailUserMessage}"
                                        + "|${exchangeProperty.CamelAiGuardrailInvocationParameters[user]}"
                                        + "|${header.CamelAiGuardrailMessage}"));

                // a chain: order decides, a rewrite feeds the next guardrail
                from("ai-guardrail:second?type=input&tags=chain&order=2")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("-2"));
                from("ai-guardrail:first?type=input&tags=chain&order=1")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("-1"));
                from("ai-guardrail:output-only?type=output&tags=chain")
                        .setHeader(OUTCOME, constant("fatal"));

                // two routes under one tag: stopping or suspending one must not leave the other running alone
                from("ai-guardrail:pii?type=input&tags=multi&order=1").routeId("pii")
                        .to("mock:pii")
                        .setHeader(OUTCOME, constant("success"));
                from("ai-guardrail:toxicity?type=input&tags=multi&order=2").routeId("toxicity")
                        .to("mock:toxicity")
                        .setHeader(OUTCOME, constant("success"));

                // a tag with both types
                from("ai-guardrail:mixed-in?type=input&tags=mixed")
                        .log("in")
                        .setHeader(OUTCOME, constant("success"));
                from("ai-guardrail:mixed-out?type=output&tags=mixed")
                        .log("out")
                        .setHeader(OUTCOME, constant("success"));

                // set to null by an unset variable, or blank: never a silent pass
                from("ai-guardrail:null-outcome?type=input&tags=null-outcome")
                        .setHeader(OUTCOME, simple("${variable.decision}"));
                from("ai-guardrail:blank-outcome?type=input&tags=blank-outcome")
                        .setHeader(OUTCOME, constant(" "));

                from("ai-guardrail:rollback?type=input&tags=rollback")
                        .markRollbackOnly();
                from("ai-guardrail:rollback-last?type=input&tags=rollback-last")
                        .markRollbackOnlyLast();
                // rollback-only wins over an outcome set before it
                from("ai-guardrail:success-rollback?type=input&tags=success-rollback")
                        .setHeader(OUTCOME, constant("success"))
                        .markRollbackOnly();
                from("ai-guardrail:rewrite-rollback?type=input&tags=rewrite-rollback")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .setBody(constant("rewritten"))
                        .markRollbackOnly();

                // one thread, one queued call, a long timeout: stopped while a call is queued
                from("ai-guardrail:stopping?type=input&tags=stopping&concurrency=1&queueCapacity=1&timeout=60000")
                        .process(e -> {
                            stoppingEntered.countDown();
                            stoppingRelease.await(10, TimeUnit.SECONDS);
                        });

                from("ai-guardrail:draining?type=input&tags=draining&timeout=60000").routeId("draining")
                        .process(e -> {
                            drainingEntered.countDown();
                            drainingRelease.await(30, TimeUnit.SECONDS);
                        })
                        .setHeader(OUTCOME, constant("success"));

                // circuit breakers that end with no exception on the exchange
                from("ai-guardrail:breaker-open?type=input&tags=breaker-open&implicitSuccess=true")
                        .circuitBreaker().resilience4jConfiguration().circuitBreaker("openBreaker").end()
                            .log("never called")
                        .end();
                from("ai-guardrail:breaker-ignored?type=input&tags=breaker-ignored&implicitSuccess=true")
                        .circuitBreaker().resilience4jConfiguration().ignoreException(IllegalStateException.class).end()
                            .throwException(new IllegalStateException("backend down"))
                        .end();
                from("ai-guardrail:breaker-fallback?type=input&tags=breaker-fallback&implicitSuccess=true")
                        .circuitBreaker()
                            .throwException(new IllegalStateException("backend down"))
                        .onFallback()
                            .log("fallback")
                        .end();
                from("ai-guardrail:breaker-closed?type=input&tags=breaker-closed&implicitSuccess=true")
                        .circuitBreaker()
                            .log("called")
                        .end();
                from("ai-guardrail:breaker-open-failure?type=input&tags=breaker-open-failure")
                        .circuitBreaker().resilience4jConfiguration().circuitBreaker("openBreaker").end()
                            .log("never called")
                        .end()
                        .setHeader(OUTCOME, constant("failure"))
                        .setHeader(MESSAGE, constant("moderation unavailable"));

                // as in LangChain4j: a failure is collected and the chain goes on, on the current text
                from("ai-guardrail:mask?type=input&tags=collect&order=1")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("-masked"));
                from("ai-guardrail:blocker?type=input&tags=collect&order=2")
                        .setHeader(OUTCOME, constant("failure"))
                        .setHeader(MESSAGE, constant("first"));
                from("ai-guardrail:after?type=input&tags=collect&order=3")
                        .to("mock:after")
                        .setHeader(OUTCOME, constant("failure"))
                        .setHeader(MESSAGE, constant("second"));
                from("ai-guardrail:last?type=input&tags=collect&order=4")
                        .setHeader(OUTCOME, constant("success"));

                // fatal stops at once, the failures collected before it are dropped
                from("ai-guardrail:halt-failure?type=input&tags=halt&order=1")
                        .setHeader(OUTCOME, constant("failure"))
                        .setHeader(MESSAGE, constant("early"));
                from("ai-guardrail:halt-fatal?type=input&tags=halt&order=2")
                        .setHeader(OUTCOME, constant("fatal"))
                        .setHeader(MESSAGE, constant("stop"));
                from("ai-guardrail:halt-after?type=input&tags=halt&order=3")
                        .to("mock:halt-after")
                        .setHeader(OUTCOME, constant("success"));
            }
        };
    }

    private AiGuardrailResult run(String tag, AiGuardrailType type, String text) {
        return AiGuardrailExecutor.execute(context, List.of(tag), type, AiGuardrailRequest.of(text));
    }

    @Test
    void success() {
        assertThat(run("pass", AiGuardrailType.input, "hello")).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void noOutcomeFailsClosed() {
        assertFatalMessage(run("no-outcome", AiGuardrailType.input, "hello"), "Guardrail 'no-outcome' returned no outcome");
    }

    @Test
    void noOutcomeWithImplicitSuccess() {
        assertThat(run("implicit", AiGuardrailType.input, "hello")).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void bodyChangeWithoutOutcomeIsNotRewrite() {
        assertThat(run("http", AiGuardrailType.input, "hello")).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void rewrite() {
        assertThat(run("rewrite", AiGuardrailType.input, "hello")).isEqualTo(new AiGuardrailResult.Rewrite("hello!"));
    }

    @Test
    void rewriteWithoutBodyFailsClosed() {
        AiGuardrailResult result = run("rewrite-no-body", AiGuardrailType.input, "hello");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).message()).contains("returned rewrite without a body");
    }

    @Test
    void failure() {
        assertThat(run("failure", AiGuardrailType.input, "123-45-6789"))
                .isEqualTo(new AiGuardrailResult.Failure("reject", "SSN is not allowed"));
    }

    @Test
    void fatalIsCaseInsensitive() {
        assertThat(run("fatal", AiGuardrailType.output, "answer"))
                .isEqualTo(new AiGuardrailResult.Fatal("stop", "Answer is fatal", null));
    }

    @Test
    void routeExceptionFailsClosed() {
        AiGuardrailResult result = run("error", AiGuardrailType.input, "secret text");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        AiGuardrailResult.Fatal fatal = (AiGuardrailResult.Fatal) result;
        assertThat(fatal.cause()).hasMessage("backend down");
        assertThat(fatal.message()).isEqualTo("Guardrail 'broken' failed").doesNotContain("secret text");
    }

    @Test
    void handledExceptionWithoutOutcomeFailsClosed() {
        AiGuardrailResult result = run("handled", AiGuardrailType.input, "secret text");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).cause()).hasMessage("backend down");
    }

    @Test
    void deadLetterChannelWithoutOutcomeFailsClosed() {
        AiGuardrailResult result = run("dlc", AiGuardrailType.input, "secret text");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).cause()).hasMessage("backend down");
    }

    @Test
    void doCatchWithoutOutcomeFailsClosed() {
        assertThat(run("caught", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void handledExceptionFailsClosedWhateverTheOutcome() {
        assertFatal("handled-failure", "backend down");
        assertFatal("success-handled", "backend down");
        assertFatal("success-dlc", "backend down");
    }

    @Test
    void caughtExceptionWithExplicitOutcome() {
        assertThat(run("caught-failure", AiGuardrailType.input, "x"))
                .isEqualTo(new AiGuardrailResult.Failure("caught-failure", "backend down, rejected"));
    }

    @Test
    void neverStartedRouteFailsClosed() throws Exception {
        assertFatalMessage(run("lazy", AiGuardrailType.input, "x"), "Guardrail 'lazy' is not running");
        context.getRouteController().startRoute("lazy");
        assertThat(run("lazy", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void handledExceptionDroppingTheCaughtExceptionFailsClosed() {
        assertThat(run("handled-dropped", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void continuedWithoutOutcomeFailsClosed() {
        AiGuardrailResult result = run("continued", AiGuardrailType.input, "x");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).cause()).hasMessage("backend down");
    }

    @Test
    void successfulRedeliveryWithoutOutcomeFailsClosed() {
        assertFatal("redelivered", "flaky backend");
        assertFatal("redelivered-dlc", "flaky backend");
    }

    @Test
    void successfulRedeliveryWithExplicitSuccess() {
        assertThat(run("redelivered-success", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);
        assertThat(run("redelivered-dlc-success", AiGuardrailType.input, "x"))
                .isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void exhaustedRedeliveryFailsClosed() {
        assertFatal("exhausted", "backend down");
        assertFatal("dlc-exhausted", "backend down");
    }

    @Test
    void successfulRedeliveryThenHandledFailureFailsClosed() {
        assertFatal("redelivered-caught", "backend down");
        assertFatal("redelivered-handled", "backend down");
        assertFatal("caught-redelivered", "flaky backend");
    }

    @Test
    void exhaustedRedeliveryWithExplicitOutcomeFailsClosed() {
        assertFatal("redelivered-failure", "backend down");
    }

    private void assertFatal(String tag, String cause) {
        AiGuardrailResult result = run(tag, AiGuardrailType.input, "x");
        assertThat(result).as(tag).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).cause()).as(tag).hasMessage(cause);
    }

    @Test
    void timeoutFailsClosed() {
        AiGuardrailResult result = run("slow", AiGuardrailType.input, "hello");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).message()).contains("timed out after 200 ms");
    }

    @Test
    void interruptedCallerFailsClosed() {
        Thread.currentThread().interrupt();
        try {
            AiGuardrailResult result = run("slow", AiGuardrailType.input, "hello");
            assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
            assertThat(((AiGuardrailResult.Fatal) result).message()).contains("was interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void fullPoolFailsClosed() throws Exception {
        ThreadPoolExecutor pool = (ThreadPoolExecutor) AiGuardrailRegistry.getOrCreate(context)
                .getGuardrails(List.of("busy"), AiGuardrailType.input).get(0).getConsumer().getPool().executor();
        CompletableFuture<AiGuardrailResult> first
                = CompletableFuture.supplyAsync(() -> run("busy", AiGuardrailType.input, "a"));
        assertThat(busyEntered.await(10, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<AiGuardrailResult> queued
                = CompletableFuture.supplyAsync(() -> run("busy", AiGuardrailType.input, "b"));
        await().atMost(10, TimeUnit.SECONDS).until(() -> !pool.getQueue().isEmpty());
        AiGuardrailResult rejected = run("busy", AiGuardrailType.input, "c");
        busyRelease.countDown();
        assertThat(rejected).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) rejected).message()).contains("was rejected");
        assertThat(first.get(10, TimeUnit.SECONDS)).isInstanceOf(AiGuardrailResult.Success.class);
        assertThat(queued.get(10, TimeUnit.SECONDS)).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void unknownOutcomeFailsClosed() {
        assertThat(run("unknown", AiGuardrailType.input, "hello")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void retryIsNotSupportedYet() {
        assertThat(run("retry", AiGuardrailType.output, "hello")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void contextIsGivenAsProperties() {
        AiGuardrailRequest request = new AiGuardrailRequest("answer", "mem-1", "question", Map.of("user", "alice"));
        AiGuardrailResult result = AiGuardrailExecutor.execute(context, List.of("context"), AiGuardrailType.output, request);
        assertThat(result).isEqualTo(new AiGuardrailResult.Rewrite("output|context|mem-1|question|alice|"));
    }

    @Test
    void chainRunsByOrderAndOnlyTheType() {
        assertThat(run("chain", AiGuardrailType.input, "x")).isEqualTo(new AiGuardrailResult.Rewrite("x-1-2"));
    }

    @Test
    void failureLetsTheChainRunAndCollectsTheMessages() throws Exception {
        MockEndpoint after = getMockEndpoint("mock:after");
        after.expectedBodiesReceived("x-masked");
        AiGuardrailResult result = run("collect", AiGuardrailType.input, "x");
        after.assertIsSatisfied();
        assertThat(result).isEqualTo(new AiGuardrailResult.Failure(
                List.of(
                        new AiGuardrailResult.Failure.Rejection("blocker", "first"),
                        new AiGuardrailResult.Failure.Rejection("after", "second"))));
        assertThat(((AiGuardrailResult.Failure) result).message()).isEqualTo("first; second");
    }

    @Test
    void fatalStopsTheChain() throws Exception {
        MockEndpoint after = getMockEndpoint("mock:halt-after");
        after.expectedMessageCount(0);
        assertThat(run("halt", AiGuardrailType.input, "x"))
                .isEqualTo(new AiGuardrailResult.Fatal("halt-fatal", "stop", null));
        after.assertIsSatisfied();
    }

    @Test
    void unknownTagFailsValidationAndExecution() {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(context);
        assertThatThrownBy(() -> registry.validateTags(List.of("pass", "nope")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'nope'");
        assertThatThrownBy(() -> registry.validateTags(List.of("nope"), AiGuardrailType.input))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'nope'");
        assertThat(run("nope", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void inputCheckOnAnOutputOnlyTagFailsClosed() {
        assertFatalMessage(run("fatal", AiGuardrailType.input, "x"), "No input guardrail route for tag 'fatal'");
        assertThatThrownBy(() -> AiGuardrailRegistry.getOrCreate(context).validateTags(List.of("fatal"),
                AiGuardrailType.input))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("No input guardrail route for tag 'fatal'");
    }

    @Test
    void outputCheckOnAnInputOnlyTagFailsClosed() {
        assertFatalMessage(run("pass", AiGuardrailType.output, "x"), "No output guardrail route for tag 'pass'");
        assertThatThrownBy(() -> AiGuardrailRegistry.getOrCreate(context).validateTags(List.of("pass"),
                AiGuardrailType.output))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("No output guardrail route for tag 'pass'");
    }

    @Test
    void mixedTagServesBothTypes() {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(context);
        registry.validateTags(List.of("mixed"), AiGuardrailType.input);
        registry.validateTags(List.of("mixed"), AiGuardrailType.output);
        // the untyped check accepts a tag of any type
        registry.validateTags(List.of("pass", "fatal"));
        assertThat(run("mixed", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);
        assertThat(run("mixed", AiGuardrailType.output, "x")).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void everyTagOfACallNeedsARouteOfTheType() {
        // "pass" has an input route, "fatal" has none: the input route of "pass" alone is not enough
        AiGuardrailResult result = AiGuardrailExecutor.execute(
                context, List.of("pass", "fatal"), AiGuardrailType.input, AiGuardrailRequest.of("x"));
        assertFatalMessage(result, "No input guardrail route for tag 'fatal'");
        assertThatThrownBy(() -> AiGuardrailRegistry.getOrCreate(context).validateTags(List.of("pass", "fatal"),
                AiGuardrailType.input))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void stoppedRouteFailsClosed() throws Exception {
        context.getRouteController().stopRoute("pass");
        assertThat(run("pass", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void stoppedRouteOfATagFailsClosed() throws Exception {
        MockEndpoint pii = getMockEndpoint("mock:pii");
        pii.expectedMessageCount(1);
        context.getRouteController().stopRoute("toxicity");
        assertFatalMessage(run("multi", AiGuardrailType.input, "x"), "Guardrail 'toxicity' is not running");
        // the typed check still sees the stopped route: it is the call that fails
        AiGuardrailRegistry.getOrCreate(context).validateTags(List.of("multi"), AiGuardrailType.input);
        // pii runs first (order=1) and passes, then the stopped toxicity is fatal
        pii.assertIsSatisfied();
    }

    @Test
    void suspendedRouteOfATagFailsClosed() throws Exception {
        context.getRouteController().suspendRoute("toxicity");
        assertFatalMessage(run("multi", AiGuardrailType.input, "x"), "Guardrail 'toxicity' is not running");
    }

    @Test
    void restartedRouteRunsAgain() throws Exception {
        context.getRouteController().stopRoute("toxicity");
        assertThat(run("multi", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
        context.getRouteController().startRoute("toxicity");
        assertThat(run("multi", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);

        context.getRouteController().suspendRoute("toxicity");
        assertThat(run("multi", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
        context.getRouteController().resumeRoute("toxicity");
        assertThat(run("multi", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);
    }

    @Test
    void removedRouteLeavesItsTags() throws Exception {
        MockEndpoint toxicity = getMockEndpoint("mock:toxicity");
        toxicity.expectedMessageCount(0);
        context.getRouteController().stopRoute("toxicity");
        assertThat(context.removeRoute("toxicity")).isTrue();
        // an explicit removal deregisters the route: the tag has one route left
        assertThat(run("multi", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);
        toxicity.assertIsSatisfied();
        context.getRouteController().stopRoute("pii");
        context.removeRoute("pii");
        assertFatalMessage(run("multi", AiGuardrailType.input, "x"), "No ai-guardrail route is registered under tag 'multi'");
    }

    @Test
    void nullOrBlankOutcomeFailsClosed() {
        assertFatalMessage(run("null-outcome", AiGuardrailType.input, "x"),
                "Guardrail 'null-outcome' returned a blank outcome");
        assertFatalMessage(run("blank-outcome", AiGuardrailType.input, "x"),
                "Guardrail 'blank-outcome' returned a blank outcome");
    }

    @Test
    void rollbackOnlyFailsClosed() {
        assertFatalMessage(run("rollback", AiGuardrailType.input, "x"), "Guardrail 'rollback' was marked rollback only");
        assertFatalMessage(run("rollback-last", AiGuardrailType.input, "x"),
                "Guardrail 'rollback-last' was marked rollback only");
    }

    @Test
    void rollbackOnlyWinsOverAnEarlierOutcome() {
        assertFatalMessage(run("success-rollback", AiGuardrailType.input, "x"),
                "Guardrail 'success-rollback' was marked rollback only");
        assertFatalMessage(run("rewrite-rollback", AiGuardrailType.input, "x"),
                "Guardrail 'rewrite-rollback' was marked rollback only");
    }

    @Test
    void queuedCallFailsClosedWhenTheRouteStops() throws Exception {
        AiGuardrailConsumer consumer = AiGuardrailRegistry.getOrCreate(context)
                .getGuardrails(List.of("stopping"), AiGuardrailType.input).get(0).getConsumer();
        ThreadPoolExecutor pool = (ThreadPoolExecutor) consumer.getPool().executor();
        CompletableFuture<AiGuardrailResult> running
                = CompletableFuture.supplyAsync(() -> run("stopping", AiGuardrailType.input, "a"));
        try {
            assertThat(stoppingEntered.await(10, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<AiGuardrailResult> queued
                    = CompletableFuture.supplyAsync(() -> run("stopping", AiGuardrailType.input, "b"));
            await().atMost(10, TimeUnit.SECONDS).until(() -> !pool.getQueue().isEmpty());
            consumer.stop();
            // completed long before the 60 s timeout of the route
            assertFatalMessage(queued.get(10, TimeUnit.SECONDS), "Guardrail 'stopping' was stopped");
            assertThat(running.get(10, TimeUnit.SECONDS)).isInstanceOf(AiGuardrailResult.Fatal.class);
        } finally {
            stoppingRelease.countDown();
        }
    }

    @Test
    void gracefulStopLetsTheAdmittedCallFinishAndRefusesNewCalls() throws Exception {
        AiGuardrailConsumer consumer = AiGuardrailRegistry.getOrCreate(context)
                .getGuardrails(List.of("draining"), AiGuardrailType.input).get(0).getConsumer();
        CompletableFuture<AiGuardrailResult> running
                = CompletableFuture.supplyAsync(() -> run("draining", AiGuardrailType.input, "a"));
        try {
            assertThat(drainingEntered.await(10, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> stop = CompletableFuture.runAsync(() -> {
                try {
                    context.getRouteController().stopRoute("draining");
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            // the stop waits for the admitted call, and new calls are fatal meanwhile
            await().atMost(10, TimeUnit.SECONDS).until(consumer::isShuttingDown);
            assertThat(consumer.getPendingExchangesSize()).isEqualTo(1);
            assertFatalMessage(run("draining", AiGuardrailType.input, "b"), "Guardrail 'draining' is not running");
            assertThat(stop).isNotDone();

            drainingRelease.countDown();
            assertThat(running.get(10, TimeUnit.SECONDS)).isInstanceOf(AiGuardrailResult.Success.class);
            stop.get(30, TimeUnit.SECONDS);
        } finally {
            drainingRelease.countDown();
        }
    }

    @Test
    void producerIsNotSupported() {
        assertThatThrownBy(() -> context.getEndpoint("ai-guardrail:producer?type=input&tags=producer").createProducer())
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("ai-guardrail does not support producer mode. Use a framework-specific component"
                            + " (langchain4j-agent) with a matching guardrailTags parameter to invoke guardrails.");
    }

    @Test
    void unsuccessfulCircuitBreakerFailsClosed() {
        assertFatalMessage(run("breaker-open", AiGuardrailType.input, "x"),
                "Guardrail 'breaker-open' had an unsuccessful circuit breaker call");
        assertFatalMessage(run("breaker-ignored", AiGuardrailType.input, "x"),
                "Guardrail 'breaker-ignored' had an unsuccessful circuit breaker call");
        assertThat(run("breaker-fallback", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void successfulCircuitBreakerOrExplicitOutcome() {
        assertThat(run("breaker-closed", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Success.class);
        assertThat(run("breaker-open-failure", AiGuardrailType.input, "x"))
                .isEqualTo(new AiGuardrailResult.Failure("breaker-open-failure", "moderation unavailable"));
    }

    private static void assertFatalMessage(AiGuardrailResult result, String message) {
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).message()).isEqualTo(message);
    }

    @Test
    void startupChecks() {
        assertStartupFails("ai-guardrail:no-type?tags=x", "Guardrail 'no-type' needs type=input or type=output");
        assertStartupFails("ai-guardrail:no-tags?type=input&tags=,", "Guardrail 'no-tags' needs at least one tag");
        assertStartupFails("ai-guardrail:zero-timeout?type=input&tags=x&timeout=0",
                "timeout, concurrency and queueCapacity must be positive");
        assertStartupFails("ai-guardrail:zero-concurrency?type=input&tags=x&concurrency=0",
                "timeout, concurrency and queueCapacity must be positive");
        assertStartupFails("ai-guardrail:zero-queue?type=input&tags=x&queueCapacity=0",
                "timeout, concurrency and queueCapacity must be positive");
    }

    private void assertStartupFails(String uri, String message) {
        assertThatThrownBy(() -> context.addRoutes(new RouteBuilder() {
            @Override
            public void configure() {
                from(uri).log("x");
            }
        })).as(uri).hasStackTraceContaining(message);
    }

    @Test
    void duplicateNameUnderATagFailsStartup() {
        assertThatThrownBy(() -> context.addRoutes(new RouteBuilder() {
            @Override
            public void configure() {
                from("ai-guardrail:pass?type=output&tags=pass").log("dup");
            }
        })).hasStackTraceContaining("Duplicate guardrail name 'pass' under tag 'pass'");
    }
}
