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

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.junit6.CamelTestSupport;
import org.junit.jupiter.api.Test;

import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.MESSAGE;
import static org.apache.camel.component.ai.guardrail.AiGuardrailConstants.OUTCOME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AiGuardrailExecutorTest extends CamelTestSupport {

    @Override
    protected RouteBuilder createRouteBuilder() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("ai-guardrail:pass?type=input&tags=pass").routeId("pass")
                        .log("checked");

                // an HTTP-like step replaces the body, with no outcome: the text must stay unchanged
                from("ai-guardrail:http-like?type=input&tags=http")
                        .setBody(constant("{\"status\":200}"));

                from("ai-guardrail:upper?type=input&tags=rewrite")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("!"));

                from("ai-guardrail:reject?type=input&tags=failure")
                        .setHeader(OUTCOME, constant("failure"))
                        .setHeader(MESSAGE, constant("SSN is not allowed"));

                from("ai-guardrail:stop?type=output&tags=fatal")
                        .setHeader(OUTCOME, constant("Fatal"))
                        .setHeader(MESSAGE, constant("Answer is fatal"));

                from("ai-guardrail:broken?type=input&tags=error")
                        .throwException(new IllegalStateException("backend down"));

                from("ai-guardrail:slow?type=input&tags=slow&timeout=200")
                        .delay(10000).syncDelayed();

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

                // a chain: order decides, a rewrite feeds the next guardrail, a failure stops the chain
                from("ai-guardrail:second?type=input&tags=chain&order=2")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("-2"));
                from("ai-guardrail:first?type=input&tags=chain&order=1")
                        .setHeader(OUTCOME, constant("rewrite"))
                        .transform(body().convertToString().append("-1"));
                from("ai-guardrail:output-only?type=output&tags=chain")
                        .setHeader(OUTCOME, constant("fatal"));

                from("ai-guardrail:blocker?type=input&tags=stop&order=1")
                        .setHeader(OUTCOME, constant("failure"));
                from("ai-guardrail:after?type=input&tags=stop&order=2")
                        .to("mock:after");
            }
        };
    }

    private AiGuardrailResult run(String tag, AiGuardrailType type, String text) {
        return AiGuardrailExecutor.execute(context, List.of(tag), type, AiGuardrailRequest.of(text));
    }

    @Test
    void noOutcomeIsSuccess() {
        assertThat(run("pass", AiGuardrailType.input, "hello")).isInstanceOf(AiGuardrailResult.Success.class);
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
    void timeoutFailsClosed() {
        AiGuardrailResult result = run("slow", AiGuardrailType.input, "hello");
        assertThat(result).isInstanceOf(AiGuardrailResult.Fatal.class);
        assertThat(((AiGuardrailResult.Fatal) result).message()).contains("timed out after 200 ms");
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
    void failureStopsTheChain() throws Exception {
        MockEndpoint after = getMockEndpoint("mock:after");
        after.expectedMessageCount(0);
        assertThat(run("stop", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Failure.class);
        after.assertIsSatisfied();
    }

    @Test
    void unknownTagFailsValidationAndExecution() {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(context);
        assertThatThrownBy(() -> registry.validateTags(List.of("pass", "nope")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("'nope'");
        assertThat(run("nope", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
    }

    @Test
    void stoppedRouteFailsClosed() throws Exception {
        context.getRouteController().stopRoute("pass");
        assertThat(run("pass", AiGuardrailType.input, "x")).isInstanceOf(AiGuardrailResult.Fatal.class);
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
