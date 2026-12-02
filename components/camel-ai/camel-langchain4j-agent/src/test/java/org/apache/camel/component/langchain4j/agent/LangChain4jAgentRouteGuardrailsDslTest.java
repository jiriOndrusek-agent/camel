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
package org.apache.camel.component.langchain4j.agent;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.guardrail.InputGuardrailException;
import dev.langchain4j.guardrail.OutputGuardrailException;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import org.apache.camel.CamelContext;
import org.apache.camel.component.langchain4j.agent.api.AgentConfiguration;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.PluginHelper;
import org.apache.camel.support.ResourceHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The use case of the guardrailTags option: an agent and its guardrail routes defined in YAML or XML.
 */
class LangChain4jAgentRouteGuardrailsDslTest {

    private static final String YAML = """
            - route:
                from:
                  uri: direct:support
                  steps:
                    - to:
                        uri: langchain4j-agent:support
                        parameters:
                          agentConfiguration: "#agentConfig"
                          guardrailTags: support
            - route:
                from:
                  uri: ai-guardrail:no-ssn
                  parameters:
                    type: input
                    tags: support
                  steps:
                    - choice:
                        when:
                          - simple: "${body} regex '(?s).*\\\\b\\\\d{3}-\\\\d{2}-\\\\d{4}\\\\b.*'"
                            steps:
                              - setHeader:
                                  name: CamelAiGuardrailOutcome
                                  constant: failure
                              - setHeader:
                                  name: CamelAiGuardrailMessage
                                  constant: SSN is not allowed
                        otherwise:
                          steps:
                            - setHeader:
                                name: CamelAiGuardrailOutcome
                                constant: rewrite
                            - setBody:
                                simple: "${body}[in]"
            - route:
                from:
                  uri: ai-guardrail:no-bad-answer
                  parameters:
                    type: output
                    tags: support
                  steps:
                    - choice:
                        when:
                          - simple: "${body} contains 'bad'"
                            steps:
                              - setHeader:
                                  name: CamelAiGuardrailOutcome
                                  constant: failure
                              - setHeader:
                                  name: CamelAiGuardrailMessage
                                  constant: bad answer
                        otherwise:
                          steps:
                            - setHeader:
                                name: CamelAiGuardrailOutcome
                                constant: rewrite
                            - setBody:
                                simple: "${body}[out]"
            """;

    private static final String XML = """
            <routes xmlns="http://camel.apache.org/schema/xml-io">
              <route>
                <from uri="direct:support"/>
                <to uri="langchain4j-agent:support?agentConfiguration=#agentConfig&amp;guardrailTags=support"/>
              </route>
              <route>
                <from uri="ai-guardrail:no-ssn?type=input&amp;tags=support"/>
                <choice>
                  <when>
                    <simple>${body} regex '(?s).*\\b\\d{3}-\\d{2}-\\d{4}\\b.*'</simple>
                    <setHeader name="CamelAiGuardrailOutcome"><constant>failure</constant></setHeader>
                    <setHeader name="CamelAiGuardrailMessage"><constant>SSN is not allowed</constant></setHeader>
                  </when>
                  <otherwise>
                    <setHeader name="CamelAiGuardrailOutcome"><constant>rewrite</constant></setHeader>
                    <setBody><simple>${body}[in]</simple></setBody>
                  </otherwise>
                </choice>
              </route>
              <route>
                <from uri="ai-guardrail:no-bad-answer?type=output&amp;tags=support"/>
                <choice>
                  <when>
                    <simple>${body} contains 'bad'</simple>
                    <setHeader name="CamelAiGuardrailOutcome"><constant>failure</constant></setHeader>
                    <setHeader name="CamelAiGuardrailMessage"><constant>bad answer</constant></setHeader>
                  </when>
                  <otherwise>
                    <setHeader name="CamelAiGuardrailOutcome"><constant>rewrite</constant></setHeader>
                    <setBody><simple>${body}[out]</simple></setBody>
                  </otherwise>
                </choice>
              </route>
            </routes>
            """;

    /** The prompts the model received; the model answers "echo:" + the prompt. */
    private final List<String> prompts = new CopyOnWriteArrayList<>();

    @ParameterizedTest
    @ValueSource(strings = { "yaml", "xml" })
    void callGoesThroughBothGuardrails(String dsl) throws Exception {
        try (CamelContext context = context(dsl)) {
            assertThat(context.createProducerTemplate().requestBody("direct:support", "hello", String.class))
                    .isEqualTo("echo:hello[in][out]");
            assertThat(prompts).containsExactly("hello[in]");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "yaml", "xml" })
    void inputGuardrailBlocksThePrompt(String dsl) throws Exception {
        try (CamelContext context = context(dsl)) {
            assertThatThrownBy(() -> context.createProducerTemplate()
                    .requestBody("direct:support", "my SSN is 123-45-6789", String.class))
                    .cause().isInstanceOf(InputGuardrailException.class).hasMessageContaining("SSN is not allowed");
            assertThat(prompts).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "yaml", "xml" })
    void outputGuardrailBlocksTheAnswer(String dsl) throws Exception {
        try (CamelContext context = context(dsl)) {
            assertThatThrownBy(() -> context.createProducerTemplate().requestBody("direct:support", "bad", String.class))
                    .cause().isInstanceOf(OutputGuardrailException.class).hasMessageContaining("bad answer");
            assertThat(prompts).containsExactly("bad[in]");
        }
    }

    private CamelContext context(String dsl) throws Exception {
        CamelContext context = new DefaultCamelContext();
        context.getRegistry().bind("agentConfig", new AgentConfiguration().withChatModel(echoModel()));
        PluginHelper.getRoutesLoader(context)
                .loadRoutes(ResourceHelper.fromString("routes." + dsl, "yaml".equals(dsl) ? YAML : XML));
        context.start();
        return context;
    }

    private ChatModel echoModel() {
        return new ChatModel() {
            @Override
            public ChatResponse doChat(ChatRequest request) {
                String prompt = null;
                for (ChatMessage message : request.messages()) {
                    if (message instanceof UserMessage user) {
                        prompt = user.singleText();
                    }
                }
                prompts.add(prompt);
                return ChatResponse.builder().aiMessage(AiMessage.from("echo:" + prompt)).build();
            }
        };
    }
}
