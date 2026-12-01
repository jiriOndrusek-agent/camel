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

import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import dev.langchain4j.service.AiServices;
import org.apache.camel.CamelContext;
import org.apache.camel.component.ai.guardrail.AiGuardrailRegistry;
import org.apache.camel.component.ai.guardrail.AiGuardrailType;
import org.apache.camel.component.langchain4j.agent.api.AgentConfiguration;
import org.apache.camel.component.langchain4j.agent.api.guardrails.CamelRouteInputGuardrail;
import org.apache.camel.component.langchain4j.agent.api.guardrails.CamelRouteOutputGuardrail;

/**
 * The guardrailTags option: attaches the ai-guardrail routes of the tags to the agent. Only loaded when the option is
 * set, as camel-ai-guardrail is an optional dependency.
 */
final class RouteGuardrailsSupport {

    static final String REGISTRY_CLASS = "org.apache.camel.component.ai.guardrail.AiGuardrailRegistry";

    private RouteGuardrailsSupport() {
    }

    static List<String> parseTags(String guardrailTags) {
        List<String> tags = Arrays.stream(guardrailTags.split(","))
                .map(String::trim)
                .filter(tag -> !tag.isEmpty())
                .distinct()
                .toList();
        if (tags.isEmpty()) {
            throw new IllegalArgumentException("guardrailTags has no tag: " + guardrailTags);
        }
        return tags;
    }

    /**
     * Sets the route guardrails as the guardrail instances of the AI service. LangChain4j runs the instances before the
     * guardrail classes of the configuration. They are set after the aiServicesCustomizer, so a customizer cannot
     * remove them: guardrail instances that a customizer sets are replaced.
     */
    static void attach(CamelContext camelContext, AgentConfiguration agentConfiguration, List<String> tags) {
        CamelRouteInputGuardrail input = new CamelRouteInputGuardrail(camelContext, tags);
        CamelRouteOutputGuardrail output = new CamelRouteOutputGuardrail(camelContext, tags);
        Consumer<AiServices<?>> customizer = agentConfiguration.getAiServicesCustomizer();
        agentConfiguration.withAiServicesCustomizer(builder -> {
            if (customizer != null) {
                customizer.accept(builder);
            }
            builder.inputGuardrails(List.of(input));
            builder.outputGuardrails(List.of(output));
        });
    }

    /**
     * Checks that every tag has an input and an output guardrail route, as each message runs both.
     *
     * @throws IllegalStateException naming the tag and the type that has no route
     */
    static void validate(CamelContext camelContext, List<String> tags, String agentId) {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(camelContext);
        for (AiGuardrailType type : AiGuardrailType.values()) {
            try {
                registry.validateTags(tags, type);
            } catch (IllegalStateException e) {
                throw new IllegalStateException(
                        "guardrailTags of langchain4j-agent:" + agentId + ": " + e.getMessage()
                                                + ". Each tag needs an ai-guardrail route of type input and one of type output.",
                        e);
            }
        }
    }
}
