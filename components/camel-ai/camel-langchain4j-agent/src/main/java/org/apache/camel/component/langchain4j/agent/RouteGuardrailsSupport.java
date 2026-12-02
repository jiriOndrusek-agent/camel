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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.langchain4j.service.AiServices;
import org.apache.camel.CamelContext;
import org.apache.camel.component.ai.guardrail.AiGuardrailRegistry;
import org.apache.camel.component.ai.guardrail.AiGuardrailType;
import org.apache.camel.component.langchain4j.agent.api.AgentConfiguration;
import org.apache.camel.component.langchain4j.core.guardrails.CamelRouteInputGuardrail;
import org.apache.camel.component.langchain4j.core.guardrails.CamelRouteOutputGuardrail;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The guardrailTags option: attaches the ai-guardrail routes of the tags to the agent. Only loaded when the option is
 * set, as camel-ai-guardrail is an optional dependency.
 * <p>
 * Each type is attached for the tags that have a route of that type: the input adapter gets the tags with an input
 * route, the output adapter the tags with an output route, and an adapter without tags is not attached. The split is
 * fixed once, when the context has started all routes; a call before that gets both adapters with every tag. The
 * adapters keep their strict check at call time, so a route removed later fails the call closed.
 */
final class RouteGuardrailsSupport {

    static final String REGISTRY_CLASS = "org.apache.camel.component.ai.guardrail.AiGuardrailRegistry";

    private static final Logger LOG = LoggerFactory.getLogger(RouteGuardrailsSupport.class);

    private RouteGuardrailsSupport() {
    }

    /**
     * The adapters to attach, {@code null} for a type that no tag has a route of. missingTags: the tags that had no
     * route when the split was fixed; the split is fixed again once one of them has a route.
     */
    record Attachment(CamelRouteInputGuardrail input, CamelRouteOutputGuardrail output, List<String> missingTags) {
    }

    /**
     * Whether a tag that had no route when the split was fixed has one now, so the split must be fixed again.
     */
    static boolean isStale(CamelContext camelContext, Attachment attachment) {
        if (attachment.missingTags().isEmpty()) {
            return false;
        }
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(camelContext);
        for (String tag : attachment.missingTags()) {
            if (registry.count(tag, AiGuardrailType.input) > 0 || registry.count(tag, AiGuardrailType.output) > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Forgets the split of the producer: its next call or start fixes it again.
     */
    static void release(CamelContext camelContext, Object owner) {
        AiGuardrailRegistry.getOrCreate(camelContext).releaseAttached(owner);
    }

    static List<String> parseTags(String guardrailTags, String agentId) {
        List<String> tags = Arrays.stream(guardrailTags.split(","))
                .map(String::trim)
                .filter(tag -> !tag.isEmpty())
                .distinct()
                .toList();
        if (tags.isEmpty()) {
            throw new IllegalArgumentException(
                    "guardrailTags of langchain4j-agent:" + agentId + " is empty: '" + guardrailTags
                                               + "'. Set at least one tag, or remove the option.");
        }
        return tags;
    }

    /**
     * Sets the route guardrails as the guardrail instances of the AI service. The agent builds its AI service on each
     * call, so the customizer reads the attachment then. LangChain4j runs the instances before the guardrail classes of
     * the configuration. They are set after the aiServicesCustomizer, so a customizer cannot remove them: guardrail
     * instances that a customizer sets for an attached type are replaced.
     */
    static void attach(AgentConfiguration agentConfiguration, Supplier<Attachment> attachment) {
        Consumer<AiServices<?>> customizer = agentConfiguration.getAiServicesCustomizer();
        agentConfiguration.withAiServicesCustomizer(builder -> {
            if (customizer != null) {
                customizer.accept(builder);
            }
            Attachment current = attachment.get();
            if (current.input() != null) {
                builder.inputGuardrails(List.of(current.input()));
            }
            if (current.output() != null) {
                builder.outputGuardrails(List.of(current.output()));
            }
        });
    }

    /**
     * Both adapters with every tag, for a call before the context has started all routes: a type with no route of a tag
     * then fails the call closed. Not recorded and not logged.
     */
    static Attachment allTypes(CamelContext camelContext, List<String> tags) {
        return new Attachment(
                new CamelRouteInputGuardrail(camelContext, tags), new CamelRouteOutputGuardrail(camelContext, tags),
                List.of());
    }

    /**
     * Splits the tags by the types they have routes of, and logs one INFO line per tag.
     *
     * @param  strict                when true, a tag without any route fails (the startup check). Otherwise such a tag
     *                               goes to both adapters, so the call fails closed, is logged as a WARN, and the split
     *                               is fixed again once the tag has a route (see {@link #isStale})
     * @param  owner                 the producer, under which the registry records the attached types
     * @throws IllegalStateException naming the tag and the agent, when strict and a tag has no route
     */
    static Attachment resolve(
            CamelContext camelContext, Object owner, List<String> tags, String agentId, boolean strict) {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(camelContext);
        List<String> inputTags = new ArrayList<>();
        List<String> outputTags = new ArrayList<>();
        Map<String, Set<AiGuardrailType>> typesByTag = new LinkedHashMap<>();
        List<String> missingTags = new ArrayList<>();
        for (String tag : tags) {
            int input = registry.count(tag, AiGuardrailType.input);
            int output = registry.count(tag, AiGuardrailType.output);
            if (input == 0 && output == 0) {
                if (strict) {
                    throw new IllegalStateException(
                            "guardrailTags of langchain4j-agent:" + agentId
                                                    + ": No ai-guardrail route is registered under tag '" + tag
                                                    + "'. Each tag needs at least one ai-guardrail route.");
                }
                LOG.warn("ai-guardrail: agent {}: tag '{}' has no ai-guardrail route: the calls of the agent fail closed"
                         + " until a route of the tag is registered",
                        agentId, tag);
                missingTags.add(tag);
                inputTags.add(tag);
                outputTags.add(tag);
                typesByTag.put(tag, EnumSet.allOf(AiGuardrailType.class));
                continue;
            }
            String line = "ai-guardrail: agent {}: tag '{}': input={} route(s), output={} route(s)";
            // one-sided tags are normal: INFO, not WARN
            LOG.info(line, agentId, tag, input, output);
            if (input > 0) {
                inputTags.add(tag);
            }
            if (output > 0) {
                outputTags.add(tag);
            }
            Set<AiGuardrailType> types = EnumSet.noneOf(AiGuardrailType.class);
            if (input > 0) {
                types.add(AiGuardrailType.input);
            }
            if (output > 0) {
                types.add(AiGuardrailType.output);
            }
            typesByTag.put(tag, types);
        }
        registry.recordAttached(owner, agentId, typesByTag);
        return new Attachment(
                inputTags.isEmpty() ? null : new CamelRouteInputGuardrail(camelContext, inputTags),
                outputTags.isEmpty() ? null : new CamelRouteOutputGuardrail(camelContext, outputTags),
                List.copyOf(missingTags));
    }
}
