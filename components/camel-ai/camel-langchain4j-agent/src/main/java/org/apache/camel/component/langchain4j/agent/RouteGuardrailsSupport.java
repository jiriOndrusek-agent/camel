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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.langchain4j.service.AiServices;
import org.apache.camel.CamelContext;
import org.apache.camel.StartupListener;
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

    private static final ReentrantLock FULL_START_LOCK = new ReentrantLock();

    private RouteGuardrailsSupport() {
    }

    /**
     * The adapters to attach, {@code null} for a type that no tag has a route of. typesByTag: the types each tag had
     * routes of when the split was fixed.
     */
    record Attachment(
            CamelRouteInputGuardrail input, CamelRouteOutputGuardrail output, Map<String, Set<AiGuardrailType>> typesByTag) {
    }

    /**
     * Whether a tag has a route of a type it had none of when the split was fixed, so the split must be fixed again.
     */
    static boolean isStale(CamelContext camelContext, Attachment attachment) {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(camelContext);
        for (Map.Entry<String, Set<AiGuardrailType>> entry : attachment.typesByTag().entrySet()) {
            for (AiGuardrailType type : AiGuardrailType.values()) {
                if (!entry.getValue().contains(type) && registry.count(entry.getKey(), type) > 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Runs the callbacks of the started producers once the context has started all routes. One per context: the context
     * never removes a startup listener, so the producers register and unregister their callback here.
     */
    static final class FullStartListener implements StartupListener {

        final Set<Runnable> callbacks = ConcurrentHashMap.newKeySet();

        @Override
        public void onCamelContextStarted(CamelContext context, boolean alreadyStarted) {
            // all routes are started only in onCamelContextFullyStarted
        }

        @Override
        public void onCamelContextFullyStarted(CamelContext context, boolean alreadyStarted) {
            for (Runnable callback : List.copyOf(callbacks)) {
                callback.run();
            }
        }
    }

    /**
     * Runs the callback when the context has started all routes, until {@link #removeOnFullStart} is called.
     */
    static void onFullStart(CamelContext camelContext, Runnable callback) throws Exception {
        FullStartListener listener;
        FULL_START_LOCK.lock();
        try {
            listener = camelContext.getCamelContextExtension().getContextPlugin(FullStartListener.class);
            if (listener == null) {
                listener = new FullStartListener();
                camelContext.getCamelContextExtension().addContextPlugin(FullStartListener.class, listener);
                camelContext.addStartupListener(listener);
            }
        } finally {
            FULL_START_LOCK.unlock();
        }
        listener.callbacks.add(callback);
    }

    static void removeOnFullStart(CamelContext camelContext, Runnable callback) {
        FullStartListener listener = camelContext.getCamelContextExtension().getContextPlugin(FullStartListener.class);
        if (listener != null) {
            listener.callbacks.remove(callback);
        }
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
                Map.of());
    }

    /**
     * Splits the tags by the types they have routes of, and logs one INFO line per tag.
     *
     * @param  strict                when true, a tag without any route fails (the startup check). Otherwise such a tag
     *                               goes to both adapters, so the call fails closed, and is logged as a WARN
     * @throws IllegalStateException naming the tag and the agent, when strict and a tag has no route
     */
    static Attachment resolve(
            CamelContext camelContext, List<String> tags, String agentId, boolean strict) {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(camelContext);
        List<String> inputTags = new ArrayList<>();
        List<String> outputTags = new ArrayList<>();
        Map<String, Set<AiGuardrailType>> typesByTag = new LinkedHashMap<>();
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
                inputTags.add(tag);
                outputTags.add(tag);
                typesByTag.put(tag, EnumSet.noneOf(AiGuardrailType.class));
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
        return new Attachment(
                inputTags.isEmpty() ? null : new CamelRouteInputGuardrail(camelContext, inputTags),
                outputTags.isEmpty() ? null : new CamelRouteOutputGuardrail(camelContext, outputTags),
                Map.copyOf(typesByTag));
    }
}
