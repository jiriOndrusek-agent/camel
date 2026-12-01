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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.camel.CamelContext;

/**
 * The guardrail routes of a {@link CamelContext}, by tag. Registered as a context plugin.
 *
 * @since 4.24
 */
public final class AiGuardrailRegistry {

    private static final ReentrantLock FACTORY_LOCK = new ReentrantLock();

    private static final Comparator<AiGuardrailSpec> ORDER
            = Comparator.comparingInt(AiGuardrailSpec::getOrder).thenComparing(AiGuardrailSpec::getName);

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Set<AiGuardrailSpec>> guardrails = new HashMap<>();

    AiGuardrailRegistry() {
    }

    /**
     * Returns the registry of the given context, creating it on first use.
     */
    public static AiGuardrailRegistry getOrCreate(CamelContext context) {
        FACTORY_LOCK.lock();
        try {
            AiGuardrailRegistry registry = context.getCamelContextExtension().getContextPlugin(AiGuardrailRegistry.class);
            if (registry == null) {
                registry = new AiGuardrailRegistry();
                context.getCamelContextExtension().addContextPlugin(AiGuardrailRegistry.class, registry);
            }
            return registry;
        } finally {
            FACTORY_LOCK.unlock();
        }
    }

    void put(String tag, AiGuardrailSpec spec) {
        lock.lock();
        try {
            Set<AiGuardrailSpec> set = guardrails.computeIfAbsent(tag, k -> new LinkedHashSet<>());
            for (AiGuardrailSpec existing : set) {
                if (existing.getName().equals(spec.getName()) && existing != spec) {
                    throw new IllegalArgumentException(
                            "Duplicate guardrail name '" + spec.getName() + "' under tag '" + tag + "'");
                }
            }
            set.add(spec);
        } finally {
            lock.unlock();
        }
    }

    void remove(String tag, AiGuardrailSpec spec) {
        lock.lock();
        try {
            Set<AiGuardrailSpec> set = guardrails.get(tag);
            if (set != null) {
                set.remove(spec);
                if (set.isEmpty()) {
                    guardrails.remove(tag);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Checks that every tag has at least one guardrail route, of any type.
     *
     * @throws IllegalStateException when a tag has none: the caller would otherwise run unguarded
     */
    public void validateTags(Collection<String> tags) {
        if (tags == null || tags.isEmpty()) {
            throw new IllegalStateException("No guardrail tag is given");
        }
        lock.lock();
        try {
            for (String tag : tags) {
                if (!guardrails.containsKey(tag)) {
                    throw new IllegalStateException("No ai-guardrail route is registered under tag '" + tag + "'");
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Returns the guardrails of the given type under the given tags, by {@code order} then name, each once.
     *
     * @throws IllegalStateException when a tag has no guardrail route of any type
     */
    public List<AiGuardrailSpec> getGuardrails(Collection<String> tags, AiGuardrailType type) {
        lock.lock();
        try {
            validateTags(tags);
            Set<AiGuardrailSpec> result = new LinkedHashSet<>();
            for (String tag : tags) {
                for (AiGuardrailSpec spec : guardrails.get(tag)) {
                    if (spec.getType() == type) {
                        result.add(spec);
                    }
                }
            }
            List<AiGuardrailSpec> sorted = new ArrayList<>(result);
            sorted.sort(ORDER);
            return sorted;
        } finally {
            lock.unlock();
        }
    }
}
