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
import java.util.List;
import java.util.concurrent.ExecutorService;

import org.apache.camel.Processor;
import org.apache.camel.spi.ThreadPoolProfile;
import org.apache.camel.support.DefaultConsumer;
import org.apache.camel.util.concurrent.ThreadPoolRejectedPolicy;

/**
 * Registers the guardrail route in the {@link AiGuardrailRegistry} under its tags while it runs, and owns the bounded
 * pool the route calls run on.
 *
 * @since 4.24
 */
public class AiGuardrailConsumer extends DefaultConsumer {

    private volatile ExecutorService pool;
    private AiGuardrailSpec spec;
    private final List<String> registeredTags = new ArrayList<>();

    public AiGuardrailConsumer(AiGuardrailEndpoint endpoint, Processor processor) {
        super(endpoint, processor);
    }

    @Override
    public AiGuardrailEndpoint getEndpoint() {
        return (AiGuardrailEndpoint) super.getEndpoint();
    }

    ExecutorService getPool() {
        return pool;
    }

    @Override
    protected void doStart() throws Exception {
        super.doStart();
        AiGuardrailEndpoint endpoint = getEndpoint();
        String name = endpoint.getName();
        List<String> tags = endpoint.parseTags();
        if (endpoint.getType() == null) {
            throw new IllegalArgumentException("Guardrail '" + name + "' needs type=input or type=output");
        }
        if (tags.isEmpty()) {
            throw new IllegalArgumentException("Guardrail '" + name + "' needs at least one tag");
        }
        if (endpoint.getTimeout() <= 0 || endpoint.getConcurrency() < 1 || endpoint.getQueueCapacity() < 1) {
            throw new IllegalArgumentException(
                    "Guardrail '" + name + "': timeout, concurrency and queueCapacity must be positive");
        }
        ThreadPoolProfile profile = new ThreadPoolProfile(name);
        profile.setPoolSize(endpoint.getConcurrency());
        profile.setMaxPoolSize(endpoint.getConcurrency());
        profile.setMaxQueueSize(endpoint.getQueueCapacity());
        // never caller-runs: a saturated guardrail is rejected, not run on the caller's thread
        profile.setRejectedPolicy(ThreadPoolRejectedPolicy.Abort);
        pool = getEndpoint().getCamelContext().getExecutorServiceManager()
                .newThreadPool(this, "AiGuardrail[" + name + "]", profile);
        spec = new AiGuardrailSpec(name, endpoint.getType(), endpoint.getOrder(), tags, this);
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(endpoint.getCamelContext());
        try {
            for (String tag : tags) {
                registry.put(tag, spec);
                registeredTags.add(tag);
            }
        } catch (RuntimeException e) {
            deregister();
            throw e;
        }
    }

    @Override
    protected void doStop() throws Exception {
        deregister();
        super.doStop();
    }

    private void deregister() {
        AiGuardrailRegistry registry = AiGuardrailRegistry.getOrCreate(getEndpoint().getCamelContext());
        for (String tag : registeredTags) {
            registry.remove(tag, spec);
        }
        registeredTags.clear();
        spec = null;
        ExecutorService p = pool;
        pool = null;
        if (p != null) {
            getEndpoint().getCamelContext().getExecutorServiceManager().shutdownNow(p);
        }
    }
}
