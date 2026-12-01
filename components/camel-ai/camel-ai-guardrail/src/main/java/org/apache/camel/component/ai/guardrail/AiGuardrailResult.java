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

/**
 * The outcome of the guardrails of a tag, independent of the AI framework. An adapter maps it to its own result type.
 *
 * @since 4.24
 */
public sealed interface AiGuardrailResult {

    /** The text passes unchanged. */
    record Success() implements AiGuardrailResult {
    }

    /** The text passes, replaced by {@code text}. */
    record Rewrite(String text) implements AiGuardrailResult {
    }

    /** A guardrail rejected the text. */
    record Failure(String guardrail, String message) implements AiGuardrailResult {
    }

    /**
     * The text is rejected and nothing else runs: the route asked for it, failed, timed out or returned an unknown
     * outcome (fail closed). {@code cause} is {@code null} when the route asked for it.
     */
    record Fatal(String guardrail, String message, Throwable cause) implements AiGuardrailResult {
    }
}
