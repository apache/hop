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

package org.apache.hop.execution.context;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares that a configuration field of a transform Meta or an action is directly observable as an
 * execution attribute.
 *
 * <p>Only direct accessors qualify for automatic provisioning: a no-argument {@code getX()} or
 * {@code isX()} getter resolving the annotated field (Lombok and hand-written getters both work).
 * The provisioner never performs computation: values needing resolution, validation or counting
 * stay in the component's own code, which publishes them through {@link ExecutionContexts
 * #ATTRIBUTES_EXTENSION_DATA_KEY} as before.
 *
 * <p>Normalization for automatic values: enums to their constant name, integral numbers to Long,
 * otherwise Boolean, Double or String (truncated to the catalog limit). Null and non-scalar getter
 * results are omitted.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface ExecutionAttribute {
  /** The exact attribute key to publish, for example {@code hop.input.dynamic}. */
  String key();
}
