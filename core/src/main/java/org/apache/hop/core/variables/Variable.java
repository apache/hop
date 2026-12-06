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

package org.apache.hop.core.variables;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a described variable. Static declarations keep their field name as the registered key.
 * Instance declarations are registered under their uppercase snake-case name and can be populated
 * explicitly with {@link VariableInjector#inject(Object, IVariables)}.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.FIELD)
public @interface Variable {
  /** The default value */
  String value() default "";

  /** Inclusive lower bound for an injected integer or long. */
  long min() default Long.MIN_VALUE;

  /** Inclusive upper bound for an injected integer or long. */
  long max() default Long.MAX_VALUE;

  /** Use the annotation default instead of throwing on an invalid configured value. */
  boolean fallbackOnInvalid() default false;

  /** The description of the variable, can be translated i18n::key */
  String description() default "";

  /** The scope of variable defines how a specific variable is accessible and propagated */
  VariableScope scope() default VariableScope.ENGINE;
}
