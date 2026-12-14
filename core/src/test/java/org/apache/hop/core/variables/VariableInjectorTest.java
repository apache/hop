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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.junit.rules.RestoreHopEnvironmentExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(RestoreHopEnvironmentExtension.class)
class VariableInjectorTest {
  private static class ParentSettings {
    @Variable(value = "42")
    private long httpTimeoutMillis;

    @Variable(value = "ignored")
    private static final String STATIC_DECLARATION = "unchanged";
  }

  private static final class Settings extends ParentSettings {
    @Variable(value = "example")
    private String httpHost;

    @Variable(value = "Y")
    private boolean httpEnabled;

    @Variable(value = "3")
    private Integer httpRetries;
  }

  @Test
  void injectsAnnotationDefaultsWithoutTouchingStaticFields() {
    final var settings = new Settings();
    VariableInjector.inject(settings, new Variables());
    assertEquals(42, ((ParentSettings) settings).httpTimeoutMillis);
    assertEquals("example", settings.httpHost);
    assertTrue(settings.httpEnabled);
    assertEquals(3, settings.httpRetries);
    assertEquals("unchanged", ParentSettings.STATIC_DECLARATION);
  }

  @Test
  void resolvesAliasesInOrderAndKeepsExecutionInstancesIndependent() {
    final var variables = new Variables();
    variables.setVariable("httpHost", "");
    variables.setVariable("http.host", "ignored");
    variables.setVariable("HTTP_HOST", "also ignored");
    variables.setVariable("http.enabled", "N");
    variables.setVariable("HTTP_ENABLED", "true");
    variables.setVariable("HTTP_RETRIES", "4");
    System.setProperty("HTTP_TIMEOUT_MILLIS", "100");

    final var execution = new Settings();
    final var other = new Settings();
    VariableInjector.inject(execution, variables);
    VariableInjector.inject(other, new Variables());
    assertEquals("", execution.httpHost);
    assertFalse(execution.httpEnabled);
    assertEquals(4, execution.httpRetries);
    assertEquals(42, ((ParentSettings) execution).httpTimeoutMillis);
    assertEquals("example", other.httpHost);
    assertTrue(other.httpEnabled);
    assertEquals(3, other.httpRetries);
  }

  @Test
  void resolvesHostSettingsByAliasBeforeSourcePrecedence() {
    final var config = HopConfig.getInstance();
    final var original = new ArrayList<>(config.getDescribedVariables());
    try {
      config.setDescribedVariable(new DescribedVariable("HTTP_HOST", "file", ""));
      config.setDescribedVariable(new DescribedVariable("http.retries", "3", ""));
      System.setProperty("HTTP_RETRIES", "7");
      System.setProperty("HTTP_HOST", "");
      final var settings = new Settings();
      VariableInjector.inject(settings, null);
      assertEquals("", settings.httpHost);
      assertEquals(3, settings.httpRetries, "An explicit default still wins over a later alias");
    } finally {
      config.setDescribedVariables(original);
    }
  }

  @Test
  void rejectsAnInvalidTypedValueInsteadOfTryingAnotherAlias() {
    final var variables = new Variables();
    variables.setVariable("httpRetries", "invalid-private-value");
    variables.setVariable("HTTP_RETRIES", "4");
    final var failure =
        assertThrows(
            IllegalArgumentException.class,
            () -> VariableInjector.inject(new Settings(), variables));
    assertTrue(failure.getMessage().contains("httpRetries"));
    assertFalse(failure.toString().contains("invalid-private-value"));
  }

  @Test
  void leavesValidationOfNegativeValuesToTheCaller() {
    final var variables = new Variables();
    final var settings = new ParentSettings();
    variables.setVariable("HTTP_TIMEOUT_MILLIS", "-1");
    VariableInjector.inject(settings, variables);
    assertEquals(-1, settings.httpTimeoutMillis);

    variables.setVariable("HTTP_TIMEOUT_MILLIS", "0");
    VariableInjector.inject(settings, variables);
    assertEquals(0, settings.httpTimeoutMillis);
  }

  @Test
  void preservesMalformedTextForCallerValidation() {
    final var variables = new Variables();
    variables.setVariable("HTTP_HOST", "  malformed text  ");
    final var settings = new Settings();
    VariableInjector.inject(settings, variables);
    assertEquals("  malformed text  ", settings.httpHost);
  }

  @Test
  void checksInclusiveBoundsAndOnlyFallsBackWhenRequested() {
    class BoundedSettings {
      @Variable(value = "5", min = 0, max = 10, fallbackOnInvalid = true)
      private long lenient;

      @Variable(value = "5", min = 0, max = 10)
      private int strict;
    }
    final var variables = new Variables();
    final var settings = new BoundedSettings();
    variables.setVariable("lenient", "0");
    variables.setVariable("strict", "10");
    VariableInjector.inject(settings, variables);
    assertEquals(0, settings.lenient);
    assertEquals(10, settings.strict);

    for (final var invalid : new String[] {"-1", "11", "malformed"}) {
      variables.setVariable("lenient", invalid);
      VariableInjector.inject(settings, variables);
      assertEquals(5, settings.lenient);
    }
    variables.setVariable("strict", "11");
    assertThrows(
        IllegalArgumentException.class, () -> VariableInjector.inject(settings, variables));
  }
}
