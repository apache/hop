/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.hop.hop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.apache.hop.run.HopRun;
import org.apache.hop.www.HopServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import picocli.CommandLine;

/** The KEY=VALUE pairs of -p and -s: separators, quotes and the early read of -s (#9112). */
class KeyValueOptionsTest {

  private static final String A = "hop.test.9112.a";
  private static final String B = "hop.test.9112.b";

  @AfterEach
  void clearProperties() {
    System.clearProperty(A);
    System.clearProperty(B);
  }

  @Test
  void splitKeepsQuotedSeparatorsAndTheQuotes() {
    assertEquals(List.of("a=\"1,2\"", " b=3"), KeyValueOptions.split("a=\"1,2\", b=3", ","));
    assertEquals(List.of("a=1,2", "b=3"), KeyValueOptions.split("a=1,2||b=3", "||"));
    assertEquals(List.of("a=1,2"), KeyValueOptions.split("a=1,2", ""));
    assertEquals(List.of(), KeyValueOptions.split(null, ","));
  }

  @Test
  void unquoteRemovesOnePair() {
    assertEquals("1,2", KeyValueOptions.unquote("\"1,2\""));
    assertEquals("\"x y\"", KeyValueOptions.unquote("\"\"x y\"\""));
    assertEquals("", KeyValueOptions.unquote("\"\""));
    assertEquals("\"", KeyValueOptions.unquote("\""));
    assertEquals("5\"", KeyValueOptions.unquote("5\""));
    assertNull(KeyValueOptions.unquote(null));
  }

  @Test
  void quotedSystemPropertyKeepsTheSeparator() {
    assertProperties("1,2", "3", null, A + "=\"1,2\"," + B + "=3");
  }

  @Test
  void customSeparatorLeavesCommasAlone() {
    assertProperties(
        "1,2", "{\"k\":\"v,w\",\"n\":1}", ";", A + "=1,2;" + B + "={\"k\":\"v,w\",\"n\":1}");
  }

  @Test
  void repeatedOptionSetsAll() {
    assertProperties("1", "2", null, A + "=1", B + "=2");
  }

  @Test
  void unclosedQuoteIsPartOfTheValue() {
    assertProperties("5\" pipe", "red", null, A + "=5\" pipe," + B + "=red");
  }

  @Test
  void whitespaceValueIsKept() {
    assertProperties(" ", "2", null, A + "= , " + B + "=2");
  }

  @Test
  void emptyValueNeedsQuotes() {
    assertProperties("", null, null, A + "=\"\"," + B + "=");
  }

  @Test
  void pairsWithoutKeyOrValueAreIgnored() {
    assertProperties("1", null, null, ",=x," + A + "=1," + B + ",");
    KeyValueOptions.applySystemProperties(null, null);
  }

  /** Every tool reads the options before Hop starts, next to options only a plugin knows. */
  @ParameterizedTest
  @ValueSource(strings = {"hop", "hop-run", "hop-server"})
  void toolsReadSystemPropertiesBeforeStartup(String tool) {
    String[] args = {
      "--project",
      "samples",
      "-e=dev",
      "--system-properties-separator=;",
      "-s",
      A + "=1,2;" + B + "=3"
    };
    switch (tool) {
      case "hop" -> {
        Hop hop = new Hop();
        KeyValueOptions.parseBeforeStartup(new CommandLine(hop), args);
        hop.applySystemProperties();
      }
      case "hop-run" -> {
        HopRun hopRun = new HopRun();
        KeyValueOptions.parseBeforeStartup(new CommandLine(hopRun), args);
        hopRun.applySystemProperties();
      }
      default -> {
        HopServer hopServer = new HopServer();
        KeyValueOptions.parseBeforeStartup(new CommandLine(hopServer), args);
        hopServer.applySystemProperties();
      }
    }
    assertEquals("1,2", System.getProperty(A));
    assertEquals("3", System.getProperty(B));
  }

  @Test
  void shortSeparatorNameLeavesAttachedPropertiesAlone() {
    HopRun hopRun = new HopRun();
    new CommandLine(hopRun).parseArgs("-ss", ";", "-s", "a=1,2;b=3");
    assertEquals(";", hopRun.getSystemPropertiesSeparator());

    // -s with the property "size" attached to it, not -ss
    hopRun = new HopRun();
    new CommandLine(hopRun).parseArgs("-ssize=5");
    assertEquals("size=5", hopRun.getSystemProperties()[0]);
    assertNull(hopRun.getSystemPropertiesSeparator());
  }

  private static void assertProperties(String a, String b, String separator, String... options) {
    KeyValueOptions.applySystemProperties(options, separator);
    assertEquals(a, System.getProperty(A));
    assertEquals(b, System.getProperty(B));
  }
}
