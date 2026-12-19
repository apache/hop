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

package org.apache.hop.templates;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Hop formats every message with MessageFormat, arguments or not: a single apostrophe starts a
 * quoted part and is lost. Apostrophes in text are doubled; only {@code '${VARIABLE}'} is quoted.
 */
class TemplatesMessagesTest {

  @ParameterizedTest
  @ValueSource(strings = {"config", "engine", "gui", "metadata", "model"})
  void apostrophesAreDoubled(String folder) throws Exception {
    String resource = "/org/apache/hop/templates/" + folder + "/messages/messages_en_US.properties";
    Properties messages = new Properties();
    try (InputStream in = getClass().getResourceAsStream(resource)) {
      assertNotNull(in, resource);
      messages.load(new InputStreamReader(in, StandardCharsets.UTF_8));
    }
    List<String> wrong = new ArrayList<>();
    for (String key : messages.stringPropertyNames()) {
      String rest = messages.getProperty(key).replace("''", "").replaceAll("'\\$\\{[^}']+}'", "");
      if (rest.contains("'")) {
        wrong.add(key);
      }
    }
    assertEquals(List.of(), wrong, "single apostrophes in " + resource);
  }
}
