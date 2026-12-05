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

package org.apache.hop.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.config.HopConfig;
import org.apache.hop.core.config.IHopConfigSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PropsTest {
  private static final String KEY = "PropsTest-Key";
  private static final String DIALOG_STYLE = "WorkflowDialogStyle";

  private final AtomicInteger saves = new AtomicInteger();
  private IHopConfigSerializer originalSerializer;
  private Map<String, String> originalGuiProperties;

  @BeforeEach
  void countSaves() {
    HopConfig config = HopConfig.getInstance();
    originalSerializer = config.getSerializer();
    originalGuiProperties = new HashMap<>(HopConfig.readGuiProperties());
    config.setSerializer(
        new IHopConfigSerializer() {
          @Override
          public void writeToFile(String filename, Map<String, Object> configMap) {
            saves.incrementAndGet();
          }

          @Override
          public Map<String, Object> readFromFile(String filename) {
            return new HashMap<>();
          }
        });
  }

  @AfterEach
  void restore() {
    HopConfig.getInstance().setSerializer(originalSerializer);
    Map<String, String> guiProperties = HopConfig.readGuiProperties();
    guiProperties.clear();
    guiProperties.putAll(originalGuiProperties);
  }

  @Test
  void settingAValueThatIsAlreadyStoredDoesNotSave() {
    Props props = new Props();
    props.setProperty(KEY, "one");
    assertEquals(1, saves.get());

    props.setProperty(KEY, "one");
    assertEquals(1, saves.get());

    props.setProperty(KEY, "two");
    assertEquals(2, saves.get());
    assertEquals("two", props.getProperty(KEY));
  }

  @Test
  void containsKeyFindsAStoredGuiProperty() {
    Props props = new Props();
    HopConfig.readGuiProperties().remove(KEY);
    assertFalse(props.containsKey(KEY));

    props.setProperty(KEY, "one");
    assertTrue(props.containsKey(KEY));
  }

  @Test
  void theDefaultDialogStyleDoesNotOverwriteAStoredOne() {
    HopConfig.setGuiProperty(DIALOG_STYLE, "RESIZE");

    new Props().setDefault();

    assertEquals("RESIZE", HopConfig.getGuiProperty(DIALOG_STYLE));
    assertEquals(0, saves.get());
  }
}
