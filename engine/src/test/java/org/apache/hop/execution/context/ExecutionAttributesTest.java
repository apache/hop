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
 */

package org.apache.hop.execution.context;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.IExtensionData;
import org.junit.jupiter.api.Test;

/**
 * The publication mechanics of {@link ExecutionAttributes} and {@link ExecutionAttribute}:
 * reflection over annotated fields, scalar normalization, null/non-scalar omission, and the
 * preserving merge. These are the primitives every enriched component relies on.
 */
class ExecutionAttributesTest {

  /** Bean with every supported scalar shape and a couple of values that must be omitted. */
  static class Config {
    @ExecutionAttribute(key = "test.flag")
    private boolean flag = true;

    @ExecutionAttribute(key = "test.count")
    private int count = 42;

    @ExecutionAttribute(key = "test.ratio")
    private double ratio = 0.5;

    @ExecutionAttribute(key = "test.mode")
    private Mode mode = Mode.FAST;

    @ExecutionAttribute(key = "test.name")
    private String name = "worker-1";

    @ExecutionAttribute(key = "test.nullable")
    private String nullable;

    @ExecutionAttribute(key = "test.boxedNull")
    private Long boxedNull;

    @ExecutionAttribute(key = "test.floatNaN")
    private float notFinite = Float.NaN;

    @ExecutionAttribute(key = "test.object")
    private Object notScalar = new Object();

    public boolean isFlag() {
      return flag;
    }

    public int getCount() {
      return count;
    }

    public double getRatio() {
      return ratio;
    }

    public Mode getMode() {
      return mode;
    }

    public String getName() {
      return name;
    }
  }

  enum Mode {
    FAST
  }

  /** Minimal extension-data holder backed by a map. */
  static class Target implements IExtensionData {
    private final Map<String, Object> map = new HashMap<>();

    @Override
    public Map<String, Object> getExtensionDataMap() {
      return map;
    }
  }

  @Test
  void exportOptInIsTypedBoundedAndIndependentOfLocalOverrides() {
    final var target = new Target();
    final var namespace = "hop.action.example.";
    final var key = namespace + "mode";
    ExecutionAttributes.merge(target, Map.of(namespace + "local_count", 3L));
    ExecutionAttributes.mergeExportable(
        target,
        Map.of(
            key,
            Mode.FAST,
            "hop.action.plugin.id",
            1,
            "hop.execution.id",
            2,
            namespace + "unknown_count",
            -1,
            namespace + "is_wrong",
            1,
            namespace + "bad_count",
            "3"));
    final var before = ExecutionAttributes.exportableSnapshot(target).values();
    assertEquals("FAST", ExecutionAttributes.snapshot(target).get(key));
    assertEquals(4, before.size());
    assertEquals(-1L, before.get(namespace + "unknown_count"));
    assertEquals(1L, before.get(namespace + "is_wrong"));
    assertEquals("3", before.get(namespace + "bad_count"));
    assertEquals("FAST", before.get(key));
    ExecutionAttributes.merge(target, Map.of(key, "private local value"));
    assertEquals("FAST", ExecutionAttributes.exportableSnapshot(target).values().get(key));

    final var more = new LinkedHashMap<String, Object>();
    for (int i = 0; i < 80; i++) {
      more.put(namespace + "is_flag_" + i, true);
    }
    ExecutionAttributes.mergeExportable(target, more);
    assertEquals(64, ExecutionAttributes.exportableSnapshot(target).values().size());
    ExecutionAttributes.mergeExportable(target, Map.of(key, new Object()));
    assertFalse(ExecutionAttributes.exportableSnapshot(target).values().containsKey(key));
    assertEquals("FAST", before.get(key));
  }

  enum UnusualMode {
    _FAST {
      @Override
      public String toString() {
        return "not the enum name";
      }
    }
  }

  @Test
  void exportAcceptsScalarTypesWithoutInferringTypesFromNames() {
    final var target = new Target();
    final var inputs = new LinkedHashMap<String, Object>();
    inputs.put("custom.is_count", (byte) -2);
    inputs.put("custom.short", (short) 3);
    inputs.put("custom.integer", -4);
    inputs.put("custom.long", Long.MIN_VALUE);
    inputs.put("custom.float_count", 0.5f);
    inputs.put("custom.double_s", -0.25d);
    inputs.put("custom.flag", false);
    inputs.put("custom.text_count", "explicitly selected");
    inputs.put("custom.enum", UnusualMode._FAST);
    // Key validation is not an ASCII naming convention.
    inputs.put("custom.Mixed-Case / \u00e9", "\u00e9");
    inputs.put("hop.transform.My-Plugin.Mixed-Key", true);
    ExecutionAttributes.mergeExportable(target, inputs);
    final var values = ExecutionAttributes.exportableSnapshot(target).values();
    assertEquals(inputs.size(), values.size());
    assertEquals(-2L, values.get("custom.is_count"));
    assertEquals(3L, values.get("custom.short"));
    assertEquals(-4L, values.get("custom.integer"));
    assertEquals(Long.MIN_VALUE, values.get("custom.long"));
    assertEquals(0.5d, values.get("custom.float_count"));
    assertEquals(-0.25d, values.get("custom.double_s"));
    assertEquals(false, values.get("custom.flag"));
    assertEquals("explicitly selected", values.get("custom.text_count"));
    assertEquals("_FAST", values.get("custom.enum"));
    assertEquals("\u00e9", values.get("custom.Mixed-Case / \u00e9"));
    assertEquals(true, values.get("hop.transform.My-Plugin.Mixed-Key"));
  }

  @Test
  void exportRejectsUnsafeValuesAndReservedKeysAndEnforcesLengthBounds() {
    final var target = new Target();
    final var inputs = new LinkedHashMap<String, Object>();
    for (final var key :
        new String[] {
          "hop",
          "hop.execution.id",
          "hop.failure.id",
          "hop.pipeline.id",
          "hop.workflow.id",
          "hop.action.id",
          "hop.transform.copy",
          "hop.action.plugin.id",
          "hop.transform.plugin.name",
          "",
          "  ",
          "x".repeat(129)
        }) {
      inputs.put(key, "rejected");
    }
    inputs.put(null, true);
    inputs.put("custom.null", null);
    inputs.put("custom.nan", Double.NaN);
    inputs.put("custom.infinity", Double.POSITIVE_INFINITY);
    inputs.put("custom.floatNan", Float.NaN);
    inputs.put("custom.floatInfinity", Float.NEGATIVE_INFINITY);
    inputs.put("custom.object", new Object());
    inputs.put("custom.array", new int[] {1});
    inputs.put("custom.collection", List.of(1));
    inputs.put("custom.number", new BigDecimal("1.5"));
    inputs.put("custom.character", 'a');
    inputs.put("custom.longString", "x".repeat(257));
    inputs.put("x".repeat(128), "x".repeat(256));
    inputs.put("custom.empty", "");
    ExecutionAttributes.mergeExportable(target, inputs);
    assertEquals(
        Map.of("x".repeat(128), "x".repeat(256), "custom.empty", ""),
        ExecutionAttributes.exportableSnapshot(target).values());
    assertEquals(
        ExecutionAttributes.exportableSnapshot(target).values(),
        ExecutionAttributes.snapshot(target));
  }

  @Test
  void exportIsExplicitImmutableAndInspectionIsBounded() {
    final var target = new Target();
    ExecutionAttributes.publish(target, new Config());
    ExecutionAttributes.merge(target, Map.of("custom.local", true));
    assertTrue(ExecutionAttributes.exportableSnapshot(target).values().isEmpty());
    final var inputs = new LinkedHashMap<String, Object>();
    for (int i = 0; i < 64; i++) {
      inputs.put("rejected." + i, new Object());
    }
    inputs.put("custom.beyondInspectionLimit", true);
    ExecutionAttributes.mergeExportable(target, inputs);
    assertTrue(ExecutionAttributes.exportableSnapshot(target).values().isEmpty());
    ExecutionAttributes.mergeExportable(target, Map.of("custom.selected", true));
    final var before = ExecutionAttributes.exportableSnapshot(target).values();
    assertThrows(UnsupportedOperationException.class, () -> before.put("custom.other", false));
    ExecutionAttributes.mergeExportable(target, Map.of("custom.selected", false));
    assertEquals(true, before.get("custom.selected"));
    assertEquals(
        false, ExecutionAttributes.exportableSnapshot(target).values().get("custom.selected"));
    ExecutionAttributes.mergeExportable(target, Collections.singletonMap("custom.selected", null));
    assertTrue(ExecutionAttributes.exportableSnapshot(target).values().isEmpty());
  }

  @Test
  void publishReflectsAnnotatedFieldsAndNormalizesScalars() {
    Target target = new Target();
    ExecutionAttributes.publish(target, new Config());

    Map<String, Object> attrs =
        (Map<String, Object>)
            target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY);
    assertEquals(true, attrs.get("test.flag"));
    assertEquals(42L, attrs.get("test.count"));
    assertEquals(0.5d, attrs.get("test.ratio"));
    assertEquals("FAST", attrs.get("test.mode"));
    assertEquals("worker-1", attrs.get("test.name"));
    // Nulls, non-finite floats and non-scalar values are omitted.
    assertFalse(attrs.containsKey("test.nullable"));
    assertFalse(attrs.containsKey("test.boxedNull"));
    assertFalse(attrs.containsKey("test.floatNaN"));
    assertFalse(attrs.containsKey("test.object"));
  }

  @Test
  void publishOnNullTargetOrConfigIsNoOp() {
    ExecutionAttributes.publish(new Target(), null); // no exception
    ExecutionAttributes.publish(null, new Config()); // no exception
  }

  @Test
  void mergePreservesPriorEntriesAndOverridesPerKey() {
    Target target = new Target();
    ExecutionAttributes.merge(target, Map.of("a", 1L, "b", "keep"));
    ExecutionAttributes.merge(target, Map.of("b", "overridden", "c", true));

    Map<String, Object> attrs =
        (Map<String, Object>)
            target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY);
    assertEquals(1L, attrs.get("a"));
    assertEquals("overridden", attrs.get("b"));
    assertEquals(true, attrs.get("c"));
  }

  @Test
  void mergeOmitsNullValuesAndPreservesOtherAttributes() {
    Target target = new Target();
    ExecutionAttributes.merge(target, Map.of("optional", "previous value", "keep", true));
    final var updates = new LinkedHashMap<String, Object>();
    updates.put("optional", null);
    updates.put("unset", null);
    updates.put("count", 0L);

    ExecutionAttributes.merge(target, updates);

    final var expected = Map.of("keep", true, "count", 0L);
    assertEquals(expected, ExecutionAttributes.snapshot(target));
    assertEquals(
        expected,
        target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY));
  }

  @Test
  void mergeOfOneAttributeAddsItOrRemovesItWhenNull() {
    Target target = new Target();
    ExecutionAttributes.merge(target, Map.of("optional", "previous value", "keep", true));

    ExecutionAttributes.merge(target, "count", 3L);
    ExecutionAttributes.merge(target, "optional", null);

    assertEquals(Map.of("keep", true, "count", 3L), ExecutionAttributes.snapshot(target));
  }

  @Test
  void mergeIgnoresNullAndEmptyMaps() {
    Target target = new Target();
    ExecutionAttributes.merge(target, null);
    ExecutionAttributes.merge(target, Map.of());
    assertNull(target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY));
  }

  @Test
  void publishCombinesWithExistingMergedAttributes() {
    Target target = new Target();
    ExecutionAttributes.merge(target, Map.of("existing", "value"));
    ExecutionAttributes.publish(target, new Config());
    Map<String, Object> attrs =
        (Map<String, Object>)
            target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY);
    assertEquals("value", attrs.get("existing"));
    assertEquals("FAST", attrs.get("test.mode"));
  }

  @Test
  void inheritedAnnotatedFieldsArePickedUp() {
    Target target = new Target();
    class Child extends Config {
      @ExecutionAttribute(key = "test.child")
      private boolean child = true;

      public boolean isChild() {
        return child;
      }
    }
    ExecutionAttributes.publish(target, new Child());
    Map<String, Object> attrs =
        (Map<String, Object>)
            target.getExtensionDataMap().get(ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY);
    assertEquals(true, attrs.get("test.child"));
    assertEquals("FAST", attrs.get("test.mode"));
    assertTrue(attrs.containsKey("test.flag"));
  }
}
