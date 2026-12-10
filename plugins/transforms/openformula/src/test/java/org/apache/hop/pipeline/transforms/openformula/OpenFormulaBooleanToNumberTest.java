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

package org.apache.hop.pipeline.transforms.openformula;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/**
 * IF without an else value gives FALSE when the test fails. In a number field that is 0, as in the
 * PDI Formula transform; in a field that is neither a number nor a Boolean it is still an error.
 */
class OpenFormulaBooleanToNumberTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  private static final String FORMULA = "IF([quantity]>0;[amount]/[quantity])";

  @BeforeAll
  static void initEnvironment() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void falseAfterANumberIsZeroInANumberField() throws Exception {
    Prepared copy = prepare(IValueMeta.TYPE_NUMBER);

    assertEquals(5.0, ((Number) price(copy, 2.0, 10.0)).doubleValue());
    assertEquals(0.0, price(copy, 0.0, 10.0));
  }

  @Test
  void falseOnTheFirstRowIsZeroInANumberField() throws Exception {
    assertEquals(0.0, price(prepare(IValueMeta.TYPE_NUMBER), 0.0, 10.0));
  }

  @Test
  void falseIsZeroInIntegerAndBigNumberFields() throws Exception {
    assertEquals(0L, price(prepare(IValueMeta.TYPE_INTEGER), 0.0, 10.0));
    assertEquals(BigDecimal.ZERO, price(prepare(IValueMeta.TYPE_BIGNUMBER), 0.0, 10.0));
  }

  @Test
  void falseStaysFalseInABooleanField() throws Exception {
    assertEquals(Boolean.FALSE, price(prepare(IValueMeta.TYPE_BOOLEAN), 0.0, 10.0));
  }

  @Test
  void falseInAStringFieldIsStillAnError() throws Exception {
    Prepared copy = prepare(IValueMeta.TYPE_STRING);

    assertThrows(HopValueException.class, () -> price(copy, 0.0, 10.0));
  }

  private static Object price(Prepared copy, double quantity, double amount) throws Exception {
    return copy.transform.calcFields(copy.input, new Object[] {quantity, amount})[2];
  }

  private static Prepared prepare(int resultType) throws Exception {
    OpenFormulaMeta meta = new OpenFormulaMeta();
    meta.getFormulas().add(new OpenFormulaMetaFunction("price", FORMULA, resultType, -1, -1, ""));

    OpenFormulaData data = new OpenFormulaData();
    TransformMeta transformMeta = new TransformMeta();
    transformMeta.setName("OpenFormula");
    OpenFormula transform = new OpenFormula(transformMeta, meta, data, 0, null, null);

    RowMeta input = new RowMeta();
    input.addValueMeta(new ValueMetaNumber("quantity"));
    input.addValueMeta(new ValueMetaNumber("amount"));
    data.outputRowMeta = input.clone();
    meta.getFields(
        data.outputRowMeta,
        "OpenFormula",
        null,
        null,
        new Variables(),
        new MemoryMetadataProvider());
    data.context = new RowFormulaContext(data.outputRowMeta);
    data.returnType = new int[] {-1};
    data.needDataConversion = new boolean[] {false};
    data.replaceIndex = new int[] {-1};
    return new Prepared(transform, input);
  }

  private record Prepared(OpenFormula transform, RowMeta input) {}
}
