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
package org.apache.hop.mail.pipeline.transforms.mail;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Whether the Mail transform sends HTML: the checkbox, or the variable next to it. */
class MailMetaUseHtmlTest {

  private static MailMeta meta(boolean checkbox, String variable) {
    MailMeta meta = new MailMeta();
    meta.setUseHTML(checkbox);
    meta.setUseHTMLVariable(variable);
    return meta;
  }

  private static IVariables variables(String value) {
    IVariables variables = new Variables();
    if (value != null) {
      variables.setVariable("MAIL_USE_HTML", value);
    }
    return variables;
  }

  @Test
  void noVariableUsesCheckbox() throws Exception {
    assertTrue(meta(true, null).resolveUseHtml(variables("N")));
    assertEquals(false, meta(false, "").resolveUseHtml(variables("Y")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"Y", "y", "YES", "yes", "TRUE", "True", "t", "1", " Y "})
  void trueValuesSendHtmlEvenWithCheckboxOff(String value) throws Exception {
    assertTrue(meta(false, "${MAIL_USE_HTML}").resolveUseHtml(variables(value)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"N", "n", "NO", "no", "FALSE", "False", "f", "0"})
  void falseValuesSendPlainTextEvenWithCheckboxOn(String value) throws Exception {
    assertEquals(false, meta(true, "${MAIL_USE_HTML}").resolveUseHtml(variables(value)));
  }

  @Test
  void emptyOrUnsetVariableUsesCheckbox() throws Exception {
    assertTrue(meta(true, "${MAIL_USE_HTML}").resolveUseHtml(variables("")));
    assertTrue(meta(true, "${MAIL_USE_HTML}").resolveUseHtml(variables(null)));
    assertEquals(false, meta(false, "${MAIL_USE_HTML}").resolveUseHtml(variables(null)));
  }

  @ParameterizedTest
  @ValueSource(strings = {"maybe", "2", "HTML"})
  void otherValuesFail(String value) {
    MailMeta meta = meta(true, "${MAIL_USE_HTML}");
    HopTransformException e =
        assertThrows(HopTransformException.class, () -> meta.resolveUseHtml(variables(value)));
    assertTrue(e.getMessage().contains(value), e.getMessage());
    assertTrue(e.getMessage().contains("${MAIL_USE_HTML}"), e.getMessage());
  }

  @Test
  void bareVariableNameIsNotLookedUp() {
    // The field takes an expression, like every other field: a bare name resolves to itself
    assertThrows(
        HopTransformException.class,
        () -> meta(true, "MAIL_USE_HTML").resolveUseHtml(variables("Y")));
  }
}
