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

package org.apache.hop.openformula.spec;

import org.apache.hop.openformula.error.FormulaErrorValue;
import org.junit.jupiter.api.Test;

/** Part 2 section 6.15. */
class LogicalSpecTest {
  @Test
  void logicalFunctions() throws Exception {
    // 6.15.2 AND is true only when every parameter is true.
    Spec.assertLogical("AND(TRUE();TRUE())", true);
    Spec.assertLogical("AND(TRUE();FALSE())", false);
    // 6.15.8 OR is false only when every parameter is false.
    Spec.assertLogical("OR(FALSE();TRUE())", true);
    Spec.assertLogical("OR(FALSE();FALSE())", false);
    // 6.15.7 NOT
    Spec.assertLogical("NOT(FALSE())", true);
    Spec.assertLogical("NOT(TRUE())", false);
    // 6.15.10 XOR is true when an odd number of parameters is true.
    Spec.assertLogical("XOR(TRUE();TRUE())", false);
    Spec.assertLogical("XOR(TRUE();FALSE())", true);
    // 6.15.9 TRUE and 6.15.3 FALSE
    Spec.assertLogical("TRUE()", true);
    Spec.assertLogical("FALSE()", false);
    // 6.15.4 IF returns the second argument when the condition is true.
    Spec.assertText("IF(TRUE();\"Y\";\"N\")", "Y");
    Spec.assertText("IF(FALSE();\"Y\";\"N\")", "N");
    // 6.15.6 IFNA returns the alternative only for NA.
    Spec.assertText("IFNA(NA();\"alt\")", "alt");
    Spec.assertNumber("IFNA(1;\"alt\")", "1");
    Spec.assertError("NA()", FormulaErrorValue.ERROR_NA);
  }
}
