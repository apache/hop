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

package org.apache.hop.pipeline.transforms.salesforceinput;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.hop.core.row.IValueMeta;
import org.junit.jupiter.api.Test;

/**
 * The transform trims with {@code Const.trimToType}, which takes the trim types of {@link
 * IValueMeta}: the trim types of the Salesforce input field must keep the same values. Issue #2836.
 */
class SalesforceInputFieldTrimTypeTest {

  @Test
  void trimTypesAreTheValueMetaTrimTypes() {
    assertEquals(IValueMeta.TRIM_TYPE_NONE, SalesforceInputField.TYPE_TRIM_NONE);
    assertEquals(IValueMeta.TRIM_TYPE_LEFT, SalesforceInputField.TYPE_TRIM_LEFT);
    assertEquals(IValueMeta.TRIM_TYPE_RIGHT, SalesforceInputField.TYPE_TRIM_RIGHT);
    assertEquals(IValueMeta.TRIM_TYPE_BOTH, SalesforceInputField.TYPE_TRIM_BOTH);
  }
}
