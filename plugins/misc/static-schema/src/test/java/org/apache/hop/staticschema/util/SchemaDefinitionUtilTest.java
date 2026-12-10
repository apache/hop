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

package org.apache.hop.staticschema.util;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Which queries return the whole layout of the table they read. */
class SchemaDefinitionUtilTest {

  @Test
  void onlyASelectOfAllColumnsReturnsTheWholeTable() {
    assertTrue(SchemaDefinitionUtil.selectsAllColumns("SELECT * FROM public.orders"));
    assertTrue(
        SchemaDefinitionUtil.selectsAllColumns(
            "\n  select *\n  from orders\n  where id > 10 order by id"));
    assertFalse(SchemaDefinitionUtil.selectsAllColumns("SELECT o.* FROM orders o"));
    assertFalse(SchemaDefinitionUtil.selectsAllColumns("SELECT ID, NAME FROM orders"));
    assertFalse(SchemaDefinitionUtil.selectsAllColumns("SELECT * FROM a UNION SELECT * FROM b"));
    assertFalse(
        SchemaDefinitionUtil.selectsAllColumns(
            "WITH x AS (SELECT ID AS N FROM orders) SELECT * FROM x"));
    assertFalse(SchemaDefinitionUtil.selectsAllColumns(null));
  }
}
