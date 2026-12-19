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
package org.apache.hop.databases.oracle;

import org.apache.hop.ui.testing.DatabaseMetaEditorTestBase;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/** The Oracle TLS fields come and go in the real connection editor. */
@Tag("uitest")
class OracleDatabaseMetaEditorUiTest extends DatabaseMetaEditorTestBase {

  @Test
  void switchingTcpsOnShowsTheTlsFields() {
    withEditor(
        new OracleDatabaseMeta(),
        editor -> {
          assertHidden(editor, OracleDatabaseMeta.ID_TLS_CREDENTIAL_TYPE);

          editor.check(OracleDatabaseMeta.ID_USE_TCPS, true);

          assertVisible(editor, OracleDatabaseMeta.ID_TLS_CREDENTIAL_TYPE);
        });
  }

  @Test
  void theTlsFieldsStillFollowTcpsAfterAConnectionTypeChange() {
    withEditor(
        new OracleDatabaseMeta(),
        editor -> {
          editor.changeConnectionType("No connection type");
          editor.changeConnectionType("Oracle");

          assertHidden(editor, OracleDatabaseMeta.ID_TLS_CREDENTIAL_TYPE);
          editor.check(OracleDatabaseMeta.ID_USE_TCPS, true);
          assertVisible(editor, OracleDatabaseMeta.ID_TLS_CREDENTIAL_TYPE);
        });
  }
}
