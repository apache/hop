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
package org.apache.hop.databases.mssqlnative;

import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.ui.testing.DatabaseMetaEditorTestBase;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * Integrated security switches the user name and password off in the real connection editor, which
 * is the only place those two fields are in the composite.
 */
@Tag("uitest")
class MsSqlServerNativeDatabaseMetaEditorUiTest extends DatabaseMetaEditorTestBase {

  @Test
  void integratedSecurityDisablesUsernameAndPassword() {
    withEditor(
        new MsSqlServerNativeDatabaseMeta(),
        editor -> {
          assertEnabled(editor, BaseDatabaseMeta.ID_USERNAME_WIDGET);
          assertEnabled(editor, BaseDatabaseMeta.ID_PASSWORD_WIDGET);

          editor.check(MsSqlServerNativeDatabaseMeta.ID_INTEGRATED_SECURITY_WIDGET, true);

          assertDisabled(editor, BaseDatabaseMeta.ID_USERNAME_WIDGET);
          assertDisabled(editor, BaseDatabaseMeta.ID_PASSWORD_WIDGET);
        });
  }

  @Test
  void integratedSecurityStillWorksAfterAConnectionTypeChange() {
    withEditor(
        new MsSqlServerNativeDatabaseMeta(),
        editor -> {
          editor.changeConnectionType("No connection type");
          editor.changeConnectionType("MS SQL Server (Native)");

          editor.check(MsSqlServerNativeDatabaseMeta.ID_INTEGRATED_SECURITY_WIDGET, true);
          assertDisabled(editor, BaseDatabaseMeta.ID_USERNAME_WIDGET);
        });
  }
}
