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

package org.apache.hop.workflow.actions.mql;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.mongo.metadata.MongoDbConnection;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.apache.hop.workflow.WorkflowMeta;
import org.eclipse.swtbot.swt.finder.widgets.SWTBotShell;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * When the MongoDB connections cannot be listed, the dialog says so instead of opening with an
 * empty connection list and no explanation.
 *
 * <p>Tagged {@code uitest} so it is skipped when there is no display. Wrap Maven with {@code
 * tools/with-isolated-display.sh} so the dialog does not steal focus.
 */
@Tag("uitest")
class ActionMqlDialogUiTest extends SwtBotTestBase {

  @Test
  void aFailureToListTheConnectionsIsShown() throws Exception {
    IHopMetadataProvider metadataProvider = mock(IHopMetadataProvider.class);
    when(metadataProvider.getSerializer(MongoDbConnection.class))
        .thenThrow(new HopException("The metadata cannot be read"));
    AtomicReference<String> errorText = new AtomicReference<>();

    withDialog(
        parent -> {
          ActionMqlDialog dialog =
              new ActionMqlDialog(parent, new ActionMql(), new WorkflowMeta(), new Variables());
          dialog.setMetadataProvider(metadataProvider);
          dialog.open();
        },
        bot -> {
          SWTBotShell error = bot.shell(BaseMessages.getString("System.Dialog.Error.Title"));
          errorText.set(error.bot().text(0).getText());
          error.bot().button(buttonLabel("System.Button.OK")).click();

          SWTBotShell dialog =
              bot.shell(BaseMessages.getString(ActionMql.class, "ActionMQL.Title"));
          dialog.bot().button(buttonLabel("System.Button.Cancel")).click();
        });

    assertTrue(
        errorText.get().contains("The metadata cannot be read"),
        "the error dialog shows the cause: " + errorText.get());
  }
}
