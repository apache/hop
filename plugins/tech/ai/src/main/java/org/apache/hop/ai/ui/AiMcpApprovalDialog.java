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

package org.apache.hop.ai.ui;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;

/**
 * Asks the user to allow something an MCP server would do: start a command, connect to a URL, or
 * run a tool that may change things. What is asked about is shown in full, in a scrollable box, so
 * nothing is approved that the user hasn't been able to read. Enter doesn't allow: the focus starts
 * on "Don't allow".
 */
public final class AiMcpApprovalDialog {

  private static final Class<?> PKG = AiMcpApprovalDialog.class;

  private AiMcpApprovalDialog() {}

  /**
   * @return true when the user allows it; closing the dialog doesn't
   */
  public static boolean open(Shell parent, String title, String message, String details) {
    Shell shell = new Shell(parent, SWT.DIALOG_TRIM | SWT.RESIZE | SWT.APPLICATION_MODAL);
    PropsUi.setLook(shell);
    shell.setImage(GuiResource.getInstance().getImageHopUi());
    shell.setText(title);
    FormLayout layout = new FormLayout();
    layout.marginWidth = PropsUi.getFormMargin();
    layout.marginHeight = PropsUi.getFormMargin();
    shell.setLayout(layout);
    int margin = PropsUi.getMargin();
    boolean[] allowed = {false};

    Button wAllow = new Button(shell, SWT.PUSH);
    wAllow.setText(BaseMessages.getString(PKG, "AiMcpApprovalDialog.Allow"));
    wAllow.addListener(
        SWT.Selection,
        e -> {
          allowed[0] = true;
          shell.dispose();
        });
    Button wDeny = new Button(shell, SWT.PUSH);
    wDeny.setText(BaseMessages.getString(PKG, "AiMcpApprovalDialog.Deny"));
    wDeny.addListener(SWT.Selection, e -> shell.dispose());
    BaseTransformDialog.positionBottomButtons(shell, new Button[] {wAllow, wDeny}, margin, null);

    Label wlMessage = new Label(shell, SWT.WRAP | SWT.LEFT);
    PropsUi.setLook(wlMessage);
    wlMessage.setText(Const.NVL(message, ""));
    FormData fdlMessage = new FormData();
    fdlMessage.top = new FormAttachment(0, 0);
    fdlMessage.left = new FormAttachment(0, 0);
    fdlMessage.right = new FormAttachment(100, 0);
    fdlMessage.width = 600;
    wlMessage.setLayoutData(fdlMessage);

    Text wDetails =
        new Text(shell, SWT.MULTI | SWT.BORDER | SWT.V_SCROLL | SWT.H_SCROLL | SWT.READ_ONLY);
    PropsUi.setLook(wDetails, Props.WIDGET_STYLE_FIXED);
    wDetails.setText(Const.NVL(details, ""));
    FormData fdDetails = new FormData();
    fdDetails.top = new FormAttachment(wlMessage, margin);
    fdDetails.left = new FormAttachment(0, 0);
    fdDetails.right = new FormAttachment(100, 0);
    fdDetails.bottom = new FormAttachment(wAllow, -2 * margin);
    fdDetails.height = 250;
    wDetails.setLayoutData(fdDetails);

    shell.setDefaultButton(wDeny);
    shell.pack();
    shell.setMinimumSize(500, 300);
    Display display = parent.getDisplay();
    shell.setLocation(
        parent.getBounds().x + Math.max(0, (parent.getBounds().width - shell.getSize().x) / 2),
        parent.getBounds().y + Math.max(0, (parent.getBounds().height - shell.getSize().y) / 2));
    shell.open();
    wDeny.setFocus();
    while (!shell.isDisposed()) {
      if (!display.readAndDispatch()) {
        display.sleep();
      }
    }
    return allowed[0];
  }

  /** Tool arguments as indented JSON; text that isn't JSON as it is. */
  static String formatArguments(String arguments) {
    String text = Const.NVL(arguments, "").trim();
    if (text.isEmpty()) {
      return "{}";
    }
    try {
      ObjectMapper mapper = HopJson.newMapper();
      JsonNode node = mapper.readTree(text);
      return mapper.writerWithDefaultPrettyPrinter().writeValueAsString(node);
    } catch (Exception e) {
      return text;
    }
  }
}
