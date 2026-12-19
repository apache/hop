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

package org.apache.hop.mail.pipeline.transforms.mailvalidator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mail.common.validation.MailValidationLevel;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.w3c.dom.Node;

/** SWTBot coverage for {@link MailValidatorDialog}: OK, Cancel and the enabled options. */
@Tag("uitest")
class MailValidatorDialogUiTest extends SwtBotTestBase {

  private static final Class<?> PKG = MailValidatorMeta.class;
  private static final String TRANSFORM_NAME = "mail validator";

  /** The dialog under test, to reach its widgets by id. */
  private static final AtomicReference<MailValidatorDialog> openDialog = new AtomicReference<>();

  private static final String EMAIL_FIELD = MailValidatorMeta.WIDGET_EMAIL_FIELD;
  private static final String LEVEL = MailValidatorMeta.WIDGET_VALIDATION_LEVEL;
  private static final String RESULT_AS_STRING = MailValidatorMeta.WIDGET_RESULT_AS_STRING;
  private static final String VALID_MESSAGE = MailValidatorMeta.WIDGET_VALID_MESSAGE;
  private static final String STATUS_FIELD = MailValidatorMeta.WIDGET_STATUS_FIELD;
  private static final String UNKNOWN_IS_VALID = MailValidatorMeta.WIDGET_UNKNOWN_IS_VALID;
  private static final String SENDER = MailValidatorMeta.WIDGET_SENDER;
  private static final String SMTP_SERVER = MailValidatorMeta.WIDGET_SMTP_SERVER;
  private static final String SMTP_SERVER_FROM_FIELD =
      MailValidatorMeta.WIDGET_SMTP_SERVER_FROM_FIELD;
  private static final String SMTP_SERVER_FIELD = MailValidatorMeta.WIDGET_SMTP_SERVER_FIELD;

  /**
   * The unit-test JVM does not always run the {@code GuiPluginType} scan, so register the annotated
   * fields the way that scan does.
   */
  @BeforeAll
  static void registerMetaWidgets() {
    GuiRegistry registry = GuiRegistry.getInstance();
    if (registry.findGuiElements(
            MailValidatorMeta.class.getName(), MailValidatorMeta.GUI_PLUGIN_ELEMENT_PARENT_ID)
        != null) {
      return;
    }
    for (Field field : MailValidatorMeta.class.getDeclaredFields()) {
      GuiWidgetElement element = field.getAnnotation(GuiWidgetElement.class);
      if (element != null) {
        registry.addGuiWidgetElement(MailValidatorMeta.class.getName(), element, field);
      }
    }
  }

  static Stream<Arguments> transforms() throws Exception {
    MailValidatorMeta fresh = new MailValidatorMeta();
    fresh.setDefault();
    fresh.setEmailField("email");

    Node legacy =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlFile(
                MailValidatorDialogUiTest.class.getResourceAsStream(
                    "/mailvalidator-transform-legacy.xml")),
            TransformMeta.XML_TAG);
    MailValidatorMeta loaded = new MailValidatorMeta();
    loaded.loadXml(legacy, new MemoryMetadataProvider());

    return Stream.of(
        Arguments.of("a new transform", fresh),
        Arguments.of("a transform of the external plugin", loaded));
  }

  /** OK without touching anything must store exactly what the transform had, and not flag it. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void okWithoutChangesKeepsEveryOption(String description, MailValidatorMeta meta)
      throws HopException {
    String expected = XmlMetadataUtil.serializeObjectToXml(meta);
    meta.setChanged(false);

    withMailValidatorDialog(meta, dialog -> clickButton(dialog, "System.Button.OK"));

    assertEquals(expected, XmlMetadataUtil.serializeObjectToXml(meta), description);
    assertFalse(meta.hasChanged(), "OK without edits must not mark " + description + " changed");
  }

  @Test
  void okStoresEditedOptions() {
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.setDefault();

    withMailValidatorDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                Shell shell = dialogShell();
                setValue(shell, EMAIL_FIELD, "email");
                setValue(shell, LEVEL, MailValidationLevel.MAILBOX.getDescription());
                setValue(shell, STATUS_FIELD, "check_status");
                setChecked(shell, UNKNOWN_IS_VALID, true);
                setValue(shell, SENDER, "check@example.com");
                setValue(shell, SMTP_SERVER, "mail.example.com:2525");
              });
          clickButton(dialog, "System.Button.OK");
        });

    assertEquals("email", meta.getEmailField());
    assertEquals(MailValidationLevel.MAILBOX, meta.getValidationLevel());
    assertTrue(meta.isSmtpCheck());
    assertEquals("check_status", meta.getStatusFieldName());
    assertTrue(meta.isUnknownIsValid());
    assertEquals("check@example.com", meta.getEmailSender());
    assertEquals("mail.example.com:2525", meta.getSmtpServer());
    assertTrue(meta.hasChanged(), "edits must mark the transform changed");
  }

  @Test
  void cancelLeavesTheTransformAlone() throws HopException {
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.setDefault();
    meta.setEmailField("email");
    String before = XmlMetadataUtil.serializeObjectToXml(meta);
    meta.setChanged(false);

    withMailValidatorDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                Shell shell = dialogShell();
                setValue(shell, EMAIL_FIELD, "other");
                setValue(shell, LEVEL, MailValidationLevel.SYNTAX.getDescription());
              });
          clickButton(dialog, "System.Button.Cancel");
        });

    assertEquals(before, XmlMetadataUtil.serializeObjectToXml(meta));
    assertFalse(meta.hasChanged(), "Cancel must restore the changed flag");
  }

  /** The mailbox options only apply to the mailbox level, the messages to a string result. */
  @Test
  void optionsFollowTheChoices() {
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.setDefault();

    withMailValidatorDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                Shell shell = dialogShell();
                assertFalse(inputFor(shell, SENDER).isEnabled(), "sender at the domain level");
                assertFalse(inputFor(shell, VALID_MESSAGE).isEnabled(), "Boolean result");

                setValue(shell, LEVEL, MailValidationLevel.MAILBOX.getDescription());
                setChecked(shell, RESULT_AS_STRING, true);
                assertTrue(inputFor(shell, SENDER).isEnabled(), "sender at the mailbox level");
                assertTrue(inputFor(shell, SMTP_SERVER).isEnabled());
                assertFalse(inputFor(shell, SMTP_SERVER_FIELD).isEnabled());
                assertTrue(inputFor(shell, VALID_MESSAGE).isEnabled(), "string result");

                setChecked(shell, SMTP_SERVER_FROM_FIELD, true);
                assertFalse(inputFor(shell, SMTP_SERVER).isEnabled());
                assertTrue(inputFor(shell, SMTP_SERVER_FIELD).isEnabled());
              });
          clickButton(dialog, "System.Button.Cancel");
        });
  }

  /** The field combos list the input fields once they get focus, keeping what was typed. */
  @Test
  void fieldCombosListTheInputFields() {
    MailValidatorMeta meta = new MailValidatorMeta();
    meta.setDefault();
    meta.setEmailField("typed");

    withMailValidatorDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                Combo combo = (Combo) inputFor(dialogShell(), EMAIL_FIELD);
                combo.notifyListeners(SWT.FocusIn, new Event());
                assertArrayEquals(new String[] {"email", "server"}, combo.getItems());
                assertEquals("typed", combo.getText());
              });
          clickButton(dialog, "System.Button.Cancel");
        });
  }

  @Test
  void messagesAreComplete() {
    for (MailValidationLevel level : MailValidationLevel.values()) {
      assertFalse(level.getDescription().startsWith("!"), level.name());
    }
    assertFalse(
        BaseMessages.getString(PKG, "MailValidatorMeta.ValidationLevel.Tooltip").startsWith("!"));
  }

  // ---------------------------------------------------------------------------------------------

  private void withMailValidatorDialog(MailValidatorMeta meta, Consumer<SWTBot> interactions) {
    PipelineMeta pipelineMeta = new InputPipeline();
    pipelineMeta.setMetadataProvider(new MemoryMetadataProvider());
    pipelineMeta.addTransform(new TransformMeta("MailValidator", TRANSFORM_NAME, meta));
    withDialog(
        parent -> {
          MailValidatorDialog dialog =
              new MailValidatorDialog(parent, new Variables(), meta, pipelineMeta);
          openDialog.set(dialog);
          dialog.open();
        },
        bot -> interactions.accept(bot.shell(shellTitle()).activate().bot()));
  }

  /** Reports two input fields without needing an input transform. */
  private static final class InputPipeline extends PipelineMeta {
    @Override
    public IRowMeta getPrevTransformFields(IVariables variables, String transformName) {
      RowMeta rowMeta = new RowMeta();
      rowMeta.addValueMeta(new ValueMetaString("email"));
      rowMeta.addValueMeta(new ValueMetaString("server"));
      return rowMeta;
    }
  }

  private static String shellTitle() {
    return BaseMessages.getString(PKG, "MailValidatorDialog.Shell.Title");
  }

  private static void clickButton(SWTBot dialog, String key) {
    dialog.button(buttonLabel(key)).click();
  }

  private static Shell dialogShell() {
    for (Shell shell : display.getShells()) {
      if (!shell.isDisposed() && shellTitle().equals(shell.getText())) {
        return shell;
      }
    }
    throw new AssertionError("the '" + shellTitle() + "' dialog is not open");
  }

  /**
   * The input of an option, by widget id. A text box with variables is a {@code TextVar}: its
   * {@link Text} is returned.
   */
  private static Control inputFor(Shell shell, String widgetId) {
    assertTrue(shell.isVisible());
    Control control = openDialog.get().getWidgets().getWidgetsMap().get(widgetId);
    if (control == null) {
      throw new AssertionError("no widget " + widgetId);
    }
    if (control instanceof Composite composite && !(control instanceof Combo)) {
      for (Control child : composite.getChildren()) {
        if (child instanceof Text) {
          return child;
        }
      }
    }
    return control;
  }

  private static void setValue(Shell shell, String widgetId, String value) {
    Control control = inputFor(shell, widgetId);
    if (control instanceof Text text) {
      text.setText(value);
    } else if (control instanceof Combo combo) {
      combo.setText(value);
    } else {
      throw new AssertionError(widgetId + " is not a text box or combo: " + control);
    }
  }

  private static void setChecked(Shell shell, String widgetId, boolean checked) {
    Control control = inputFor(shell, widgetId);
    assertTrue(control instanceof Button, widgetId + " is not a checkbox: " + control);
    Button button = (Button) control;
    button.setSelection(checked);
    button.notifyListeners(SWT.Selection, new Event());
  }
}
