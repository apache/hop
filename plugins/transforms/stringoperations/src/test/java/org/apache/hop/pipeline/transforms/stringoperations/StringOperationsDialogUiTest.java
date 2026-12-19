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

package org.apache.hop.pipeline.transforms.stringoperations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.util.Map;
import java.util.function.Consumer;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.Digits;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.InitCap;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.LowerUpper;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.MaskXml;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.Padding;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.RemoveSpecialChars;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.StringOperation;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimCharacters;
import org.apache.hop.pipeline.transforms.stringoperations.StringOperationsMeta.TrimType;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Table;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.eclipse.swtbot.swt.finder.widgets.SWTBotTable;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The trim characters columns of {@link StringOperationsDialog}, and the columns after them, which
 * moved two places to the right. Cell content is staged on the SWT table, as the TableView editors
 * only exist on click; the real OK button then runs the dialog's own code. Issue #10025.
 */
@Tag("uitest")
class StringOperationsDialogUiTest extends SwtBotTestBase {

  private static final String TRANSFORM_NAME = "ops";
  private static final String DIALOG_TITLE = "String operations";

  // Column 0 holds the row number
  private static final int IN_COLUMN = 1;
  private static final int OUT_COLUMN = 2;
  private static final int TRIM_TYPE_COLUMN = 3;
  private static final int TRIM_CHARACTERS_COLUMN = 4;
  private static final int TRIM_CUSTOM_COLUMN = 5;
  private static final int LOWER_UPPER_COLUMN = 6;
  private static final int PADDING_COLUMN = 7;
  private static final int PAD_CHAR_COLUMN = 8;
  private static final int PAD_LEN_COLUMN = 9;
  private static final int INIT_CAP_COLUMN = 10;
  private static final int MASK_XML_COLUMN = 11;
  private static final int DIGITS_COLUMN = 12;
  private static final int REMOVE_COLUMN = 13;

  private static StringOperation everyColumnSet() {
    StringOperation operation = new StringOperation();
    operation.setFieldInStream("code");
    operation.setFieldOutStream("code_out");
    operation.setTrimType(TrimType.LEFT);
    operation.setTrimCharacters(TrimCharacters.CUSTOM);
    operation.setTrimCustomCharacters("0#");
    operation.setLowerUpper(LowerUpper.UPPER);
    operation.setPaddingType(Padding.RIGHT);
    operation.setPadChar("*");
    operation.setPadLen("12");
    operation.setInitCap(InitCap.YES);
    operation.setMaskXml(MaskXml.ESCAPE_XML);
    operation.setDigits(Digits.DIGITS_REMOVE);
    operation.setRemoveSpecialChars(RemoveSpecialChars.TAB);
    return operation;
  }

  @Test
  void showsEveryColumnInItsPlace() {
    StringOperation older = new StringOperation();
    older.setFieldInStream("name");
    older.setTrimType(TrimType.BOTH);
    // A transform saved before the choice existed, or with a code this version doesn't know
    older.setTrimCharacters(null);
    StringOperationsMeta meta = metaWith(everyColumnSet(), older);

    withDialog(
        openerFor(meta),
        bot -> {
          SWTBot dialog = dialogBot(bot);
          SWTBotTable grid = dialog.table();

          assertEquals("code", grid.cell(0, IN_COLUMN));
          assertEquals("code_out", grid.cell(0, OUT_COLUMN));
          assertEquals(TrimType.LEFT.getDescription(), grid.cell(0, TRIM_TYPE_COLUMN));
          assertEquals(
              TrimCharacters.CUSTOM.getDescription(), grid.cell(0, TRIM_CHARACTERS_COLUMN));
          assertEquals("0#", grid.cell(0, TRIM_CUSTOM_COLUMN));
          assertEquals(LowerUpper.UPPER.getDescription(), grid.cell(0, LOWER_UPPER_COLUMN));
          assertEquals(Padding.RIGHT.getDescription(), grid.cell(0, PADDING_COLUMN));
          assertEquals("*", grid.cell(0, PAD_CHAR_COLUMN));
          assertEquals("12", grid.cell(0, PAD_LEN_COLUMN));
          assertEquals(InitCap.YES.getDescription(), grid.cell(0, INIT_CAP_COLUMN));
          assertEquals(MaskXml.ESCAPE_XML.getDescription(), grid.cell(0, MASK_XML_COLUMN));
          assertEquals(Digits.DIGITS_REMOVE.getDescription(), grid.cell(0, DIGITS_COLUMN));
          assertEquals(RemoveSpecialChars.TAB.getDescription(), grid.cell(0, REMOVE_COLUMN));

          assertEquals("name", grid.cell(1, IN_COLUMN));
          assertEquals(
              TrimCharacters.WHITESPACE.getDescription(), grid.cell(1, TRIM_CHARACTERS_COLUMN));
          assertEquals("", grid.cell(1, TRIM_CUSTOM_COLUMN));

          dialog.button(buttonLabel("System.Button.Cancel")).click();
        });
  }

  @Test
  void okWritesEveryColumnBack() {
    StringOperationsMeta meta = metaWith(everyColumnSet());

    withDialog(
        openerFor(meta),
        bot -> {
          SWTBot dialog = dialogBot(bot);
          setCells(
              dialog.table().widget,
              Map.of(
                  TRIM_TYPE_COLUMN,
                  TrimType.BOTH.getDescription(),
                  TRIM_CHARACTERS_COLUMN,
                  TrimCharacters.WHITESPACE_NO_CONTROL.getDescription(),
                  TRIM_CUSTOM_COLUMN,
                  "\"'",
                  PAD_LEN_COLUMN,
                  "7"));
          dialog.button(buttonLabel("System.Button.OK")).click();
        });

    assertEquals(1, meta.getOperations().size());
    StringOperation saved = meta.getOperations().get(0);
    assertEquals("code", saved.getFieldInStream());
    assertEquals("code_out", saved.getFieldOutStream());
    assertEquals(TrimType.BOTH, saved.getTrimType());
    assertEquals(TrimCharacters.WHITESPACE_NO_CONTROL, saved.getTrimCharacters());
    assertEquals("\"'", saved.getTrimCustomCharacters());
    assertEquals(LowerUpper.UPPER, saved.getLowerUpper());
    assertEquals(Padding.RIGHT, saved.getPaddingType());
    assertEquals("*", saved.getPadChar());
    assertEquals("7", saved.getPadLen());
    assertEquals(InitCap.YES, saved.getInitCap());
    assertEquals(MaskXml.ESCAPE_XML, saved.getMaskXml());
    assertEquals(Digits.DIGITS_REMOVE, saved.getDigits());
    assertEquals(RemoveSpecialChars.TAB, saved.getRemoveSpecialChars());
  }

  /** An empty trim characters cell saves the default: whitespace. */
  @Test
  void anEmptyTrimCharactersCellSavesWhitespace() {
    StringOperationsMeta meta = metaWith(everyColumnSet());

    withDialog(
        openerFor(meta),
        bot -> {
          SWTBot dialog = dialogBot(bot);
          setCells(dialog.table().widget, Map.of(TRIM_CHARACTERS_COLUMN, ""));
          dialog.button(buttonLabel("System.Button.OK")).click();
        });

    assertEquals(TrimCharacters.WHITESPACE, meta.getOperations().get(0).getTrimCharacters());
  }

  private SWTBot dialogBot(SWTBot bot) {
    return bot.shell(DIALOG_TITLE).activate().bot();
  }

  private Consumer<Shell> openerFor(StringOperationsMeta meta) {
    PipelineMeta pipelineMeta = pipelineWith(meta);
    return parent -> new StringOperationsDialog(parent, new Variables(), meta, pipelineMeta).open();
  }

  private void setCells(Table table, Map<Integer, String> valuesByColumn) {
    display.syncExec(
        () -> valuesByColumn.forEach((column, value) -> table.getItem(0).setText(column, value)));
  }

  private static StringOperationsMeta metaWith(StringOperation... operations) {
    StringOperationsMeta meta = new StringOperationsMeta();
    for (StringOperation operation : operations) {
      meta.getOperations().add(operation);
    }
    return meta;
  }

  private static PipelineMeta pipelineWith(StringOperationsMeta meta) {
    String pluginId = PluginRegistry.getInstance().getPluginId(TransformPluginType.class, meta);
    assertNotNull(pluginId, "String operations must be registered via HopEnvironment.init()");
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.addTransform(new TransformMeta(pluginId, TRANSFORM_NAME, meta));
    return pipelineMeta;
  }
}
