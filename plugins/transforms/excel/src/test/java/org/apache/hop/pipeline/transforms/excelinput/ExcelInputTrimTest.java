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

package org.apache.hop.pipeline.transforms.excelinput;

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.junit.TrimWitness;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.apache.poi.ss.usermodel.Row;
import org.apache.poi.ss.usermodel.Sheet;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/** The trim type of an Excel input field trims the characters Hop trims. Issue #2836. */
class ExcelInputTrimTest extends BaseExcelParsingTest {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  /** A workbook is XML inside, so use the witness without control characters. */
  private static final TrimWitness WITNESS = TrimWitness.XML;

  private static final IValueMeta.TrimType[] TRIM_TYPES = {
    null,
    IValueMeta.TrimType.NONE,
    IValueMeta.TrimType.LEFT,
    IValueMeta.TrimType.RIGHT,
    IValueMeta.TrimType.BOTH
  };

  @TempDir Path folder;

  @Test
  void trimsEachFieldByItsTrimType() throws Exception {
    Path file = folder.resolve("witness.xlsx");
    try (XSSFWorkbook workbook = new XSSFWorkbook();
        OutputStream out = Files.newOutputStream(file)) {
      Sheet sheet = workbook.createSheet("Sheet1");
      Row header = sheet.createRow(0);
      Row values = sheet.createRow(1);
      for (int i = 0; i < TRIM_TYPES.length; i++) {
        header.createCell(i).setCellValue("f" + i);
        values.createCell(i).setCellValue(WITNESS.value());
      }
      workbook.write(out);
    }

    meta.setSpreadSheetType(SpreadSheetType.POI);
    ExcelInputMeta.EIFile eiFile = new ExcelInputMeta.EIFile();
    eiFile.setName(file.toString());
    eiFile.setMask("");
    eiFile.setExcludeMask("");
    eiFile.setRequired("Y");
    eiFile.setIncludeSubFolders("N");
    meta.getFiles().add(eiFile);
    transform =
        new ExcelInput(transformMeta, meta, new ExcelInputData(), 1, pipelineMeta, pipeline);
    transform.init();
    transform.addRowListener(rowListener);

    ExcelInputField[] fields = new ExcelInputField[TRIM_TYPES.length];
    for (int i = 0; i < TRIM_TYPES.length; i++) {
      fields[i] = new ExcelInputField("f" + i, -1, -1);
      fields[i].setTrimType(TRIM_TYPES[i]);
    }
    setFields(fields);

    process();

    check(
        new Object[][] {
          {
            WITNESS.trimmed(IValueMeta.TRIM_TYPE_NONE),
            WITNESS.trimmed(IValueMeta.TRIM_TYPE_NONE),
            WITNESS.trimmed(IValueMeta.TRIM_TYPE_LEFT),
            WITNESS.trimmed(IValueMeta.TRIM_TYPE_RIGHT),
            WITNESS.trimmed(IValueMeta.TRIM_TYPE_BOTH)
          }
        });
  }
}
