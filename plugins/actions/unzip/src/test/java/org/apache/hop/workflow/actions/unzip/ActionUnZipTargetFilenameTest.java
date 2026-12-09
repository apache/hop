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

package org.apache.hop.workflow.actions.unzip;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.LocalDateTime;
import java.time.ZoneId;
import org.apache.commons.vfs2.FileContent;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileType;
import org.junit.jupiter.api.Test;

/**
 * The date and time added to the name of an unzipped file follow the format of the action, for
 * every file it writes, whatever other unzip actions do.
 */
class ActionUnZipTargetFilenameTest {

  /** 2024-04-15 10:20:30.000 local time. */
  private static final long MODIFIED =
      LocalDateTime.of(2024, 4, 15, 10, 20, 30)
          .atZone(ZoneId.systemDefault())
          .toInstant()
          .toEpochMilli();

  @Test
  void everyFileGetsTheDateAndTheTime() throws Exception {
    ActionUnZip action = originalTimestamp(new ActionUnZip("unzip"));
    action.setAddDate(true);
    action.setAddTime(true);

    assertEquals("/out/a_20240415_102030000.txt", action.getTargetFilename(file("/out/a.txt")));
    assertEquals("/out/b_20240415_102030000.txt", action.getTargetFilename(file("/out/b.txt")));
    assertEquals("/out/c_20240415_102030000.csv", action.getTargetFilename(file("/out/c.csv")));
  }

  @Test
  void twoActionsKeepTheirOwnFormat() throws Exception {
    ActionUnZip byDay = originalTimestamp(new ActionUnZip("by day"));
    byDay.setSpecifyFormat(true);
    byDay.setDateTimeFormat("yyyyMMdd");
    ActionUnZip byMinute = originalTimestamp(new ActionUnZip("by minute"));
    byMinute.setSpecifyFormat(true);
    byMinute.setDateTimeFormat("HHmm");

    assertEquals("/out/a20240415.txt", byDay.getTargetFilename(file("/out/a.txt")));
    assertEquals("/out/a1020.txt", byMinute.getTargetFilename(file("/out/a.txt")));
    assertEquals("/out/b20240415.txt", byDay.getTargetFilename(file("/out/b.txt")));
  }

  private static ActionUnZip originalTimestamp(ActionUnZip action) {
    action.setAddOriginalTimestamp(true);
    return action;
  }

  private static FileObject file(String path) throws Exception {
    FileObject file = mock(FileObject.class);
    FileName name = mock(FileName.class);
    FileContent content = mock(FileContent.class);
    when(file.getName()).thenReturn(name);
    when(name.getPath()).thenReturn(path);
    when(file.getType()).thenReturn(FileType.FILE);
    when(file.getContent()).thenReturn(content);
    when(content.getLastModifiedTime()).thenReturn(MODIFIED);
    return file;
  }
}
