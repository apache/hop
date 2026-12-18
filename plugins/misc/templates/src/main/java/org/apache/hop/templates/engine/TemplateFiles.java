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

package org.apache.hop.templates.engine;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;

/** Reading and listing files for the targets that keep content in a folder. */
final class TemplateFiles {

  private TemplateFiles() {}

  static InputStream read(FileObject file) throws HopException {
    try {
      if (!file.exists() || !file.isFile()) {
        return null;
      }
      return HopVfs.getInputStream(file);
    } catch (Exception e) {
      throw new HopException("Unable to read " + file.getName(), e);
    }
  }

  static List<String> list(FileObject folder) throws HopException {
    try {
      if (!folder.exists() || !folder.isFolder()) {
        return Collections.emptyList();
      }
      List<String> names = new ArrayList<>();
      for (FileObject child : folder.getChildren()) {
        if (child.getType() == FileType.FILE) {
          names.add(child.getName().getBaseName());
        }
      }
      Collections.sort(names);
      return names;
    } catch (Exception e) {
      throw new HopException("Unable to list " + folder.getName(), e);
    }
  }
}
