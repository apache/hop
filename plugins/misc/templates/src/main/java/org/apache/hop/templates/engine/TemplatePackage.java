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
import java.util.TreeSet;
import lombok.Getter;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileType;
import org.apache.commons.vfs2.Selectors;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateYaml;

/**
 * A template ready to be planned: its descriptor, the folder its files are in, and those files as
 * paths relative to that folder.
 */
@Getter
public class TemplatePackage {
  private final TemplateDescriptor descriptor;
  private final FileObject baseFolder;
  private final List<String> files;

  public TemplatePackage(TemplateDescriptor descriptor, FileObject baseFolder, List<String> files) {
    this.descriptor = descriptor;
    this.baseFolder = baseFolder;
    this.files = Collections.unmodifiableList(new ArrayList<>(files));
  }

  /**
   * A template folder with a {@code template.yaml} at its root. Its files are those the descriptor
   * lists, or every file in the folder apart from the descriptor and hidden files and folders.
   */
  public static TemplatePackage fromFolder(FileObject folder) throws HopException {
    try {
      FileObject descriptorFile = folder.resolveFile(TemplateDescriptor.FILENAME);
      if (!descriptorFile.exists()) {
        throw new HopException("No " + TemplateDescriptor.FILENAME + " in " + folder.getName());
      }
      TemplateDescriptor descriptor = read(descriptorFile);
      List<String> files =
          descriptor.getFiles() == null || descriptor.getFiles().isEmpty()
              ? listFiles(folder, folder)
              : expand(folder, descriptor.getFiles());
      files.remove(TemplateDescriptor.FILENAME);
      exclude(files, descriptor.getExclude());
      return new TemplatePackage(descriptor, folder, files);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read the template in " + folder.getName(), e);
    }
  }

  /**
   * A descriptor kept apart from its files, as the samples do: {@code
   * samples/.templates/<id>.template.yaml} describes files in {@code samples}, listed in the
   * descriptor.
   */
  public static TemplatePackage fromDescriptor(FileObject descriptorFile, FileObject baseFolder)
      throws HopException {
    TemplateDescriptor descriptor = read(descriptorFile);
    if (descriptor.getFiles() == null || descriptor.getFiles().isEmpty()) {
      throw new HopException(
          descriptorFile.getName().getBaseName() + " must list the files of the template");
    }
    try {
      List<String> files = expand(baseFolder, descriptor.getFiles());
      exclude(files, descriptor.getExclude());
      return new TemplatePackage(descriptor, baseFolder, files);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read the template " + descriptorFile.getName(), e);
    }
  }

  public static TemplateDescriptor read(FileObject descriptorFile) throws HopException {
    try (InputStream in = HopVfs.getInputStream(descriptorFile)) {
      return TemplateYaml.readDescriptor(in, descriptorFile.getName().getBaseName());
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read " + descriptorFile.getName(), e);
    }
  }

  /**
   * Leave out the excluded files: a path names a file, or a folder and every file in it. Checked
   * like the listed files, but a path that does not exist excludes nothing.
   */
  private static void exclude(List<String> files, List<String> excluded) throws HopException {
    if (excluded == null) {
      return;
    }
    for (String path : excluded) {
      String folder =
          TemplateZip.checkedName(path.endsWith("/") ? path.substring(0, path.length() - 1) : path);
      files.removeIf(file -> file.equals(folder) || file.startsWith(folder + "/"));
    }
  }

  /**
   * Each listed path, or for a folder every file in it, checked to stay inside {@code base}. {@code
   * .} is the whole folder.
   */
  private static List<String> expand(FileObject base, List<String> listed) throws Exception {
    TreeSet<String> files = new TreeSet<>();
    for (String path : listed) {
      if (".".equals(path) || "./".equals(path)) {
        files.addAll(listFiles(base, base));
        continue;
      }
      String safe =
          TemplateZip.checkedName(path.endsWith("/") ? path.substring(0, path.length() - 1) : path);
      FileObject file = base.resolveFile(safe);
      if (!base.getName().isDescendent(file.getName())) {
        throw new HopException("'" + path + "' is outside the template folder");
      }
      if (!file.exists()) {
        throw new HopException("'" + path + "' is listed but does not exist");
      }
      if (file.getType() == FileType.FOLDER) {
        files.addAll(listFiles(base, file));
      } else {
        files.add(base.getName().getRelativeName(file.getName()));
      }
    }
    return new ArrayList<>(files);
  }

  /** The files under {@code folder}, relative to {@code base}, without hidden files or folders. */
  private static List<String> listFiles(FileObject base, FileObject folder) throws Exception {
    TreeSet<String> files = new TreeSet<>();
    FileObject[] found = folder.findFiles(Selectors.SELECT_FILES);
    if (found != null) {
      for (FileObject file : found) {
        String relative = base.getName().getRelativeName(file.getName());
        if (!isHidden(base.getName().getRelativeName(folder.getName()), relative)) {
          files.add(relative);
        }
      }
    }
    return new ArrayList<>(files);
  }

  /** A file is hidden when any part of its path below the listed folder starts with a dot. */
  private static boolean isHidden(String folder, String relative) {
    String below =
        ".".equals(folder) || relative.equals(folder) || !relative.startsWith(folder + "/")
            ? relative
            : relative.substring(folder.length() + 1);
    for (String segment : below.split("/")) {
      if (segment.startsWith(".")) {
        return true;
      }
    }
    return false;
  }

  public FileObject resolve(String relativePath) throws HopException {
    try {
      return baseFolder.resolveFile(relativePath);
    } catch (Exception e) {
      throw new HopException("Unable to find " + relativePath + " in the template", e);
    }
  }
}
