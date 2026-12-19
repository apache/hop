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

package org.apache.hop.templates.gui;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.security.Permission;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.catalog.AvailableTemplate;
import org.apache.hop.templates.engine.FileAction;
import org.apache.hop.templates.engine.PlannedFile;
import org.apache.hop.templates.engine.TemplatePlan;
import org.apache.hop.templates.model.CatalogEntry;
import org.apache.hop.templates.model.TemplateType;

/** What the template dialogs decide, kept apart from SWT so it can be tested on its own. */
public final class TemplateGuiSupport {

  /** Where the user started from, which decides the templates offered and where they go. */
  public enum Purpose {
    /** Tools > Templates: any template; items go into the active project. */
    BROWSE,
    /** Add project > From a template: project templates only. */
    NEW_PROJECT,
    /** A folder in the file explorer: items templates only, into that folder. */
    ITEMS_IN_FOLDER
  }

  private TemplateGuiSupport() {}

  /**
   * Whether a template fits where the user started from.
   *
   * @param template a template from a catalog
   * @param purpose where the user started from
   * @param filter text the title, id or description has to contain, ignoring case; blank for all
   */
  public static boolean isShown(AvailableTemplate template, Purpose purpose, String filter) {
    CatalogEntry entry = template.getEntry();
    TemplateType type = entry.getType();
    if (purpose == Purpose.NEW_PROJECT && type != TemplateType.PROJECT) {
      return false;
    }
    if (purpose == Purpose.ITEMS_IN_FOLDER && type != TemplateType.ITEMS) {
      return false;
    }
    if (StringUtils.isBlank(filter)) {
      return true;
    }
    String needle = filter.trim().toLowerCase(Locale.ROOT);
    for (String text :
        List.of(
            StringUtils.defaultString(entry.getTitle()),
            StringUtils.defaultString(entry.getId()),
            StringUtils.defaultString(entry.getDescription()),
            String.join(" ", entry.getTags() == null ? List.of() : entry.getTags()))) {
      if (text.toLowerCase(Locale.ROOT).contains(needle)) {
        return true;
      }
    }
    return false;
  }

  /**
   * The permissions adding a template to an existing project takes in Hop Web: creating files,
   * creating folders for files in a folder, editing for files it replaces, and writing metadata for
   * metadata items. A new project takes nothing more than Add project does.
   *
   * @param plan the plan of the template
   * @param newProject true when the template creates a project
   * @return the permissions, possibly none
   */
  public static Set<Permission> neededPermissions(TemplatePlan plan, boolean newProject) {
    Set<Permission> needed = EnumSet.noneOf(Permission.class);
    if (newProject) {
      return needed;
    }
    for (PlannedFile file : plan.getFiles()) {
      if (!file.getAction().writes()) {
        continue;
      }
      needed.add(Permission.FILE_CREATE);
      if (file.getAction() == FileAction.OVERWRITE) {
        needed.add(Permission.FILE_EDIT);
      }
      if (file.isMetadata()) {
        needed.add(Permission.METADATA_WRITE);
      } else if (file.getTarget().contains("/")) {
        // the folder of the items, which adding the template creates when it is missing
        needed.add(Permission.EXPLORER_WRITE);
      }
    }
    return needed;
  }

  /**
   * The files to open once a template is added: those its {@code install.open} lists that were
   * written, as absolute names.
   *
   * @param plan the plan that was carried out
   * @param projectHome the home folder of the project
   * @param open the files the template asks to open, relative to the template
   */
  public static List<String> filesToOpen(TemplatePlan plan, String projectHome, List<String> open)
      throws HopException {
    List<String> filenames = new ArrayList<>();
    if (open == null || open.isEmpty()) {
      return filenames;
    }
    try {
      FileObject home = HopVfs.getFileObject(projectHome);
      for (String wanted : open) {
        for (PlannedFile file : plan.getFiles()) {
          if (file.getSource().equals(wanted) && file.getAction().writes()) {
            filenames.add(home.resolveFile(file.getTarget()).getName().getURI());
          }
        }
      }
    } catch (FileSystemException e) {
      throw new HopException("Unable to find the files to open in " + projectHome, e);
    }
    return filenames;
  }

  /**
   * A folder of the project relative to its home, as an items template takes it.
   *
   * @param projectHome the home folder of the project
   * @param folder a folder in it, such as one picked in the file explorer
   * @return the path relative to the home, empty for the home itself
   * @throws HopException when the folder isn't in the project
   */
  public static String relativeFolder(String projectHome, String folder) throws HopException {
    try {
      FileObject home = HopVfs.getFileObject(projectHome);
      FileObject target = HopVfs.getFileObject(folder);
      if (home.getName().equals(target.getName())) {
        return "";
      }
      if (!home.getName().isDescendent(target.getName())) {
        throw new HopException("Folder " + folder + " is not in the project home " + projectHome);
      }
      return home.getName().getRelativeName(target.getName());
    } catch (FileSystemException e) {
      throw new HopException("Unable to find folder " + folder, e);
    }
  }
}
