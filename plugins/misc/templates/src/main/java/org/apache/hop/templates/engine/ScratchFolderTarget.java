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
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.vfs.HopVfs;

/**
 * Adds a template to a plain folder and keeps variables and requirements in memory. Used by {@code
 * hop template test} to try a template without registering a project, and by tests.
 */
public class ScratchFolderTarget implements ITemplateTarget {
  private final FileObject root;
  private final List<DescribedVariable> projectVariables = new ArrayList<>();
  private final Map<String, List<DescribedVariable>> environments = new LinkedHashMap<>();
  private HopInstallSpec requirements = new HopInstallSpec();
  private boolean committed;
  private boolean rolledBack;

  public ScratchFolderTarget(FileObject root, List<String> environmentNames) {
    this.root = root;
    for (String name : environmentNames) {
      environments.put(name, new ArrayList<>());
    }
  }

  @Override
  public String getDescription() {
    return "folder " + root.getName().getPath();
  }

  @Override
  public String getMetadataFolder() {
    return "metadata";
  }

  private FileObject file(String path) throws HopException {
    try {
      FileObject file = root.resolveFile(TemplateZip.checkedName(path));
      if (!root.getName().isDescendent(file.getName())) {
        throw new HopException("'" + path + "' is outside " + root.getName());
      }
      return file;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to resolve " + path, e);
    }
  }

  @Override
  public InputStream readFile(String path) throws HopException {
    return TemplateFiles.read(file(path));
  }

  @Override
  public List<String> listFiles(String folder) throws HopException {
    return TemplateFiles.list(file(folder));
  }

  @Override
  public String sha256(String path) throws HopException {
    return ProjectFolderTarget.sha256(file(path));
  }

  @Override
  public void writeFile(String path, InputStream content) throws HopException {
    FileObject file = file(path);
    try {
      file.getParent().createFolder();
      try (OutputStream out = HopVfs.getOutputStream(file, false)) {
        content.transferTo(out);
      }
    } catch (Exception e) {
      throw new HopException("Unable to write " + path, e);
    }
  }

  @Override
  public List<DescribedVariable> getProjectVariables() {
    return new ArrayList<>(projectVariables);
  }

  @Override
  public void setProjectVariables(List<DescribedVariable> variables) {
    merge(projectVariables, variables);
  }

  @Override
  public List<String> getEnvironments() {
    return new ArrayList<>(environments.keySet());
  }

  @Override
  public List<DescribedVariable> getEnvironmentVariables(String environment) throws HopException {
    List<DescribedVariable> values = environments.get(environment);
    if (values == null) {
      throw new HopException("No environment " + environment);
    }
    return new ArrayList<>(values);
  }

  @Override
  public void setEnvironmentVariables(String environment, List<DescribedVariable> variables)
      throws HopException {
    List<DescribedVariable> values = environments.get(environment);
    if (values == null) {
      throw new HopException("No environment " + environment);
    }
    merge(values, variables);
  }

  private static void merge(List<DescribedVariable> into, List<DescribedVariable> values) {
    for (DescribedVariable value : values) {
      into.removeIf(v -> v.getName().equals(value.getName()));
      into.add(new DescribedVariable(value));
    }
  }

  @Override
  public HopInstallSpec getRequirements() {
    return requirements;
  }

  @Override
  public void setRequirements(HopInstallSpec requirements) {
    this.requirements = requirements;
  }

  @Override
  public void commit() {
    committed = true;
  }

  @Override
  public void rollback() {
    rolledBack = true;
  }

  public boolean isCommitted() {
    return committed;
  }

  public boolean isRolledBack() {
    return rolledBack;
  }
}
