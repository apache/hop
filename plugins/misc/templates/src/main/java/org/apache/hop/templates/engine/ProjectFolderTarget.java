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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.config.ConfigFileSerializer;
import org.apache.hop.core.config.DescribedVariablesConfigFile;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.plugins.installspec.HopInstallSpecFiles;
import org.apache.hop.core.plugins.installspec.HopInstallSpecLoader;
import org.apache.hop.core.projects.IProjectsService;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;

/**
 * Adds a template to a project folder through HopVfs: an existing project, or a new one that is
 * registered once its files are written. Hop GUI, Hop Web and the command line all use it.
 *
 * <ul>
 *   <li>content goes into the project folder;
 *   <li>project variables go into the project configuration file, environment variables into the
 *       first configuration file of the environment;
 *   <li>requirements go into {@code hop-env.yaml} in the project folder.
 * </ul>
 *
 * <p>Every change is journaled. {@link #rollback()} removes added files and folders, restores
 * replaced files, and unregisters a new project and environment.
 */
public class ProjectFolderTarget implements ITemplateTarget {

  private interface IUndo {
    void undo() throws Exception;
  }

  private final ILogChannel log;
  private final IProjectsService projects;
  private final String projectName;
  private final String projectHome;
  private final IVariables variables;
  private final boolean newProject;
  private final String newEnvironment;
  private final Deque<IUndo> journal = new ArrayDeque<>();
  private Path backupFolder;
  private String newEnvironmentFile;

  private ProjectFolderTarget(
      ILogChannel log,
      IProjectsService projects,
      String projectName,
      String projectHome,
      IVariables variables,
      boolean newProject,
      String newEnvironment) {
    this.log = log;
    this.projects = projects;
    this.projectName = projectName;
    this.projectHome = projectHome;
    this.variables = projectVariables(variables, projectHome);
    this.newProject = newProject;
    this.newEnvironment = newEnvironment;
  }

  /** A registered project. */
  public static ProjectFolderTarget forProject(
      ILogChannel log, IProjectsService projects, String projectName, IVariables variables)
      throws HopException {
    String home = projects.getProjectHome(projectName, variables);
    if (StringUtils.isBlank(home)) {
      throw new HopException("Project '" + projectName + "' is not registered");
    }
    return new ProjectFolderTarget(log, projects, projectName, home, variables, false, null);
  }

  /**
   * A new project in {@code projectHome}, which must be missing or empty. It is registered with an
   * environment {@code environmentName} once the files are written; a blank environment name means
   * no environment.
   */
  public static ProjectFolderTarget forNewProject(
      ILogChannel log,
      IProjectsService projects,
      String projectName,
      String projectHome,
      String environmentName,
      IVariables variables)
      throws HopException {
    if (projects.listProjectNames().contains(projectName)) {
      throw new HopException("Project '" + projectName + "' exists already");
    }
    try {
      FileObject home = HopVfs.getFileObject(projectHome);
      if (home.exists() && (!home.isFolder() || home.getChildren().length > 0)) {
        throw new HopException("The folder for the new project is not empty: " + projectHome);
      }
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to check " + projectHome, e);
    }
    return new ProjectFolderTarget(
        log, projects, projectName, projectHome, variables, true, environmentName);
  }

  private static IVariables projectVariables(IVariables parent, String home) {
    IVariables variables = new Variables();
    if (parent != null) {
      variables.copyFrom(parent);
    }
    variables.setVariable("PROJECT_HOME", home);
    return variables;
  }

  @Override
  public String getDescription() {
    return newProject ? "new project '" + projectName + "'" : "project '" + projectName + "'";
  }

  public String getProjectHome() {
    return projectHome;
  }

  @Override
  public String getMetadataFolder() throws HopException {
    if (newProject) {
      return "metadata";
    }
    String folder = projects.getMetadataFolder(projectName, variables);
    try {
      FileObject home = HopVfs.getFileObject(projectHome);
      FileObject metadata = HopVfs.getFileObject(folder);
      if (!home.getName().isDescendent(metadata.getName())) {
        throw new HopException(
            "The metadata folder of project '"
                + projectName
                + "' is outside the project folder: "
                + folder);
      }
      return home.getName().getRelativeName(metadata.getName());
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to find the metadata folder of " + projectName, e);
    }
  }

  private FileObject file(String path) throws HopException {
    try {
      FileObject home = HopVfs.getFileObject(projectHome);
      FileObject file = home.resolveFile(TemplateZip.checkedName(path));
      if (!home.getName().isDescendent(file.getName())) {
        throw new HopException("'" + path + "' is outside the project folder");
      }
      return file;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to resolve " + path + " in " + projectHome, e);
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
    return sha256(file(path));
  }

  static String sha256(FileObject file) throws HopException {
    try {
      if (!file.exists() || !file.isFile()) {
        return null;
      }
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      try (InputStream in = new DigestInputStream(HopVfs.getInputStream(file), digest)) {
        in.transferTo(OutputStream.nullOutputStream());
      }
      return HexFormat.of().formatHex(digest.digest());
    } catch (Exception e) {
      throw new HopException("Unable to read " + file.getName(), e);
    }
  }

  @Override
  public void writeFile(String path, InputStream content) throws HopException {
    write(file(path), content);
  }

  /** Write a file, journaling what it replaces or creates. */
  private void write(FileObject file, InputStream content) throws HopException {
    try {
      createFolders(file.getParent());
      if (file.exists()) {
        Path backup = backup(file);
        journal.push(() -> restore(backup, file));
      } else {
        journal.push(file::delete);
      }
      try (OutputStream out = HopVfs.getOutputStream(file, false)) {
        content.transferTo(out);
      }
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to write " + file.getName(), e);
    }
  }

  private void createFolders(FileObject folder) throws Exception {
    List<FileObject> missing = new ArrayList<>();
    for (FileObject f = folder; f != null && !f.exists(); f = f.getParent()) {
      missing.add(f);
    }
    for (int i = missing.size() - 1; i >= 0; i--) {
      FileObject created = missing.get(i);
      created.createFolder();
      journal.push(
          () -> {
            if (created.exists() && created.getChildren().length == 0) {
              created.delete();
            }
          });
    }
  }

  @SuppressWarnings("java:S5443") // an owner-only temporary folder, used by this process only
  private Path backup(FileObject file) throws IOException, HopException {
    if (backupFolder == null) {
      backupFolder = Files.createTempDirectory("hop-template-backup");
    }
    Path backup = Files.createTempFile(backupFolder, "file", ".bak");
    try (InputStream in = HopVfs.getInputStream(file)) {
      Files.copy(in, backup, StandardCopyOption.REPLACE_EXISTING);
    }
    return backup;
  }

  private static void restore(Path backup, FileObject file) throws Exception {
    try (InputStream in = Files.newInputStream(backup);
        OutputStream out = HopVfs.getOutputStream(file, false)) {
      in.transferTo(out);
    }
  }

  @Override
  public void filesWritten() throws HopException {
    if (!newProject) {
      return;
    }
    try {
      // a template without files leaves the folder to be created here, where the undo sees it
      createFolders(HopVfs.getFileObject(projectHome));
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to create " + projectHome, e);
    }
    String createdConfigFile = projects.addProject(projectName, projectHome, variables);
    if (createdConfigFile != null) {
      FileObject configFile = HopVfs.getFileObject(createdConfigFile);
      journal.push(configFile::delete);
    }
    journal.push(() -> projects.removeProject(projectName));
    if (StringUtils.isNotBlank(newEnvironment)) {
      newEnvironmentFile =
          projects.suggestEnvironmentConfigFile(projectName, newEnvironment, variables);
      projects.addEnvironment(
          newEnvironment, projectName, "Development", List.of(newEnvironmentFile));
      journal.push(() -> projects.removeEnvironment(newEnvironment));
      try {
        FileObject file = HopVfs.getFileObject(newEnvironmentFile);
        if (!file.exists()) {
          writeEnvironmentFile(file, List.of());
        }
      } catch (HopException e) {
        throw e;
      } catch (Exception e) {
        throw new HopException("Unable to create " + newEnvironmentFile, e);
      }
    }
  }

  @Override
  public List<DescribedVariable> getProjectVariables() throws HopException {
    if (newProject && !projects.listProjectNames().contains(projectName)) {
      return new ArrayList<>();
    }
    return projects.getProjectVariables(projectName, variables);
  }

  @Override
  public void setProjectVariables(List<DescribedVariable> projectVariables) throws HopException {
    if (projectVariables.isEmpty()) {
      return;
    }
    List<DescribedVariable> before = getProjectVariables();
    projects.setProjectVariables(projectName, projectVariables, variables);
    journal.push(
        () -> {
          List<String> added = new ArrayList<>();
          List<DescribedVariable> previous = new ArrayList<>();
          for (DescribedVariable variable : projectVariables) {
            DescribedVariable old = find(before, variable.getName());
            if (old == null) {
              added.add(variable.getName());
            } else {
              previous.add(old);
            }
          }
          projects.removeProjectVariables(projectName, added, variables);
          projects.setProjectVariables(projectName, previous, variables);
        });
  }

  @Override
  public List<String> getEnvironments() throws HopException {
    if (newProject) {
      return StringUtils.isBlank(newEnvironment) ? List.of() : List.of(newEnvironment);
    }
    return projects.listEnvironments(projectName);
  }

  /** The configuration file environment variables of {@code environment} go into. */
  private String environmentFile(String environment) throws HopException {
    if (newProject && environment.equals(newEnvironment)) {
      if (newEnvironmentFile == null) {
        newEnvironmentFile =
            projects.suggestEnvironmentConfigFile(projectName, newEnvironment, variables);
      }
      return newEnvironmentFile;
    }
    List<String> files = projects.getEnvironmentConfigFiles(environment);
    if (files.isEmpty()) {
      throw new HopException(
          "Environment '"
              + environment
              + "' has no configuration file to put the template's environment variables in");
    }
    return variables.resolve(files.get(0));
  }

  @Override
  public List<DescribedVariable> getEnvironmentVariables(String environment) throws HopException {
    if (newProject && environment.equals(newEnvironment) && newEnvironmentFile == null) {
      // Planning a new project: its environment does not exist yet.
      return new ArrayList<>();
    }
    String filename = environmentFile(environment);
    try {
      if (!HopVfs.getFileObject(filename).exists()) {
        return new ArrayList<>();
      }
    } catch (Exception e) {
      throw new HopException("Unable to check " + filename, e);
    }
    DescribedVariablesConfigFile configFile = new DescribedVariablesConfigFile(filename);
    configFile.readFromFile();
    return new ArrayList<>(configFile.getDescribedVariables());
  }

  @Override
  public void setEnvironmentVariables(String environment, List<DescribedVariable> values)
      throws HopException {
    if (values.isEmpty()) {
      return;
    }
    List<DescribedVariable> merged = getEnvironmentVariables(environment);
    for (DescribedVariable value : values) {
      DescribedVariable existing = find(merged, value.getName());
      if (existing == null) {
        merged.add(new DescribedVariable(value));
      } else {
        existing.setValue(value.getValue());
        existing.setDescription(value.getDescription());
      }
    }
    writeEnvironmentFile(HopVfs.getFileObject(environmentFile(environment)), merged);
  }

  private void writeEnvironmentFile(FileObject file, List<DescribedVariable> values)
      throws HopException {
    try {
      createFolders(file.getParent());
      if (file.exists()) {
        Path backup = backup(file);
        journal.push(() -> restore(backup, file));
      } else {
        journal.push(file::delete);
      }
      DescribedVariablesConfigFile configFile =
          new DescribedVariablesConfigFile(file.getName().getURI());
      configFile.setSerializer(new ConfigFileSerializer());
      configFile.setDescribedVariables(values);
      configFile.saveToFile();
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to write " + file.getName(), e);
    }
  }

  @Override
  public HopInstallSpec getRequirements() throws HopException {
    FileObject file = file(HopInstallSpecFiles.DEFAULT_FILENAME);
    try {
      if (!file.exists()) {
        return new HopInstallSpec();
      }
    } catch (Exception e) {
      throw new HopException("Unable to check " + file.getName(), e);
    }
    return HopInstallSpecLoader.load(file.getName().getURI(), variables);
  }

  @Override
  public void setRequirements(HopInstallSpec requirements) throws HopException {
    FileObject file = file(HopInstallSpecFiles.DEFAULT_FILENAME);
    try {
      if (file.exists()) {
        Path backup = backup(file);
        journal.push(() -> restore(backup, file));
      } else {
        createFolders(file.getParent());
        journal.push(file::delete);
      }
    } catch (Exception e) {
      throw new HopException("Unable to back up " + file.getName(), e);
    }
    HopInstallSpecLoader.save(file.getName().getURI(), requirements, variables);
  }

  @Override
  public void commit() {
    journal.clear();
    deleteBackups();
  }

  @Override
  public void rollback() {
    while (!journal.isEmpty()) {
      IUndo undo = journal.pop();
      try {
        undo.undo();
      } catch (Exception e) {
        log.logError("Unable to undo a change while removing a failed template", e);
      }
    }
    deleteBackups();
  }

  private void deleteBackups() {
    if (backupFolder == null) {
      return;
    }
    try (var walk = Files.walk(backupFolder)) {
      walk.sorted(Comparator.reverseOrder())
          .forEach(
              p -> {
                try {
                  Files.deleteIfExists(p);
                } catch (IOException e) {
                  log.logDetailed("Unable to delete " + p + ": " + e.getMessage());
                }
              });
    } catch (IOException e) {
      log.logDetailed("Unable to delete " + backupFolder + ": " + e.getMessage());
    }
    backupFolder = null;
  }

  private static DescribedVariable find(List<DescribedVariable> list, String name) {
    for (DescribedVariable variable : list) {
      if (variable.getName() != null && variable.getName().equals(name)) {
        return variable;
      }
    }
    return null;
  }
}
