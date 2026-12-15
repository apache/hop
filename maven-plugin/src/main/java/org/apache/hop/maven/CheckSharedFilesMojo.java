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
package org.apache.hop.maven;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.apache.hop.core.plugins.manifest.PluginManifest;
import org.apache.maven.artifact.Artifact;
import org.apache.maven.plugin.AbstractMojo;
import org.apache.maven.plugin.MojoExecutionException;
import org.apache.maven.plugin.MojoFailureException;
import org.apache.maven.plugins.annotations.LifecyclePhase;
import org.apache.maven.plugins.annotations.Mojo;
import org.apache.maven.plugins.annotations.Parameter;
import org.apache.maven.plugins.annotations.ResolutionScope;
import org.apache.maven.project.MavenProject;

/**
 * Checks that plugin zips which install into the same Hop home agree on the files they share. The
 * project's own zip is the whole: every file of each zip dependency (the parts) must be in it with
 * the same content. Plugin manifests are left out, as each zip has its own.
 *
 * <p>The Beam plugins use it: each runner plugin is a part, the all-runners plugin the whole. Two
 * runner plugins installed side by side then write the same bytes to a path they share, and a
 * shared jar has the same version in every zip, since a different version would be a file the whole
 * does not have.
 */
@Mojo(
    name = "check-shared-files",
    defaultPhase = LifecyclePhase.VERIFY,
    requiresDependencyResolution = ResolutionScope.TEST,
    threadSafe = true)
public class CheckSharedFilesMojo extends AbstractMojo {

  @Parameter(defaultValue = "${project}", readonly = true, required = true)
  private MavenProject project;

  @Parameter(property = "hop.checkSharedFiles.skip", defaultValue = "false")
  private boolean skip;

  @Override
  public void execute() throws MojoExecutionException, MojoFailureException {
    if (skip) {
      getLog().info("Shared files check skipped");
      return;
    }
    Path whole =
        Path.of(project.getBuild().getDirectory(), project.getBuild().getFinalName() + ".zip");
    if (!Files.isRegularFile(whole)) {
      throw new MojoExecutionException("No zip at " + whole + ": run this after the assembly");
    }
    Map<String, Path> parts = new TreeMap<>();
    for (Artifact artifact : project.getArtifacts()) {
      if ("zip".equals(artifact.getType()) && artifact.getFile() != null) {
        parts.put(artifact.getArtifactId(), artifact.getFile().toPath());
      }
    }
    if (parts.isEmpty()) {
      throw new MojoExecutionException("No zip dependencies to compare with " + whole);
    }
    List<String> problems;
    try {
      problems = compare(whole, parts);
    } catch (IOException e) {
      throw new MojoExecutionException("Unable to compare the plugin zips", e);
    }
    if (!problems.isEmpty()) {
      problems.forEach(getLog()::error);
      throw new MojoFailureException(
          problems.size()
              + " file(s) of "
              + parts.keySet()
              + " differ from "
              + whole.getFileName()
              + ": pin the version in the shared dependencyManagement so every zip resolves the"
              + " same jar");
    }
    getLog().info("The files of " + parts.keySet() + " are all in " + whole.getFileName());
  }

  /**
   * @param whole the zip that must contain every file of the parts
   * @param parts the zips by name
   * @return one line per file of a part that the whole lacks or has with other content
   */
  static List<String> compare(Path whole, Map<String, Path> parts) throws IOException {
    Map<String, ZipEntry> wholeEntries = entries(whole);
    List<String> problems = new ArrayList<>();
    for (Map.Entry<String, Path> part : parts.entrySet()) {
      for (ZipEntry entry : entries(part.getValue()).values()) {
        ZipEntry other = wholeEntries.get(entry.getName());
        if (other == null) {
          problems.add(
              part.getKey() + ": " + entry.getName() + " is not in " + whole.getFileName());
        } else if (other.getCrc() != entry.getCrc() || other.getSize() != entry.getSize()) {
          problems.add(part.getKey() + ": " + entry.getName() + " has other content");
        }
      }
    }
    return problems;
  }

  private static Map<String, ZipEntry> entries(Path zip) throws IOException {
    Map<String, ZipEntry> result = new HashMap<>();
    try (ZipFile zipFile = new ZipFile(zip.toFile())) {
      Enumeration<? extends ZipEntry> e = zipFile.entries();
      while (e.hasMoreElements()) {
        ZipEntry entry = e.nextElement();
        String name = entry.getName();
        String fileName = name.substring(name.lastIndexOf('/') + 1);
        if (!entry.isDirectory() && !PluginManifest.isPluginManifestFileName(fileName)) {
          result.put(name, entry);
        }
      }
    }
    return result;
  }
}
