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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.TemplateType;
import org.apache.hop.templates.model.TemplateVariable;

/**
 * Checks a template before it is published ({@code hop template validate}): that it describes
 * itself, is self-contained, holds no secrets and declares the variables it uses.
 */
public final class TemplateValidator {

  private static final Pattern ID = Pattern.compile("^[a-z0-9][a-z0-9._-]{0,99}$");
  private static final Pattern VARIABLE = Pattern.compile("\\$\\{([^}{$]+)}");
  private static final Pattern XML_PASSWORD =
      Pattern.compile("<(password|[a-z_]*_password)>([^<]+)</\\1>", Pattern.CASE_INSENSITIVE);
  private static final Pattern JSON_PASSWORD =
      Pattern.compile("\"(password|[A-Za-z]*Password)\"\\s*:\\s*\"([^\"]+)\"");

  /** A password Hop encoded: an empty one is written as {@code Encrypted } and nothing more. */
  private static final Pattern ENCRYPTED = Pattern.compile("Encrypted [0-9a-fA-F]+");

  /** A Set variables transform or action, which sets the variables it names for the template. */
  private static final Pattern SETS_VARIABLES =
      Pattern.compile(
          "<(transform|action)>(?:(?!</\\1>).)*?<type>(?:SetVariable|SET_VARIABLES)</type>"
              + "(?:(?!</\\1>).)*</\\1>",
          Pattern.DOTALL);

  private static final Pattern VARIABLE_NAME =
      Pattern.compile("<variable_name>\\s*+([^<$]*[^<$\\s])\\s*</variable_name>");

  /** The variables a run configuration sets: {@code "configurationVariables": [{"name": ...}]}. */
  private static final Pattern CONFIGURATION_VARIABLES =
      Pattern.compile("\"configurationVariables\"\\s*:\\s*\\[(.*?)]", Pattern.DOTALL);

  private static final Pattern JSON_NAME = Pattern.compile("\"name\"\\s*:\\s*\"([^\"$]+)\"");

  private static final Pattern PARAMETER =
      Pattern.compile("<parameter>\\s*<name>([^<]+)</name>", Pattern.MULTILINE);

  /** Text files are read for the checks; others are only counted. */
  private static final Set<String> TEXT_EXTENSIONS =
      Set.of("hpl", "hwf", "json", "xml", "yaml", "yml", "properties", "sql", "txt", "csv", "md");

  /** Variables Hop sets itself, which a template does not declare. */
  private static final List<String> BUILT_IN_PREFIXES =
      List.of(
          "Internal.",
          "HOP_",
          "PROJECT_HOME",
          "PARENT_PROJECT_",
          "java.",
          "user.",
          "os.",
          "file.",
          "line.",
          "path.",
          "jetty.");

  /** The result of a validation. */
  @Getter
  public static class Result {
    private final List<String> errors = new ArrayList<>();
    private final List<String> warnings = new ArrayList<>();

    public boolean isValid() {
      return errors.isEmpty();
    }
  }

  private TemplateValidator() {}

  public static boolean isValidId(String id) {
    return id != null && ID.matcher(id).matches();
  }

  public static Result validate(TemplatePackage templatePackage) throws HopException {
    Result result = new Result();
    TemplateDescriptor descriptor = templatePackage.getDescriptor();
    checkDescriptor(descriptor, templatePackage, result);

    Set<String> declared = new TreeSet<>();
    if (descriptor.getVariables() != null) {
      for (TemplateVariable variable : descriptor.getVariables()) {
        if (StringUtils.isNotBlank(variable.getName())) {
          declared.add(variable.getName());
        }
      }
    }
    Set<String> used = new TreeSet<>();
    long total = 0;
    if (templatePackage.getFiles().size() > TemplateZip.MAX_ENTRIES) {
      result.getErrors().add("More than " + TemplateZip.MAX_ENTRIES + " files");
    }
    for (String file : templatePackage.getFiles()) {
      FileObject fileObject = templatePackage.resolve(file);
      try {
        total += fileObject.getContent().getSize();
      } catch (Exception e) {
        throw new HopException("Unable to read " + file, e);
      }
      if (descriptor.getType() == TemplateType.ITEMS
          && TemplatePlanner.PROJECT_FILES.contains(file)) {
        result.getErrors().add(file + ": an items template cannot contain project files");
      }
      String extension = StringUtils.substringAfterLast(file, ".").toLowerCase(Locale.ROOT);
      if (!TEXT_EXTENSIONS.contains(extension)) {
        continue;
      }
      String text = read(fileObject, file);
      checkText(file, text, descriptor, used, declared, result);
    }
    if (total > TemplateLocations.MAX_ARCHIVE_BYTES) {
      result
          .getErrors()
          .add(
              "The template holds "
                  + total
                  + " bytes, more than "
                  + TemplateLocations.MAX_ARCHIVE_BYTES);
    }
    for (String name : used) {
      if (!declared.contains(name) && !isBuiltIn(name)) {
        result
            .getErrors()
            .add("Variable ${" + name + "} is used but not declared in template.yaml");
      }
    }
    for (String name : declared) {
      if (!used.contains(name)) {
        result.getWarnings().add("Variable " + name + " is declared but not used");
      }
    }
    return result;
  }

  private static void checkDescriptor(
      TemplateDescriptor descriptor, TemplatePackage templatePackage, Result result) {
    if (!isValidId(descriptor.getId())) {
      result
          .getErrors()
          .add("id must be lower case letters, digits, '.', '_' or '-': " + descriptor.getId());
    }
    if (StringUtils.isBlank(descriptor.getVersion())) {
      result.getErrors().add("version is missing");
    }
    if (descriptor.getType() == null) {
      result.getErrors().add("type is missing: use project or items");
    }
    if (StringUtils.isBlank(descriptor.getTitle())) {
      result.getErrors().add("title is missing");
    }
    if (StringUtils.isBlank(descriptor.getLicence())) {
      result.getWarnings().add("licence is missing");
    }
    if (!TemplateDescriptor.SCHEMA_VERSION.equals(descriptor.getSchemaVersion())) {
      result.getWarnings().add("schemaVersion " + descriptor.getSchemaVersion() + " is not 1.0");
    }
    if (descriptor.getRequires() != null) {
      for (HopInstallSpec.PluginRef plugin : nullSafe(descriptor.getRequires().getPlugins())) {
        checkVersion("plugin " + plugin.getArtifactId(), plugin.getVersion(), result);
      }
      for (HopInstallSpec.DependencyRef jar :
          nullSafe(descriptor.getRequires().getDependencies())) {
        checkVersion("jar " + jar.getArtifactId(), jar.getVersion(), result);
      }
    }
    if (descriptor.getVariables() != null) {
      for (TemplateVariable variable : descriptor.getVariables()) {
        if (variable.isSecret() && StringUtils.isNotEmpty(variable.getDefaultValue())) {
          result.getErrors().add("Secret variable " + variable.getName() + " has a default value");
        }
      }
    }
    if (descriptor.getInstall() != null) {
      for (String open : nullSafe(descriptor.getInstall().getOpen())) {
        if (!templatePackage.getFiles().contains(open)) {
          result.getErrors().add("install.open lists " + open + ", which is not in the template");
        }
      }
    }
  }

  /** hop-env.yaml takes an exact version, or none for the version of Hop. */
  private static void checkVersion(String what, String version, Result result) {
    if (version != null
        && (version.contains("[") || version.contains("(") || version.contains(","))) {
      result
          .getErrors()
          .add(
              what + ": use an exact version or none, as in hop-env.yaml, not a range: " + version);
    }
  }

  private static void checkText(
      String file,
      String text,
      TemplateDescriptor descriptor,
      Set<String> used,
      Set<String> declared,
      Result result) {
    if (descriptor.getType() == TemplateType.ITEMS && text.contains("${PROJECT_HOME}")) {
      result
          .getErrors()
          .add(
              file
                  + ": uses ${PROJECT_HOME}; an items template is added to a folder of the user's"
                  + " choice, so refer to files relative to the pipeline or workflow instead");
    }
    if (ENCRYPTED.matcher(text).find()) {
      result.getErrors().add(file + ": holds an encrypted password; use a variable instead");
    }
    Matcher xml = XML_PASSWORD.matcher(text);
    while (xml.find()) {
      if (!xml.group(2).contains("${") && !isEmptyPassword(xml.group(2))) {
        result.getErrors().add(file + ": holds a password in " + xml.group(1) + "; use a variable");
      }
    }
    Matcher json = JSON_PASSWORD.matcher(text);
    while (json.find()) {
      if (!json.group(2).contains("${") && !isEmptyPassword(json.group(2))) {
        result
            .getErrors()
            .add(file + ": holds a password in " + json.group(1) + "; use a variable");
      }
    }
    Matcher parameter = PARAMETER.matcher(text);
    while (parameter.find()) {
      declared.add(parameter.group(1).trim());
    }
    // A variable the template sets itself, in a run configuration or while it runs, needs no
    // value from the user
    if (file.startsWith("metadata/pipeline-run-configuration/")
        || file.startsWith("metadata/workflow-run-configuration/")) {
      Matcher configuration = CONFIGURATION_VARIABLES.matcher(text);
      while (configuration.find()) {
        Matcher name = JSON_NAME.matcher(configuration.group(1));
        while (name.find()) {
          declared.add(name.group(1).trim());
        }
      }
    }
    Matcher setter = SETS_VARIABLES.matcher(text);
    while (setter.find()) {
      Matcher name = VARIABLE_NAME.matcher(setter.group());
      while (name.find()) {
        declared.add(name.group(1));
      }
    }
    Matcher variable = VARIABLE.matcher(text);
    while (variable.find()) {
      used.add(variable.group(1).trim());
    }
  }

  /** An empty password as Hop encodes it: {@code Encrypted } with nothing after it. */
  private static boolean isEmptyPassword(String value) {
    String stripped = value.strip();
    return stripped.isEmpty() || "Encrypted".equals(stripped);
  }

  private static boolean isBuiltIn(String name) {
    for (String prefix : BUILT_IN_PREFIXES) {
      if (name.startsWith(prefix)) {
        return true;
      }
    }
    return false;
  }

  private static String read(FileObject file, String name) throws HopException {
    try (InputStream in = HopVfs.getInputStream(file)) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (Exception e) {
      throw new HopException("Unable to read " + name, e);
    }
  }

  private static <T> List<T> nullSafe(List<T> list) {
    return list == null ? List.of() : list;
  }
}
