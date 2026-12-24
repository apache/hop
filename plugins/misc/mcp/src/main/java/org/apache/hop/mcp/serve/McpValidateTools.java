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

package org.apache.hop.mcp.serve;

import io.modelcontextprotocol.json.McpJsonMapper;
import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.commons.lang3.Strings;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.schema.HopFileValidator;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;

/**
 * The validate_file tool of the {@code read} scope: what {@code hop schema --validate} reports
 * about a pipeline or workflow of the active project. It reads the file as it is now, not as the
 * harvest found it, and changes nothing.
 */
public final class McpValidateTools {
  public static final String VALIDATE_FILE = "validate_file";

  private static final String PATH = "path";
  private static final String SEVERITY = "severity";

  private final String projectHome;
  private final Pattern excludedFiles;
  private final IVariables variables;
  private final McpRedactor redactor;

  /** Keeps the schemas it made; calls are synchronized on it, as it isn't thread safe. */
  private final HopFileValidator validator;

  /**
   * @param projectHome the home folder of the active project
   * @param excludedFiles the files, relative to the project home, that can't be validated; null for
   *     none
   * @param variables the variables of the active project
   * @param metadataProvider the metadata of the active project, which the names in a file are
   *     looked up in
   * @param redactor what keeps secrets out
   */
  public McpValidateTools(
      String projectHome,
      Pattern excludedFiles,
      IVariables variables,
      IHopMetadataProvider metadataProvider,
      McpRedactor redactor) {
    this.projectHome = projectHome;
    this.excludedFiles = excludedFiles;
    this.variables = variables;
    this.redactor = redactor;
    // Without secrets: a reference finding quotes the name it looked up
    this.validator = new HopFileValidator(redactor.checkVariables(variables), metadataProvider);
  }

  /** The tool. */
  public SyncToolSpecification specification(McpJsonMapper jsonMapper) {
    return McpTools.projectSpecification(
        jsonMapper,
        VALIDATE_FILE,
        "Validate a pipeline (.hpl) or workflow (.hwf) of the active Hop project, as 'hop schema"
            + " --validate' does: against Hop's XML Schemas, by loading it and comparing what Hop"
            + " writes back (what Hop doesn't read or leaves out when it saves the file, such as"
            + " a setting given twice), and by looking up the connections and other metadata"
            + " objects it names. It reads the file as it is now and changes nothing. Returns the"
            + " number of errors and warnings, and each finding with its severity, check (schema,"
            + " round_trip or references), line and column when known, the transform or action it"
            + " is in, and a message. A file without errors is one Hop reads as it is written.",
        """
        {"type": "object",
         "properties": {
           "path": {"type": "string",
             "description": "The file, relative to the project home, such as load/orders.hpl"}},
         "required": ["path"]}
        """,
        McpTools.READ_ONLY,
        validator,
        redactor,
        this::validateFile);
  }

  Map<String, Object> validateFile(Map<String, Object> arguments) throws HopException {
    McpProposeTools.ProjectFile file = projectFile(McpTools.text(arguments, PATH));
    try {
      if (!file.file().isFile()) {
        throw new IllegalArgumentException("'" + file.path() + "' doesn't exist");
      }
    } catch (IllegalArgumentException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to find '" + file.path() + "' in the project home", e);
    }
    List<Finding> findings = validator.validate(file.file());
    List<Map<String, Object>> served = new ArrayList<>();
    int errors = 0;
    for (Finding finding : findings) {
      if (finding.severity() == Severity.ERROR) {
        errors++;
      }
      served.add(served(finding));
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put(PATH, file.path());
    result.put("errors", errors);
    result.put("warnings", findings.size() - errors);
    result.put("findings", served);
    return result;
  }

  /**
   * A pipeline or workflow of the active project, which may or may not exist: the file of a path
   * that this server may read. get_node also finds the files it compares with the harvest here.
   *
   * @param path the path relative to the project home, ending in .hpl or .hwf
   * @return the file
   * @throws IllegalArgumentException when the path is not of a pipeline or workflow, leaves the
   *     project home or is excluded
   * @throws HopException when the project home can't be read
   */
  McpProposeTools.ProjectFile projectFile(String path) throws HopException {
    String extension;
    if (Strings.CI.endsWith(path.trim(), McpProposeTools.WORKFLOW_EXTENSION)) {
      extension = McpProposeTools.WORKFLOW_EXTENSION;
    } else if (Strings.CI.endsWith(path.trim(), McpProposeTools.PIPELINE_EXTENSION)) {
      extension = McpProposeTools.PIPELINE_EXTENSION;
    } else {
      throw new IllegalArgumentException(
          "'"
              + path
              + "' is not a pipeline or a workflow: the path ends in "
              + McpProposeTools.PIPELINE_EXTENSION
              + " or "
              + McpProposeTools.WORKFLOW_EXTENSION);
    }
    return McpProposeTools.projectFile(projectHome, excludedFiles, variables, path, extension);
  }

  String projectHome() {
    return projectHome;
  }

  Pattern excludedFiles() {
    return excludedFiles;
  }

  IVariables variables() {
    return variables;
  }

  /** A finding as this server shows it, with the names in it redacted as in proposals. */
  private Map<String, Object> served(Finding finding) {
    Map<String, Object> served = new LinkedHashMap<>();
    served.put(SEVERITY, finding.severity().name().toLowerCase(Locale.ROOT));
    served.put("check", finding.check().name().toLowerCase(Locale.ROOT));
    if (finding.line() > 0) {
      served.put("line", finding.line());
    }
    if (finding.column() > 0) {
      served.put("column", finding.column());
    }
    if (finding.part() != null) {
      served.put("part", redactor.redactXml(finding.part()));
    }
    served.put("message", redactor.redactXml(finding.message()));
    return served;
  }
}
