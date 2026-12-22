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

package org.apache.hop.lint;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.schema.HopFileValidator;
import org.apache.hop.schema.HopXmlSchemaValidator.Check;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;

/**
 * Reports what {@code hop schema --validate} finds in a pipeline or workflow file: what Hop's XML
 * Schemas reject, and what Hop doesn't read or leaves out when it saves the file. The connections
 * and other metadata objects the file names are left to Hop's own checks, which already report a
 * missing one.
 *
 * <p>It validates the file as it is written, so it only runs on files, not on what an editor holds.
 * It keeps the validator of the last call, and with it the schemas it made, for the next file with
 * the same variables and metadata, as in a project lint.
 */
public final class HopSchemaCheckRunner {

  /** The rule that says whether, and at what severity, these findings are reported. */
  public static final String RULE_ID = "SCHEMA-001";

  /** A transform or action, as a finding names it: {@code transform 'name' (plugin id)}. */
  private static final Pattern PART =
      Pattern.compile("(transform|action) '(.*)'(?: \\([^()]*\\))?");

  private HopFileValidator validator;
  private IVariables validatorVariables;
  private IHopMetadataProvider validatorMetadataProvider;

  /**
   * Validate a file and report its findings under a rule.
   *
   * @param xml what the file holds
   * @param fileName the file the findings are reported on, and that Hop loads it as
   * @param objectName the name of the pipeline or workflow, for findings about the file itself
   * @param pipeline whether it is a pipeline rather than a workflow
   * @param rule the rule in force, enabled
   * @return the findings, at most at the rule's severity
   */
  public synchronized List<LintResult> run(
      byte[] xml,
      String fileName,
      String objectName,
      boolean pipeline,
      CustomLintRule rule,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    List<LintResult> results = new ArrayList<>();
    LintRuleDetails details = LintRuleDetails.of(rule);
    for (Finding finding : validator(variables, metadataProvider).validate(xml, fileName)) {
      if (finding.check() == Check.REFERENCES) {
        continue;
      }
      results.add(
          new LintResult(
                  rule.getId(),
                  rule.getName(),
                  severity(finding, rule),
                  message(finding),
                  fileName,
                  source(finding, objectName, pipeline),
                  LintResult.Origin.LINT)
              .withRuleDetails(details));
    }
    return results;
  }

  private HopFileValidator validator(IVariables variables, IHopMetadataProvider metadataProvider) {
    if (validator == null
        || validatorVariables != variables
        || validatorMetadataProvider != metadataProvider) {
      validator = new HopFileValidator(variables, metadataProvider);
      validatorVariables = variables;
      validatorMetadataProvider = metadataProvider;
    }
    return validator;
  }

  /**
   * An error at the rule's severity; a warning, such as a part whose plugin isn't installed, stays
   * a warning unless the rule is lower still.
   */
  static String severity(Finding finding, CustomLintRule rule) {
    String severity = Utils.isEmpty(rule.getSeverity()) ? "ERROR" : rule.getSeverity();
    if (finding.severity() == Severity.WARNING && "ERROR".equalsIgnoreCase(severity)) {
      return "WARNING";
    }
    return severity;
  }

  /** The message, with the line and column it is at: lint results have no place of their own. */
  static String message(Finding finding) {
    StringBuilder message = new StringBuilder();
    if (finding.line() > 0) {
      message.append("Line ").append(finding.line());
      if (finding.column() > 0) {
        message.append(", column ").append(finding.column());
      }
      message.append(": ");
    }
    return message.append(finding.message()).toString();
  }

  /** The transform or action a finding is in, so that it shows on the canvas, else the file. */
  static LintSourceRef source(Finding finding, String objectName, boolean pipeline) {
    if (finding.part() != null) {
      Matcher matcher = PART.matcher(finding.part());
      if (matcher.matches()) {
        return "transform".equals(matcher.group(1))
            ? LintSourceRef.transform(matcher.group(2))
            : LintSourceRef.action(matcher.group(2));
      }
    }
    return pipeline ? LintSourceRef.pipeline(objectName) : LintSourceRef.workflow(objectName);
  }
}
