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

package org.apache.hop.agent;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.ICheckResult;

/**
 * A problem a static check finds in a file as a proposal will leave it.
 *
 * @param severity {@code error} or {@code warning}
 * @param code the code of the check, or null
 * @param source the transform, action or object it is about, or null
 * @param message what is wrong
 * @param isNew true when the file as it is now doesn't have it
 */
public record AgentToolFinding(
    String severity, String code, String source, String message, boolean isNew) {

  public static final String ERROR = "error";
  public static final String WARNING = "warning";

  /**
   * The errors and warnings of the checks of a file as it will be, each marked new unless the file
   * as it is now has it too. Remarks that are neither an error nor a warning are left out.
   *
   * @param now the remarks about the file as it is now; empty for a new file
   * @param then the remarks about the file as it will be
   * @return the findings, in the order of {@code then}
   */
  public static List<AgentToolFinding> compare(List<ICheckResult> now, List<ICheckResult> then) {
    Set<AgentToolFinding> existing = new HashSet<>();
    for (ICheckResult remark : now) {
      AgentToolFinding finding = of(remark, false);
      if (finding != null) {
        existing.add(finding);
      }
    }
    List<AgentToolFinding> findings = new ArrayList<>();
    for (ICheckResult remark : then) {
      AgentToolFinding finding = of(remark, false);
      if (finding != null) {
        findings.add(existing.contains(finding) ? finding : finding.asNew());
      }
    }
    return findings;
  }

  /** A remark as a finding, or null when it is neither an error nor a warning. */
  public static AgentToolFinding of(ICheckResult remark, boolean isNew) {
    String severity =
        switch (remark.getType()) {
          case ICheckResult.TYPE_RESULT_ERROR -> ERROR;
          case ICheckResult.TYPE_RESULT_WARNING -> WARNING;
          default -> null;
        };
    if (severity == null) {
      return null;
    }
    return new AgentToolFinding(
        severity,
        StringUtils.trimToNull(remark.getErrorCode()),
        remark.getSourceInfo() == null ? null : remark.getSourceInfo().getName(),
        StringUtils.strip(remark.getText()),
        isNew);
  }

  private AgentToolFinding asNew() {
    return new AgentToolFinding(severity, code, source, message, true);
  }
}
