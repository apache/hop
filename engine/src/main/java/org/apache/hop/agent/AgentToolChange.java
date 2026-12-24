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

import java.util.List;

/**
 * A change a tool worked out and checked, to be kept as a proposal.
 *
 * @param type what is changed, such as {@code pipeline}, {@code workflow} or {@code metadata}
 * @param metadataType the key of the metadata type of a metadata object, such as {@code rdbms};
 *     null for anything else
 * @param path the file, relative to the project home
 * @param create true for a new file
 * @param baseHash what the tool needs to tell the file changed since, such as the SHA-256 of the
 *     file as it was read; null for a new file
 * @param format how the content is written, which the host redacts it by
 * @param content the file as it will be
 * @param diff a unified diff of the file, before and after the change
 * @param warnings what checking the change had to say
 * @param findings what the static checks find in the file as it will be
 */
public record AgentToolChange(
    String type,
    String metadataType,
    String path,
    boolean create,
    String baseHash,
    Format format,
    String content,
    String diff,
    List<String> warnings,
    List<AgentToolFinding> findings) {

  public AgentToolChange {
    warnings = warnings == null ? List.of() : List.copyOf(warnings);
    findings = findings == null ? List.of() : List.copyOf(findings);
  }

  /** How the content of a file is written. */
  public enum Format {
    XML,
    JSON
  }
}
