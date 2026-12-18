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
 *
 */

package org.apache.hop.hop.plugin;

import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import picocli.CommandLine;

public interface IHopCommand {
  void initialize(CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException;

  /**
   * Whether this command, as parsed from the command line, uses stdout for its own data, such as a
   * protocol. Hop then writes what it logs while starting up to stderr, so that stdout carries
   * nothing else. Most commands don't: what Hop writes while starting goes to stdout, as before.
   *
   * @return true when stdout must carry nothing but the command's own output
   */
  default boolean isStdoutReserved() {
    return false;
  }
}
