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

package org.apache.hop.schema;

import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/** {@code hop schema}: the JSON Schemas of the metadata types and the list of extension points. */
@Getter
@Setter
@Command(
    versionProvider = HopVersionProvider.class,
    mixinStandardHelpOptions = true,
    description =
        "Describe what Hop stores: a JSON Schema for each metadata type, and the extension points"
            + " with the plugins that hook into them")
@HopCommand(id = "schema", description = "Write the schemas of metadata types and extension points")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class HopSchemaCommand implements Callable<Integer>, IHopCommand {

  @Option(
      names = {"-o", "--output-folder"},
      paramLabel = "<folder>",
      description =
          "Write the metadata schemas and the extension point list to this folder; -m or -x"
              + " writes only one of them")
  private String outputFolder;

  @Option(
      names = {"-m", "--metadata"},
      description = "With -o: write only the metadata schemas")
  private boolean metadata;

  @Option(
      names = {"-x", "--extension-points"},
      description =
          "Print the extension points and the plugins that hook into them; with -o, write only"
              + " them")
  private boolean extensionPoints;

  @Option(
      names = {"-t", "--type"},
      paramLabel = "<key>",
      description = "Print the JSON Schema of the metadata type with this key")
  private String type;

  @Option(
      names = {"-l", "--list-types"},
      description = "List the keys of the metadata types")
  private boolean listTypes;

  private CommandLine cmd;
  private IVariables variables;

  /** Where the output goes; null for stdout. */
  private PrintStream out;

  private PrintStream err = System.err;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.variables = variables;
  }

  /**
   * What is printed on stdout is the output only: Hop's start-up goes to stderr, so a schema or a
   * list can be piped.
   */
  @Override
  public boolean isStdoutReserved() {
    return outputFolder == null && (type != null || extensionPoints || listTypes);
  }

  @Override
  public Integer call() {
    int actions =
        (outputFolder != null ? 1 : 0)
            + (type != null ? 1 : 0)
            + (listTypes ? 1 : 0)
            + (outputFolder == null && extensionPoints ? 1 : 0);
    if (actions != 1) {
      err.println("Use one of -o <folder>, -t <key>, -l or -x");
      if (cmd != null) {
        cmd.usage(err);
      }
      return 1;
    }
    PrintStream out = output();
    try {
      if (outputFolder != null) {
        FileObject folder = HopVfs.getFileObject(variables.resolve(outputFolder));
        List<FileObject> written =
            HopSchemaService.export(
                folder, metadata || !extensionPoints, extensionPoints || !metadata);
        out.println("Wrote " + written.size() + " files to " + HopVfs.getFriendlyURI(folder));
      } else if (type != null) {
        out.println(HopSchemaService.toJson(HopSchemaService.metadataSchema(type)));
      } else if (listTypes) {
        HopSchemaService.metadataKeys().forEach(out::println);
      } else {
        out.println(HopSchemaService.toJson(HopSchemaService.extensionPoints()));
      }
      return 0;
    } catch (HopException e) {
      err.println(e.getMessage().strip());
      return 1;
    }
  }

  /**
   * Stdout. When it is reserved, Hop points {@code System.out} at stderr while it runs: the output
   * then goes to the stdout of the process itself.
   */
  @SuppressWarnings("java:S106")
  private PrintStream output() {
    if (out != null) {
      return out;
    }
    return isStdoutReserved()
        ? new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8)
        : System.out;
  }
}
