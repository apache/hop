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
        "Describe what Hop stores: a JSON Schema for each metadata type, an XML Schema for"
            + " pipelines, workflows and each transform and action plugin, and the extension"
            + " points with the plugins that hook into them")
@HopCommand(
    id = "schema",
    description = "Write the schemas of metadata types, pipelines, workflows and extension points")
@SuppressWarnings("java:S106") // command line tool: the console is its user interface
public class HopSchemaCommand implements Callable<Integer>, IHopCommand {

  @Option(
      names = {"-o", "--output-folder"},
      paramLabel = "<folder>",
      description =
          "Write the metadata schemas, the XML Schemas and the extension point list to this"
              + " folder; -m, --xml or -x writes only those")
  private String outputFolder;

  @Option(
      names = {"-m", "--metadata"},
      description = "With -o: write the metadata schemas")
  private boolean metadata;

  @Option(
      // Not -s: that is the system properties option of every hop command
      names = {"--xml"},
      description =
          "With -o: write the XML Schemas of pipelines, workflows and the transform and action"
              + " plugins, in the xml folder")
  private boolean xmlSchemas;

  @Option(
      names = {"-X", "--xsd"},
      paramLabel = "<name>",
      description =
          "Print an XML Schema: pipeline, workflow, transform/<plugin id> or action/<plugin id>")
  private String xsd;

  @Option(
      names = {"--validate"},
      paramLabel = "<file>",
      arity = "1..*",
      description =
          "Validate pipeline (.hpl) and workflow (.hwf) files with their XML Schemas: the file,"
              + " and each transform or action with the schema of its plugin")
  private List<String> validate;

  @Option(
      names = {"--list-xsd"},
      description = "List the names of the XML Schemas")
  private boolean listXsd;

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
    return outputFolder == null
        && (type != null
            || extensionPoints
            || listTypes
            || xsd != null
            || listXsd
            || validate != null);
  }

  @Override
  public Integer call() {
    int actions =
        (outputFolder != null ? 1 : 0)
            + (type != null ? 1 : 0)
            + (listTypes ? 1 : 0)
            + (xsd != null ? 1 : 0)
            + (listXsd ? 1 : 0)
            + (validate != null ? 1 : 0)
            + (outputFolder == null && extensionPoints ? 1 : 0);
    if (actions != 1) {
      err.println(
          "Use one of -o <folder>, -t <key>, -l, -X <name>, --list-xsd, --validate <file> or -x");
      if (cmd != null) {
        cmd.usage(err);
      }
      return 1;
    }
    PrintStream out = output();
    try {
      if (outputFolder != null) {
        FileObject folder = HopVfs.getFileObject(variables.resolve(outputFolder));
        // Without -m, --xml or -x: all of them
        boolean all = !metadata && !xmlSchemas && !extensionPoints;
        List<FileObject> written =
            HopSchemaService.export(
                folder, metadata || all, extensionPoints || all, xmlSchemas || all);
        out.println("Wrote " + written.size() + " files to " + HopVfs.getFriendlyURI(folder));
      } else if (type != null) {
        out.println(HopSchemaService.toJson(HopSchemaService.metadataSchema(type)));
      } else if (listTypes) {
        HopSchemaService.metadataKeys().forEach(out::println);
      } else if (xsd != null) {
        out.print(HopXmlSchemas.toXml(HopXmlSchemas.byName(xsd)));
      } else if (listXsd) {
        HopXmlSchemas.names().forEach(out::println);
      } else if (validate != null) {
        return validate(out);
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
   * Validate the files: one line per finding, prefixed with the file, then a summary.
   *
   * @return 0 when no file has an error, 1 otherwise
   */
  private int validate(PrintStream out) throws HopException {
    HopXmlSchemaValidator validator = new HopXmlSchemaValidator();
    int errors = 0;
    int warnings = 0;
    for (String filename : validate) {
      List<HopXmlSchemaValidator.Finding> findings;
      try {
        findings = validator.validate(HopVfs.getFileObject(variables.resolve(filename)));
      } catch (HopException e) {
        // A file that can't be read: the others are still validated
        findings =
            List.of(
                new HopXmlSchemaValidator.Finding(
                    HopXmlSchemaValidator.Severity.ERROR, -1, -1, null, e.getMessage().strip()));
      }
      for (HopXmlSchemaValidator.Finding finding : findings) {
        out.println(filename + ": " + finding);
        if (finding.severity() == HopXmlSchemaValidator.Severity.ERROR) {
          errors++;
        } else {
          warnings++;
        }
      }
    }
    out.println(
        count(validate.size(), "file")
            + " validated: "
            + count(errors, "error")
            + ", "
            + count(warnings, "warning"));
    return errors == 0 ? 0 : 1;
  }

  private static String count(int count, String noun) {
    return count + " " + noun + (count == 1 ? "" : "s");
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
