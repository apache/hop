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

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.core.config.plugin.ConfigPlugin;
import org.apache.hop.core.config.plugin.IConfigOptions;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.hop.Hop;
import org.apache.hop.hop.plugin.HopCommand;
import org.apache.hop.hop.plugin.IHopCommand;
import org.apache.hop.metadata.api.IHasHopMetadataProvider;
import org.apache.hop.metadata.serializer.multi.MultiMetadataProvider;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;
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
public class HopSchemaCommand implements Callable<Integer>, IHopCommand, IHasHopMetadataProvider {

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
          "Validate pipeline (.hpl) and workflow (.hwf) files: with their XML Schemas, by what"
              + " Hop leaves out when it saves them, and by the connections and other metadata"
              + " objects they name (with -j <project>, those of the project)")
  private List<String> validate;

  @Option(
      names = {"--json"},
      description = "With --validate: write the findings as JSON")
  private boolean json;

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

  /** The metadata files are validated with: that of the project -j enables, if any. */
  private MultiMetadataProvider metadataProvider;

  /** Where the output goes; null for stdout. */
  private PrintStream out;

  private PrintStream err = System.err;

  @Override
  public void initialize(
      CommandLine cmd, IVariables variables, MultiMetadataProvider metadataProvider)
      throws HopException {
    this.cmd = cmd;
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    // -j and -e after the command too, from the projects plugin, as hop lint and hop mcp have them
    Hop.addMixinPlugins(cmd, ConfigPlugin.CATEGORY_SCHEMA);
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
    if (json && validate == null) {
      err.println("--json only goes with --validate");
      return 1;
    }
    PrintStream out = output();
    try {
      enableProject();
      if (outputFolder != null) {
        FileObject folder = HopVfs.getFileObject(fromOrigin(variables.resolve(outputFolder)));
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
   * Enable the project and environment of -j and -e given after the command. Given before it, as
   * {@code hop -j <project> schema}, Hop enabled them already.
   */
  private void enableProject() throws HopException {
    if (cmd == null) {
      return;
    }
    for (Object mixin : cmd.getMixins().values()) {
      if (mixin instanceof IConfigOptions options) {
        options.handleOption(LogChannel.GENERAL, this, variables);
      }
    }
  }

  /**
   * Validate the files: one line per finding, prefixed with the file, then a summary; or, with
   * {@code --json}, one JSON document with the findings of each file.
   *
   * @return 0 when no file has an error, 1 otherwise
   */
  private int validate(PrintStream out) throws HopException {
    HopFileValidator validator = new HopFileValidator(variables, metadataProvider);
    int errors = 0;
    int warnings = 0;
    List<FileFindings> results = new ArrayList<>();
    for (String filename : validate) {
      List<Finding> findings;
      try {
        findings =
            validator.validate(HopVfs.getFileObject(fromOrigin(variables.resolve(filename))));
      } catch (HopException e) {
        // A file that can't be read: the others are still validated
        findings = List.of(new Finding(Severity.ERROR, -1, -1, null, e.getMessage().strip()));
      }
      results.add(new FileFindings(filename, findings));
      for (Finding finding : findings) {
        if (finding.severity() == Severity.ERROR) {
          errors++;
        } else {
          warnings++;
        }
        if (!json) {
          out.println(filename + ": " + finding);
        }
      }
    }
    if (json) {
      ObjectNode document = JsonNodeFactory.instance.objectNode();
      ArrayNode files = document.putArray("files");
      for (FileFindings result : results) {
        ObjectNode file = files.addObject();
        file.put("file", result.file());
        file.set("findings", HopFileValidator.toJson(result.findings()));
      }
      document.put("errors", errors);
      document.put("warnings", warnings);
      out.println(HopSchemaService.toJson(document));
    } else {
      out.println(
          count(validate.size(), "file")
              + " validated: "
              + count(errors, "error")
              + ", "
              + count(warnings, "warning"));
    }
    return errors == 0 ? 0 : 1;
  }

  /** The findings of one file. */
  private record FileFindings(String file, List<Finding> findings) {}

  /**
   * A local path relative to the folder hop was run from. The {@code hop} launcher runs Java from
   * the Hop installation and passes the folder it was run from in {@code hop.origin.dir}: without
   * this, {@code hop schema --validate load.hpl} would look for the file in the installation. A
   * path with a VFS scheme, or an absolute one, is left as it is.
   */
  static String fromOrigin(String path) {
    String origin = System.getProperty("hop.origin.dir");
    if (StringUtils.isEmpty(path)
        || StringUtils.isEmpty(origin)
        || path.contains("://")
        || path.startsWith("file:")) {
      return path;
    }
    try {
      Path local = Paths.get(path);
      return local.isAbsolute() ? path : Paths.get(origin).resolve(local).toString();
    } catch (InvalidPathException e) {
      return path;
    }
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
