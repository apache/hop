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

package org.apache.hop.schema;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.xml.XMLConstants;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParser;
import javax.xml.parsers.SAXParserFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.Schema;
import javax.xml.validation.SchemaFactory;
import javax.xml.validation.Validator;
import javax.xml.validation.ValidatorHandler;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.api.OnUnknownDeserializationProperty;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.schema.HopXmlSchemas.NameReference;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.w3c.dom.Document;
import org.xml.sax.Attributes;
import org.xml.sax.ErrorHandler;
import org.xml.sax.Locator;
import org.xml.sax.SAXException;
import org.xml.sax.SAXParseException;
import org.xml.sax.helpers.DefaultHandler;

/**
 * Validates pipeline and workflow files with their XML Schemas: the file with {@code pipeline.xsd}
 * or {@code workflow.xsd}, and each transform or action with the schema of its plugin.
 *
 * <p>A validator keeps the schemas it made, for the files it validates next. It is not thread safe.
 */
public class HopXmlSchemaValidator {

  /** What validating a file found. */
  public enum Severity {
    ERROR,
    WARNING
  }

  /** Which check found a problem. */
  public enum Check {
    /** The file against the XML Schemas. */
    SCHEMA,
    /** What Hop reads and writes back: the settings it drops when it saves the file. */
    ROUND_TRIP,
    /** The database connections and other metadata objects the file names. */
    REFERENCES
  }

  /**
   * One problem in a file.
   *
   * @param severity an error when the file breaks a schema; a warning when part of it can't be
   *     checked, such as a transform whose plugin isn't installed
   * @param check the check that found it
   * @param line the line, from 1, or -1 when it isn't known
   * @param column the column, from 1, or -1 when it isn't known
   * @param part the transform or action it is in, as {@code transform 'name' (plugin id)}, or null
   *     for the file itself
   * @param message what is wrong
   */
  public record Finding(
      Severity severity, Check check, int line, int column, String part, String message) {

    /** A finding of the schema check. */
    public Finding(Severity severity, int line, int column, String part, String message) {
      this(severity, Check.SCHEMA, line, column, part, message);
    }

    @Override
    public String toString() {
      StringBuilder text = new StringBuilder();
      text.append(severity == Severity.ERROR ? "error" : "warning");
      if (line > 0) {
        text.append(" at line ").append(line);
        if (column > 0) {
          text.append(", column ").append(column);
        }
      }
      if (part != null) {
        text.append(" in ").append(part);
      }
      return text.append(": ").append(message).toString();
    }
  }

  /** What a part that may hold older settings says after each of its schema errors. */
  static final String OLDER_XML =
      " This plugin also reads older settings: Hop may still read this one. Save the file in Hop"
          + " to write it in the current format.";

  /** An element that isn't one of those the schema expects there, and the ones it expects. */
  private static final Pattern UNEXPECTED_ELEMENT =
      Pattern.compile(
          "cvc-complex-type\\.2\\.4\\.a: Invalid content was found starting with element"
              + " '([^']*)'\\. One of '\\{([^}]*)}' is expected\\.?");

  /** A hop or error handling that names a transform or action that isn't there. */
  private static final Pattern MISSING_NAME =
      Pattern.compile(
          "cvc-identity-constraint\\.4\\.3: Key '([^']*)' with value '(.*)' not found.*");

  private final SchemaFactory schemaFactory;
  private final Map<String, Schema> schemas = new HashMap<>();
  private final Map<String, Boolean> readsOlderXml = new HashMap<>();

  public HopXmlSchemaValidator() {
    schemaFactory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
    try {
      // The schemas are made in memory: nothing to fetch
      schemaFactory.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
      schemaFactory.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    } catch (SAXException e) {
      // Not supported by this implementation: it fetches nothing for schemas built in memory
    }
  }

  /** Validate a pipeline (.hpl) or workflow (.hwf) file, told apart by its root element. */
  public List<Finding> validate(FileObject file) throws HopException {
    byte[] bytes;
    try (InputStream in = HopVfs.getInputStream(file)) {
      bytes = in.readAllBytes();
    } catch (IOException e) {
      throw new HopException("Unable to read " + HopVfs.getFriendlyURI(file), e);
    }
    return validate(bytes);
  }

  /** Validate the XML of a pipeline or workflow. */
  public List<Finding> validate(byte[] xml) throws HopException {
    List<Finding> findings = new ArrayList<>();
    String root;
    try {
      root = rootElement(xml);
    } catch (SAXParseException e) {
      findings.add(finding(Severity.ERROR, e, null, ""));
      return findings;
    }
    boolean pipeline;
    if (PipelineMeta.XML_TAG.equals(root)) {
      pipeline = true;
    } else if (WorkflowMeta.XML_TAG.equals(root)) {
      pipeline = false;
    } else {
      findings.add(
          new Finding(
              Severity.ERROR,
              -1,
              -1,
              null,
              "The root element is <"
                  + root
                  + ">, not <"
                  + PipelineMeta.XML_TAG
                  + "> or <"
                  + WorkflowMeta.XML_TAG
                  + ">"));
      return findings;
    }

    // The file, with the content of its transforms or actions left open
    Validator validator =
        schema(pipeline ? HopXmlSchemas.PIPELINE : HopXmlSchemas.WORKFLOW).newValidator();
    validator.setErrorHandler(collect(findings, null));
    try {
      // A file to validate may not pull in other files
      validator.setProperty(XMLConstants.ACCESS_EXTERNAL_DTD, "");
      validator.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    } catch (SAXException e) {
      // Not supported by this implementation
    }
    try {
      validator.validate(new StreamSource(new ByteArrayInputStream(xml)));
    } catch (SAXException | IOException e) {
      // Collected
    }

    // Each transform or action, with the schema of its plugin
    PartValidator parts = new PartValidator(pipeline, findings);
    try {
      parser().parse(new ByteArrayInputStream(xml), parts);
    } catch (SAXException | IOException e) {
      // A file the first pass could read, but this one can't: collected already
    }
    return locateMissingNames(findings, parts.references, parts.names, pipeline);
  }

  /**
   * A name that a hop or error handling gives, but no transform or action has, is reported where
   * its scope ends: at the end of the file. Report it at the element with the name instead. A name
   * that only differs in case from one that is there is a warning: Hop ignores case when it looks
   * the name up, a schema can't.
   */
  private static List<Finding> locateMissingNames(
      List<Finding> findings,
      Map<String, Deque<int[]>> references,
      List<String> names,
      boolean pipeline) {
    List<Finding> located = new ArrayList<>(findings.size());
    for (Finding finding : findings) {
      Matcher matcher = MISSING_NAME.matcher(finding.message());
      boolean missingName = matcher.matches() && finding.part() == null;
      Deque<int[]> places =
          missingName ? references.get(matcher.group(1) + "/" + matcher.group(2)) : null;
      int[] place = places == null ? null : places.poll();
      int line = place == null ? finding.line() : place[0];
      int column = place == null ? finding.column() : place[1];
      String sameName =
          missingName
              ? names.stream()
                  .filter(name -> name.equalsIgnoreCase(matcher.group(2)))
                  .findFirst()
                  .orElse(null)
              : null;
      located.add(
          sameName == null
              ? new Finding(finding.severity(), line, column, finding.part(), finding.message())
              : new Finding(
                  Severity.WARNING,
                  line,
                  column,
                  finding.part(),
                  "'"
                      + matcher.group(2)
                      + "' only differs in case from the name of "
                      + (pipeline ? "transform" : "action")
                      + " '"
                      + sameName
                      + "'. Hop ignores case and finds it, but other tools may not. Save the"
                      + " file in Hop to write the name as it is."));
    }
    // In file order, a finding without a line first
    located.sort(Comparator.comparingInt(Finding::line));
    return located;
  }

  /** The schema by name, made once. */
  private Schema schema(String name) throws HopException {
    Schema schema = schemas.get(name);
    if (schema == null) {
      Document document = HopXmlSchemas.byName(name);
      try {
        schema = schemaFactory.newSchema(new DOMSource(document));
      } catch (SAXException e) {
        throw new HopException("The XML Schema " + name + " is not valid: " + e.getMessage(), e);
      }
      schemas.put(name, schema);
    }
    return schema;
  }

  private static SAXParser parser() throws HopException {
    try {
      SAXParserFactory factory = SAXParserFactory.newInstance();
      factory.setNamespaceAware(true);
      factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
      return factory.newSAXParser();
    } catch (ParserConfigurationException | SAXException e) {
      throw new HopException("Unable to create an XML parser", e);
    }
  }

  private static String rootElement(byte[] xml) throws HopException, SAXParseException {
    String[] root = new String[1];
    try {
      parser()
          .parse(
              new ByteArrayInputStream(xml),
              new DefaultHandler() {
                @Override
                public void startElement(
                    String uri, String localName, String qName, Attributes attributes)
                    throws SAXException {
                  root[0] = localName;
                  // Only the root is needed
                  throw new SAXException("root");
                }
              });
    } catch (SAXParseException e) {
      throw e;
    } catch (SAXException | IOException e) {
      // Stopped at the root
    }
    return root[0];
  }

  private static ErrorHandler collect(List<Finding> findings, String part) {
    return collect(findings, part, false);
  }

  /**
   * @param olderXml true for a part whose plugin converts older XML: its schema errors may be
   *     settings Hop still reads, and are warnings
   */
  private static ErrorHandler collect(List<Finding> findings, String part, boolean olderXml) {
    return new ErrorHandler() {
      @Override
      public void warning(SAXParseException e) {
        findings.add(finding(Severity.WARNING, e, part, ""));
      }

      @Override
      public void error(SAXParseException e) {
        if (isFollowUp(e)) {
          return;
        }
        String expected = caseOnly(e.getMessage());
        if (expected != null) {
          findings.add(
              new Finding(
                  Severity.WARNING,
                  e.getLineNumber(),
                  e.getColumnNumber(),
                  part,
                  "<"
                      + unexpectedName(e.getMessage())
                      + "> only differs in case from <"
                      + expected
                      + ">. Hop ignores case and reads it, but other tools may not. Save the file"
                      + " in Hop to write it as <"
                      + expected
                      + ">."));
          return;
        }
        findings.add(
            olderXml
                ? finding(Severity.WARNING, e, part, OLDER_XML)
                : finding(Severity.ERROR, e, part, ""));
      }

      @Override
      public void fatalError(SAXParseException e) {
        findings.add(finding(Severity.ERROR, e, part, ""));
      }
    };
  }

  /**
   * The element the schema expects, when the one it found only differs from it in case: Hop reads
   * element names ignoring case. Null for any other error.
   */
  static String caseOnly(String message) {
    Matcher matcher = UNEXPECTED_ELEMENT.matcher(StringUtils.defaultString(message));
    if (!matcher.matches()) {
      return null;
    }
    String found = matcher.group(1);
    for (String expected : matcher.group(2).split(",")) {
      String name = expected.strip();
      if (!name.equals(found) && name.equalsIgnoreCase(found)) {
        return name;
      }
    }
    return null;
  }

  private static String unexpectedName(String message) {
    Matcher matcher = UNEXPECTED_ELEMENT.matcher(message);
    return matcher.matches() ? matcher.group(1) : "";
  }

  /**
   * A value that breaks a pattern or enumeration is reported twice: once for the facet, once more
   * as not valid for its type. The second says nothing new.
   */
  private static boolean isFollowUp(SAXParseException e) {
    return e.getMessage() != null && e.getMessage().startsWith("cvc-type.3.1.3");
  }

  private static Finding finding(
      Severity severity, SAXParseException e, String part, String addition) {
    return new Finding(
        severity, e.getLineNumber(), e.getColumnNumber(), part, e.getMessage() + addition);
  }

  /**
   * Whether the class of a plugin converts XML of older versions: it has a {@code convertLegacyXml}
   * method of its own, below {@code BaseTransformMeta}, or a method annotated with {@link
   * OnUnknownDeserializationProperty}.
   */
  boolean readsOlderXml(IPlugin plugin, Class<?> mainType) {
    return readsOlderXml.computeIfAbsent(
        mainType.getName() + "/" + plugin.getIds()[0],
        key -> {
          try {
            Object object = PluginRegistry.getInstance().loadClass(plugin, mainType);
            for (Class<?> type = object.getClass();
                type != null && !BaseTransformMeta.class.equals(type);
                type = type.getSuperclass()) {
              for (Method method : type.getDeclaredMethods()) {
                if ("convertLegacyXml".equals(method.getName())
                    || method.isAnnotationPresent(OnUnknownDeserializationProperty.class)) {
                  return true;
                }
              }
            }
          } catch (Exception e) {
            // Can't tell: errors stay errors
          }
          return false;
        });
  }

  /**
   * Hands each transform or action element to a validator with the schema of its plugin. The plugin
   * is named in a child element, so the events of the element are kept until it ends and then
   * replayed, with their own line numbers.
   */
  private final class PartValidator extends DefaultHandler {
    private final boolean pipeline;
    private final List<Finding> findings;
    private final List<Event> events = new ArrayList<>();
    private final StringBuilder text = new StringBuilder();

    /** Where each name a hop or error handling gives is, by keyref and name, in file order. */
    private final Map<String, Deque<int[]>> references = new HashMap<>();

    private final Map<String, String> referencePaths = new HashMap<>();

    /** The names of the transforms or actions, in file order. */
    private final List<String> names = new ArrayList<>();

    private final StringBuilder path = new StringBuilder();
    private final Deque<Integer> pathLengths = new ArrayDeque<>();
    private String reference;
    private int[] referencePlace;
    private Locator locator;
    private int depth;
    private boolean inPart;
    private String partName;
    private String pluginId;
    private int partLine;

    private PartValidator(boolean pipeline, List<Finding> findings) {
      this.pipeline = pipeline;
      this.findings = findings;
      String root = pipeline ? PipelineMeta.XML_TAG : WorkflowMeta.XML_TAG;
      for (NameReference nameReference :
          pipeline ? HopXmlSchemas.PIPELINE_REFERENCES : HopXmlSchemas.WORKFLOW_REFERENCES) {
        referencePaths.put(nameReference.path(root), nameReference.name());
      }
    }

    @Override
    public void setDocumentLocator(Locator locator) {
      this.locator = locator;
    }

    /** A transform is at /pipeline/transform, an action at /workflow/actions/action. */
    private boolean isPart(String localName) {
      return pipeline
          ? depth == 2 && TransformMeta.XML_TAG.equals(localName)
          : depth == 3 && ActionMeta.XML_TAG.equals(localName);
    }

    @Override
    public void startElement(String uri, String localName, String qName, Attributes attributes) {
      depth++;
      pathLengths.push(path.length());
      path.append(depth == 1 ? "" : "/").append(localName);
      reference = referencePaths.get(path.toString());
      if (reference != null) {
        referencePlace = new int[] {locator.getLineNumber(), locator.getColumnNumber()};
        text.setLength(0);
      }
      if (!inPart && isPart(localName)) {
        inPart = true;
        partName = null;
        pluginId = null;
        partLine = locator.getLineNumber();
        events.clear();
      }
      if (inPart) {
        text.setLength(0);
        events.add(Event.start(localName, qName, attributes, locator));
      }
    }

    @Override
    public void characters(char[] ch, int start, int length) {
      if (reference != null) {
        text.append(ch, start, length);
      }
      if (inPart) {
        text.append(ch, start, length);
        events.add(Event.characters(new String(ch, start, length), locator));
      }
    }

    @Override
    public void endElement(String uri, String localName, String qName) throws SAXException {
      if (inPart) {
        events.add(Event.end(localName, qName, locator));
        // The name and type of the part are its direct children
        int partDepth = pipeline ? 2 : 3;
        if (depth == partDepth + 1) {
          if ("name".equals(localName)) {
            partName = text.toString();
          } else if ("type".equals(localName)) {
            pluginId = text.toString().strip();
          }
        }
        if (depth == partDepth) {
          inPart = false;
          if (partName != null) {
            names.add(partName);
          }
          validatePart();
        }
      }
      if (reference != null) {
        references
            .computeIfAbsent(reference + "/" + text, key -> new ArrayDeque<>())
            .add(referencePlace);
        reference = null;
      }
      path.setLength(pathLengths.pop());
      depth--;
    }

    private void validatePart() throws SAXException {
      String kind = pipeline ? "transform" : "action";
      String part =
          kind
              + " '"
              + StringUtils.defaultString(partName)
              + "'"
              + (pluginId == null ? "" : " (" + pluginId + ")");
      if (StringUtils.isEmpty(pluginId)) {
        findings.add(
            new Finding(Severity.ERROR, partLine, -1, part, "The " + kind + " has no <type>"));
        return;
      }
      Class<? extends IPluginType> pluginType =
          pipeline ? TransformPluginType.class : ActionPluginType.class;
      IPlugin plugin = PluginRegistry.getInstance().getPlugin(pluginType, pluginId);
      if (plugin == null) {
        findings.add(
            new Finding(
                Severity.WARNING,
                partLine,
                -1,
                part,
                "Plugin '" + pluginId + "' is not installed: the settings are not checked"));
        return;
      }
      String name =
          (pipeline ? HopXmlSchemas.TRANSFORM_PREFIX : HopXmlSchemas.ACTION_PREFIX)
              + plugin.getIds()[0];
      Schema schema;
      try {
        schema = schema(name);
      } catch (HopException e) {
        findings.add(
            new Finding(
                Severity.WARNING,
                partLine,
                -1,
                part,
                "No XML Schema for plugin '" + pluginId + "': " + e.getMessage()));
        return;
      }
      ValidatorHandler handler = schema.newValidatorHandler();
      handler.setErrorHandler(
          collect(
              findings,
              part,
              readsOlderXml(plugin, pipeline ? ITransformMeta.class : IAction.class)));
      ReplayLocator replayLocator = new ReplayLocator();
      handler.setDocumentLocator(replayLocator);
      try {
        handler.startDocument();
        for (Event event : events) {
          replayLocator.line = event.line();
          replayLocator.column = event.column();
          event.replay(handler);
        }
        handler.endDocument();
      } catch (SAXException e) {
        // Collected by the error handler
      }
    }
  }

  /** A SAX event kept for later, with where it was in the file. */
  private record Event(
      int kind,
      String localName,
      String qName,
      Attributes attributes,
      String text,
      int line,
      int column) {
    static final int START = 0;
    static final int CHARACTERS = 1;
    static final int END = 2;

    static Event start(String localName, String qName, Attributes attributes, Locator locator) {
      return new Event(
          START,
          localName,
          qName,
          new org.xml.sax.helpers.AttributesImpl(attributes),
          null,
          locator.getLineNumber(),
          locator.getColumnNumber());
    }

    static Event characters(String text, Locator locator) {
      return new Event(
          CHARACTERS, null, null, null, text, locator.getLineNumber(), locator.getColumnNumber());
    }

    static Event end(String localName, String qName, Locator locator) {
      return new Event(
          END, localName, qName, null, null, locator.getLineNumber(), locator.getColumnNumber());
    }

    void replay(ValidatorHandler handler) throws SAXException {
      switch (kind) {
        case START -> handler.startElement("", localName, qName, attributes);
        case CHARACTERS -> handler.characters(text.toCharArray(), 0, text.length());
        default -> handler.endElement("", localName, qName);
      }
    }
  }

  /** Where the event being replayed was in the file. */
  private static final class ReplayLocator implements Locator {
    private int line;
    private int column;

    @Override
    public String getPublicId() {
      return null;
    }

    @Override
    public String getSystemId() {
      return null;
    }

    @Override
    public int getLineNumber() {
      return line;
    }

    @Override
    public int getColumnNumber() {
      return column;
    }
  }
}
