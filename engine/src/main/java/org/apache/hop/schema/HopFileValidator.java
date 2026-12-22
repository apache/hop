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

import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.parsers.SAXParserFactory;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.ICheckResultSource;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopMissingPluginsException;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.validation.ReferencedDatabaseConnectionChecker;
import org.apache.hop.metadata.validation.ReferencedMetadataChecker;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.schema.HopXmlSchemaValidator.Check;
import org.apache.hop.schema.HopXmlSchemaValidator.Finding;
import org.apache.hop.schema.HopXmlSchemaValidator.Severity;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.Attributes;
import org.xml.sax.Locator;
import org.xml.sax.SAXException;
import org.xml.sax.helpers.DefaultHandler;

/**
 * Validates a pipeline or workflow file in three steps:
 *
 * <ol>
 *   <li>against the XML Schemas, with {@link HopXmlSchemaValidator};
 *   <li>a round trip: Hop loads the file and writes it again, and every element that is not written
 *       back is reported, since Hop drops it when it saves the file. That finds what the schemas
 *       let through: a setting given twice, content of a plugin that writes its own XML, and a
 *       reference to an object that doesn't exist;
 *   <li>the database connections and other metadata objects the file names, as Hop's static checks
 *       look them up. Nothing connects to a database.
 * </ol>
 *
 * <p>A validator keeps the schemas it made, for the files it validates next. It is not thread safe.
 */
public class HopFileValidator {

  /** The line an element starts and ends at, kept on each element of the file. */
  private static final String START_LINE = "hop.line";

  private static final String END_LINE = "hop.endLine";

  private final HopXmlSchemaValidator schemaValidator = new HopXmlSchemaValidator();
  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;

  /**
   * @param variables to resolve names that use variables, may be null
   * @param metadataProvider the metadata the file is loaded with and its names are looked up in;
   *     without it, an empty one is used and references are not checked
   */
  public HopFileValidator(IVariables variables, IHopMetadataProvider metadataProvider) {
    this.variables = variables == null ? new Variables() : variables;
    this.metadataProvider = metadataProvider;
  }

  /** Validate a pipeline (.hpl) or workflow (.hwf) file. */
  public List<Finding> validate(FileObject file) throws HopException {
    byte[] bytes;
    try (InputStream in = HopVfs.getInputStream(file)) {
      bytes = in.readAllBytes();
    } catch (IOException e) {
      throw new HopException("Unable to read " + HopVfs.getFriendlyURI(file), e);
    }
    return validate(bytes, HopVfs.getFilename(file));
  }

  /**
   * Validate the XML of a pipeline or workflow.
   *
   * @param filename the name the file is loaded with, may be null
   */
  public List<Finding> validate(byte[] xml, String filename) throws HopException {
    List<Finding> findings = new ArrayList<>(schemaValidator.validate(xml));
    Document original;
    try {
      original = parseWithLines(xml);
    } catch (SAXException | IOException e) {
      // Not well-formed: the schema check reported it
      return findings;
    }
    Element root = original.getDocumentElement();
    boolean pipeline;
    if (PipelineMeta.XML_TAG.equals(root.getTagName())) {
      pipeline = true;
    } else if (WorkflowMeta.XML_TAG.equals(root.getTagName())) {
      pipeline = false;
    } else {
      // Reported by the schema check
      return findings;
    }

    IHopMetadataProvider provider =
        metadataProvider == null ? new MemoryMetadataProvider() : metadataProvider;
    Object loaded;
    String saved;
    try {
      loaded = load(xml, filename, pipeline, provider);
      saved =
          pipeline
              ? ((PipelineMeta) loaded).getXml(variables)
              : ((WorkflowMeta) loaded).getXml(variables);
    } catch (HopException e) {
      findings.add(
          new Finding(
              Severity.ERROR,
              Check.ROUND_TRIP,
              -1,
              -1,
              null,
              "Hop can't load this " + kind(pipeline, true) + ": " + rootCause(e)));
      return sorted(findings);
    }

    Element written;
    try {
      written = XmlHandler.loadXmlString(saved).getDocumentElement();
    } catch (HopException e) {
      throw new HopException("Unable to read the XML Hop wrote for the file", e);
    }
    List<Dropped> dropped = new ArrayList<>();
    new RoundTrip(pipeline, dropped).compare(root, written, null, "");
    List<Finding> schemaFindings = List.copyOf(findings);
    for (Dropped element : dropped) {
      if (!element.reportedWithin(schemaFindings)) {
        findings.add(element.finding());
      }
    }

    if (metadataProvider != null) {
      findings.addAll(references(loaded, pipeline, partLines(root, pipeline)));
    }
    return sorted(findings);
  }

  /**
   * Findings as JSON, for tools that fix the file: one object per finding with {@code severity},
   * {@code check}, {@code line} and {@code column} when they are known, {@code part} when it is in
   * a transform or action, and {@code message}.
   */
  public static ArrayNode toJson(List<Finding> findings) {
    ArrayNode array = JsonNodeFactory.instance.arrayNode();
    for (Finding finding : findings) {
      ObjectNode object = array.addObject();
      object.put("severity", finding.severity().name());
      object.put("check", finding.check().name());
      if (finding.line() > 0) {
        object.put("line", finding.line());
      }
      if (finding.column() > 0) {
        object.put("column", finding.column());
      }
      if (finding.part() != null) {
        object.put("part", finding.part());
      }
      object.put("message", finding.message());
    }
    return array;
  }

  private Object load(byte[] xml, String filename, boolean pipeline, IHopMetadataProvider provider)
      throws HopException {
    Node node =
        XmlHandler.getSubNode(
            XmlHandler.loadXmlFile(new ByteArrayInputStream(xml), null, false, false),
            pipeline ? PipelineMeta.XML_TAG : WorkflowMeta.XML_TAG);
    if (pipeline) {
      PipelineMeta pipelineMeta = new PipelineMeta();
      try {
        pipelineMeta.loadXml(node, filename, provider, variables);
      } catch (HopMissingPluginsException e) {
        // Loaded: the transforms whose plugin isn't installed are reported by the schema check
      }
      return pipelineMeta;
    }
    WorkflowMeta workflowMeta = new WorkflowMeta();
    workflowMeta.loadXml(node, filename, provider, variables);
    return workflowMeta;
  }

  /** The reference checks, at the line of the transform or action they are about. */
  private List<Finding> references(Object loaded, boolean pipeline, Map<String, Integer> lines) {
    List<ICheckResult> remarks = new ArrayList<>();
    if (pipeline) {
      PipelineMeta pipelineMeta = (PipelineMeta) loaded;
      remarks.addAll(
          ReferencedDatabaseConnectionChecker.checkPipeline(
              pipelineMeta, variables, metadataProvider));
      remarks.addAll(
          ReferencedMetadataChecker.checkPipeline(pipelineMeta, variables, metadataProvider));
    } else {
      WorkflowMeta workflowMeta = (WorkflowMeta) loaded;
      remarks.addAll(
          ReferencedDatabaseConnectionChecker.checkWorkflow(
              workflowMeta, variables, metadataProvider));
      remarks.addAll(
          ReferencedMetadataChecker.checkWorkflow(workflowMeta, variables, metadataProvider));
    }
    List<Finding> findings = new ArrayList<>();
    for (ICheckResult remark : remarks) {
      Severity severity;
      if (remark.getType() == ICheckResult.TYPE_RESULT_ERROR) {
        severity = Severity.ERROR;
      } else if (remark.getType() == ICheckResult.TYPE_RESULT_WARNING) {
        severity = Severity.WARNING;
      } else {
        continue;
      }
      ICheckResultSource source = remark.getSourceInfo();
      String part = null;
      int line = -1;
      if (source != null) {
        part = part(pipeline, source.getName(), pluginId(source));
        line = lines.getOrDefault(source.getName(), -1);
      }
      findings.add(
          new Finding(
              severity, Check.REFERENCES, line, -1, part, StringUtils.strip(remark.getText())));
    }
    return findings;
  }

  private static String pluginId(ICheckResultSource source) {
    if (source instanceof TransformMeta transformMeta) {
      return transformMeta.getPluginId();
    }
    if (source instanceof ActionMeta actionMeta && actionMeta.getAction() != null) {
      return actionMeta.getAction().getPluginId();
    }
    return null;
  }

  /** The line of each transform or action, by name. */
  private static Map<String, Integer> partLines(Element root, boolean pipeline) {
    Map<String, Integer> lines = new HashMap<>();
    Element parent = pipeline ? root : child(root, "actions");
    if (parent == null) {
      return lines;
    }
    String tag = pipeline ? TransformMeta.XML_TAG : ActionMeta.XML_TAG;
    for (Element part : children(parent)) {
      if (tag.equals(part.getTagName())) {
        lines.putIfAbsent(childText(part, "name"), line(part, START_LINE));
      }
    }
    return lines;
  }

  /**
   * An element Hop did not write back.
   *
   * @param finding what is reported about it
   * @param startLine the line it starts at
   * @param endLine the line it ends at
   */
  private record Dropped(Finding finding, int startLine, int endLine) {
    /**
     * Whether the schema check reported an error inside the element already: a misspelled setting
     * is both, and the schema error says more.
     */
    boolean reportedWithin(List<Finding> schemaFindings) {
      for (Finding schemaFinding : schemaFindings) {
        if (schemaFinding.line() >= startLine && schemaFinding.line() <= endLine) {
          return true;
        }
      }
      return false;
    }
  }

  /** In file order, a finding without a line first. */
  private static List<Finding> sorted(List<Finding> findings) {
    findings.sort(Comparator.comparingInt(Finding::line));
    return findings;
  }

  /**
   * Walks the file as it was and as Hop wrote it back, side by side, and reports each element of
   * the file that Hop did not write.
   */
  private final class RoundTrip {
    private final boolean pipeline;
    private final List<Dropped> findings;

    private RoundTrip(boolean pipeline, List<Dropped> findings) {
      this.pipeline = pipeline;
      this.findings = findings;
    }

    /**
     * @param part the transform or action the elements are in, or null for the file itself
     * @param path the path of {@code original} below the part or the root, for the messages
     */
    void compare(Element original, Element written, Part part, String path) {
      // Hop reads element names ignoring case, and writes them as it names them
      Map<String, Deque<Element>> writtenByName = new LinkedHashMap<>();
      for (Element child : children(written)) {
        writtenByName.computeIfAbsent(key(child), key -> new ArrayDeque<>()).add(child);
      }
      Map<String, List<Element>> allWritten = new HashMap<>();
      writtenByName.forEach((key, elements) -> allWritten.put(key, List.copyOf(elements)));
      for (Element child : children(original)) {
        String tag = child.getTagName();
        Part childPart = part == null && isPart(original, child) ? part(child) : null;
        Element match;
        if (childPart != null) {
          match = takeNamed(writtenByName.get(key(child)), childText(child, "name"));
        } else {
          match = takeMatching(writtenByName.get(key(child)), child);
        }
        String childPath = childPart != null ? "" : (path.isEmpty() ? tag : path + "/" + tag);
        List<Element> same = allWritten.getOrDefault(key(child), List.of());
        if (match == null) {
          // Nothing is lost when Hop writes the same text once
          boolean repeated =
              childPart == null
                  && same.stream().anyMatch(other -> normalized(other).equals(normalized(child)));
          if (!isEmpty(child) && !repeated) {
            report(child, childPart != null ? null : part, childPath, tag, same.size());
          }
        } else if (childPart == null || childPart.checked()) {
          compare(child, match, childPart != null ? childPart : part, childPath);
        }
      }
    }

    /** A transform is at /pipeline/transform, an action at /workflow/actions/action. */
    private boolean isPart(Element parent, Element child) {
      return pipeline
          ? TransformMeta.XML_TAG.equals(child.getTagName())
              && PipelineMeta.XML_TAG.equals(parent.getTagName())
          : ActionMeta.XML_TAG.equals(child.getTagName())
              && "actions".equals(parent.getTagName())
              && parent.getParentNode() instanceof Element grandParent
              && WorkflowMeta.XML_TAG.equals(grandParent.getTagName());
    }

    private Part part(Element element) {
      String name = childText(element, "name");
      String pluginId = StringUtils.strip(childText(element, "type"));
      IPlugin plugin =
          StringUtils.isEmpty(pluginId)
              ? null
              : PluginRegistry.getInstance()
                  .getPlugin(
                      pipeline ? TransformPluginType.class : ActionPluginType.class, pluginId);
      boolean readsOlderXml =
          plugin != null
              && schemaValidator.readsOlderXml(
                  plugin, pipeline ? ITransformMeta.class : IAction.class);
      return new Part(
          HopFileValidator.part(pipeline, name, pluginId), plugin != null, readsOlderXml);
    }

    /**
     * @param written how many elements with this tag Hop wrote here: one means a setting Hop reads
     *     once, more means a list
     */
    private void report(Element element, Part part, String path, String tag, int written) {
      String where = part == null ? "" : " in this " + kind(pipeline, false);
      String message;
      if (path.isEmpty()) {
        // A whole transform or action
        message =
            "Hop doesn't keep this "
                + kind(pipeline, false)
                + ": it is left out when Hop saves the file";
      } else if (written == 1) {
        message =
            "<"
                + tag
                + "> is given more than once"
                + where
                + " ("
                + path
                + "): Hop reads one and leaves this one out when it saves the file";
      } else if (written > 1) {
        message =
            "Hop leaves this <" + tag + ">" + where + " (" + path + ") out when it saves the file";
      } else {
        message =
            "Hop doesn't read <"
                + tag
                + ">"
                + where
                + " ("
                + path
                + "), or it names an object that doesn't exist: it is left out when Hop saves the"
                + " file";
      }
      Severity severity = Severity.ERROR;
      if (part != null && part.readsOlderXml()) {
        severity = Severity.WARNING;
        message += "." + HopXmlSchemaValidator.OLDER_XML;
      }
      int line = line(element, START_LINE);
      findings.add(
          new Dropped(
              new Finding(
                  severity, Check.ROUND_TRIP, line, -1, part == null ? null : part.name(), message),
              line,
              line(element, END_LINE)));
    }
  }

  /**
   * A transform or action.
   *
   * @param name as the findings name it
   * @param checked whether its plugin is installed: the content of one that isn't is not compared
   * @param readsOlderXml whether its plugin converts older settings, which Hop then writes as
   *     others
   */
  private record Part(String name, boolean checked, boolean readsOlderXml) {}

  /**
   * The written element that has the same text as the original one, or else the first one left,
   * taken out so that the next original element gets another. Hop writes a list in the order it
   * read it, but leaves out what it drops: matching on the text keeps the elements after a dropped
   * one paired with their own.
   */
  private static Element takeMatching(Deque<Element> candidates, Element original) {
    if (candidates == null || candidates.isEmpty()) {
      return null;
    }
    String text = normalized(original);
    for (Element candidate : candidates) {
      if (normalized(candidate).equals(text)) {
        candidates.remove(candidate);
        return candidate;
      }
    }
    return candidates.poll();
  }

  private static String key(Element element) {
    return element.getTagName().toLowerCase(Locale.ROOT);
  }

  private static String normalized(Element element) {
    return StringUtils.normalizeSpace(element.getTextContent());
  }

  /** The written element with this name, taken out so that a second one with it gets the next. */
  private static Element takeNamed(Deque<Element> candidates, String name) {
    if (candidates == null) {
      return null;
    }
    for (Element candidate : candidates) {
      if (StringUtils.equals(childText(candidate, "name"), name)) {
        candidates.remove(candidate);
        return candidate;
      }
    }
    return null;
  }

  static String part(boolean pipeline, String name, String pluginId) {
    return kind(pipeline, false)
        + " '"
        + StringUtils.defaultString(name)
        + "'"
        + (StringUtils.isEmpty(pluginId) ? "" : " (" + pluginId + ")");
  }

  private static String kind(boolean pipeline, boolean file) {
    if (file) {
      return pipeline ? "pipeline" : "workflow";
    }
    return pipeline ? "transform" : "action";
  }

  private static String rootCause(Throwable e) {
    Throwable cause = e;
    while (cause.getCause() != null && cause.getCause() != cause) {
      cause = cause.getCause();
    }
    String message = StringUtils.defaultIfBlank(cause.getMessage(), cause.getClass().getName());
    return message.strip();
  }

  /** An element without children, attributes or text: nothing is lost when Hop leaves it out. */
  private static boolean isEmpty(Element element) {
    return !element.hasAttributes()
        && children(element).isEmpty()
        && StringUtils.isBlank(element.getTextContent());
  }

  private static List<Element> children(Element element) {
    List<Element> children = new ArrayList<>();
    for (Node node = element.getFirstChild(); node != null; node = node.getNextSibling()) {
      if (node instanceof Element child) {
        children.add(child);
      }
    }
    return children;
  }

  private static Element child(Element element, String tag) {
    for (Element child : children(element)) {
      if (tag.equals(child.getTagName())) {
        return child;
      }
    }
    return null;
  }

  private static String childText(Element element, String tag) {
    Element child = child(element, tag);
    return child == null ? null : child.getTextContent();
  }

  private static int line(Element element, String key) {
    Object line = element.getUserData(key);
    return line instanceof Integer number ? number : -1;
  }

  /**
   * The file as a DOM whose elements know the lines they start and end at. A file may not pull in
   * other files: a DOCTYPE is refused.
   */
  private static Document parseWithLines(byte[] xml)
      throws HopException, SAXException, IOException {
    Document document;
    try {
      document = DocumentBuilderFactory.newInstance().newDocumentBuilder().newDocument();
    } catch (ParserConfigurationException e) {
      throw new HopException("Unable to create an XML document", e);
    }
    SAXParserFactory factory = SAXParserFactory.newInstance();
    try {
      factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
      factory.newSAXParser().parse(new ByteArrayInputStream(xml), new DomBuilder(document));
    } catch (ParserConfigurationException e) {
      throw new HopException("Unable to create an XML parser", e);
    }
    return document;
  }

  /** Builds a DOM from SAX events, with the line each element starts and ends at. */
  private static final class DomBuilder extends DefaultHandler {
    private final Document document;
    private final Deque<Node> open = new ArrayDeque<>();
    private Locator locator;

    private DomBuilder(Document document) {
      this.document = document;
      open.push(document);
    }

    @Override
    public void setDocumentLocator(Locator locator) {
      this.locator = locator;
    }

    @Override
    public void startElement(String uri, String localName, String qName, Attributes attributes) {
      Element element = document.createElement(qName);
      for (int i = 0; i < attributes.getLength(); i++) {
        element.setAttribute(attributes.getQName(i), attributes.getValue(i));
      }
      element.setUserData(START_LINE, locator.getLineNumber(), null);
      open.peek().appendChild(element);
      open.push(element);
    }

    @Override
    public void endElement(String uri, String localName, String qName) {
      Node element = open.pop();
      element.setUserData(END_LINE, locator.getLineNumber(), null);
    }

    @Override
    public void characters(char[] ch, int start, int length) {
      if (open.peek() instanceof Element element) {
        element.appendChild(document.createTextNode(new String(ch, start, length)));
      }
    }
  }
}
