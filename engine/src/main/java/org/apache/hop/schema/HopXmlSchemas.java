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

import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerException;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.plugins.ActionPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.IPluginType;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.metadata.serializer.xml.XmlMetadataSchema;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.ActionMeta;
import org.apache.hop.workflow.action.IAction;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;

/**
 * The XML Schemas of pipeline and workflow files, as Hop writes them.
 *
 * <p>A transform names its plugin in its {@code type} element, and an XSD can't make the content of
 * an element depend on the text of another one. So {@code pipeline.xsd} describes a pipeline with
 * the content of each {@code transform} left open, and the schema of a transform plugin describes a
 * whole {@code transform} element of that plugin. The same goes for workflows and actions. To
 * validate a pipeline file, validate it with {@code pipeline.xsd} and each of its transforms with
 * the schema of its plugin.
 *
 * <p>{@code pipeline.xsd} also checks the names: every transform has a unique name, and hops and
 * error handling name existing transforms. {@code workflow.xsd} does the same for actions and hops.
 */
public final class HopXmlSchemas {
  /** The name of the pipeline schema, and of the schema of a workflow. */
  public static final String PIPELINE = "pipeline";

  public static final String WORKFLOW = "workflow";

  /** The prefix of the name of a transform plugin's schema: {@code transform/<plugin id>}. */
  public static final String TRANSFORM_PREFIX = "transform/";

  public static final String ACTION_PREFIX = "action/";

  /** The folder of an export that holds the XML Schemas, and its folders for plugins. */
  public static final String XML_FOLDER = "xml";

  public static final String TRANSFORMS_FOLDER = "transforms";
  public static final String ACTIONS_FOLDER = "actions";

  public static final String XSD_EXTENSION = ".xsd";

  /**
   * An element that names a transform or action, as a keyref of the root.
   *
   * @param name the name of the keyref, as validation errors give it
   * @param selector the path from the root to the element that holds the reference
   * @param field the child element with the name
   */
  record NameReference(String name, String selector, String field) {
    /** The path of the element with the name, from the root, root included. */
    String path(String root) {
      return root + "/" + selector + "/" + field;
    }
  }

  /** Hops and error handling name transforms. */
  static final List<NameReference> PIPELINE_REFERENCES =
      List.of(
          new NameReference("hopFrom", "order/hop", "from"),
          new NameReference("hopTo", "order/hop", "to"),
          new NameReference("errorSource", "transform_error_handling/error", "source_transform"),
          new NameReference("errorTarget", "transform_error_handling/error", "target_transform"));

  /** Hops name actions. */
  static final List<NameReference> WORKFLOW_REFERENCES =
      List.of(
          new NameReference("hopFrom", "hops/hop", "from"),
          new NameReference("hopTo", "hops/hop", "to"));

  private HopXmlSchemas() {}

  /** The schema of a pipeline file, with the content of its transforms left open. */
  public static Document pipeline() throws HopException {
    Document document =
        openParts()
            .build(
                PipelineMeta.class,
                PipelineMeta.XML_TAG,
                "A Hop pipeline (.hpl). The content of each transform is described by the schema"
                    + " of its plugin, named after the plugin id in its type element.");
    Element root = rootElement(document);
    key(root, "transformName", "transform", "name");
    keyrefs(root, "transformName", PIPELINE_REFERENCES);
    return document;
  }

  /** The schema of a workflow file, with the content of its actions left open. */
  public static Document workflow() throws HopException {
    Document document =
        openParts()
            .build(
                WorkflowMeta.class,
                WorkflowMeta.XML_TAG,
                "A Hop workflow (.hwf). The content of each action is described by the schema of"
                    + " its plugin, named after the plugin id in its type element.");
    Element root = rootElement(document);
    key(root, "actionName", "actions/action", "name");
    keyrefs(root, "actionName", WORKFLOW_REFERENCES);
    return document;
  }

  /**
   * A schema whose transforms or actions are open, but whose keys can read their names: a {@code
   * name} element in open content is validated against a top-level declaration, other elements are
   * skipped.
   */
  private static XmlMetadataSchema openParts() throws HopException {
    return XmlMetadataSchema.create().laxOpenContent().globalElement("name", "xs:string");
  }

  /**
   * The schema of a {@code transform} element of a transform plugin.
   *
   * @param pluginId the id of the plugin, or another id the plugin has
   * @throws HopException when no transform plugin has the id, or its class can't be loaded
   */
  public static Document transform(String pluginId) throws HopException {
    IPlugin plugin = plugin(TransformPluginType.class, pluginId);
    Class<?> metaClass = pluginClass(plugin, ITransformMeta.class);
    return plugin(metaClass, BaseTransformMeta.class, ITransformMeta.class)
        .build(
            TransformMeta.class,
            TransformMeta.XML_TAG,
            documentation("Transform", plugin, metaClass, BaseTransformMeta.class));
  }

  /**
   * The schema of an {@code action} element of an action plugin.
   *
   * @param pluginId the id of the plugin, or another id the plugin has
   * @throws HopException when no action plugin has the id, or its class can't be loaded
   */
  public static Document action(String pluginId) throws HopException {
    IPlugin plugin = plugin(ActionPluginType.class, pluginId);
    Class<?> actionClass = pluginClass(plugin, IAction.class);
    return plugin(actionClass, ActionBase.class, IAction.class)
        .build(
            ActionMeta.class,
            ActionMeta.XML_TAG,
            documentation("Action", plugin, actionClass, ActionBase.class));
  }

  /**
   * The schema of a plugin's element. A plugin class that writes its own XML, in a {@code getXml()}
   * of its own, isn't described by its {@code HopMetadataProperty} fields: its element is left
   * open.
   */
  private static XmlMetadataSchema plugin(Class<?> pluginClass, Class<?> base, Class<?> type)
      throws HopException {
    XmlMetadataSchema schema = XmlMetadataSchema.create();
    if (!writesOwnXml(pluginClass, base)) {
      schema.substitute(type, pluginClass);
    }
    return schema;
  }

  /**
   * Whether a plugin class writes its own XML: its {@code getXml()} is not the one of the base
   * class, which writes the {@code HopMetadataProperty} fields.
   */
  static boolean writesOwnXml(Class<?> pluginClass, Class<?> base) {
    try {
      return !pluginClass.getMethod("getXml").getDeclaringClass().isAssignableFrom(base);
    } catch (NoSuchMethodException e) {
      return false;
    }
  }

  /**
   * A schema by its name: {@value #PIPELINE}, {@value #WORKFLOW}, {@code transform/<plugin id>} or
   * {@code action/<plugin id>}.
   */
  public static Document byName(String name) throws HopException {
    if (PIPELINE.equals(name)) {
      return pipeline();
    }
    if (WORKFLOW.equals(name)) {
      return workflow();
    }
    if (name.startsWith(TRANSFORM_PREFIX)) {
      return transform(name.substring(TRANSFORM_PREFIX.length()));
    }
    if (name.startsWith(ACTION_PREFIX)) {
      return action(name.substring(ACTION_PREFIX.length()));
    }
    throw new HopException(
        "There is no XML Schema named '"
            + name
            + "': use pipeline, workflow, transform/<plugin id> or action/<plugin id>");
  }

  /** The names of all the schemas, sorted: pipeline, workflow, then those of the plugins. */
  public static List<String> names() {
    List<String> names = new ArrayList<>();
    names.add(PIPELINE);
    names.add(WORKFLOW);
    for (String id : pluginIds(TransformPluginType.class).keySet()) {
      names.add(TRANSFORM_PREFIX + id);
    }
    for (String id : pluginIds(ActionPluginType.class).keySet()) {
      names.add(ACTION_PREFIX + id);
    }
    return names;
  }

  /** The main id of each plugin of a type, sorted. */
  static Map<String, IPlugin> pluginIds(Class<? extends IPluginType> pluginType) {
    Map<String, IPlugin> plugins = new TreeMap<>();
    for (IPlugin plugin : PluginRegistry.getInstance().getPlugins(pluginType)) {
      plugins.put(plugin.getIds()[0], plugin);
    }
    return plugins;
  }

  /**
   * The path of a schema in an export, relative to the export folder: {@code xml/pipeline.xsd},
   * {@code xml/transforms/<plugin id>.xsd}, ...
   */
  public static String path(String name) {
    if (name.startsWith(TRANSFORM_PREFIX)) {
      return XML_FOLDER
          + "/"
          + TRANSFORMS_FOLDER
          + "/"
          + fileName(name.substring(TRANSFORM_PREFIX.length()))
          + XSD_EXTENSION;
    }
    if (name.startsWith(ACTION_PREFIX)) {
      return XML_FOLDER
          + "/"
          + ACTIONS_FOLDER
          + "/"
          + fileName(name.substring(ACTION_PREFIX.length()))
          + XSD_EXTENSION;
    }
    return XML_FOLDER + "/" + name + XSD_EXTENSION;
  }

  /** A plugin id as a file name: characters a file system may not take become underscores. */
  static String fileName(String id) {
    return id.replaceAll("[^A-Za-z0-9._-]", "_");
  }

  /** A schema as indented text. */
  public static String toXml(Document document) throws HopException {
    try {
      // The factory of the installation may be Saxon: it doesn't know every attribute
      Transformer transformer = XmlHandler.createSecureTransformerFactory().newTransformer();
      transformer.setOutputProperty(OutputKeys.INDENT, "yes");
      transformer.setOutputProperty("{http://xml.apache.org/xslt}indent-amount", "2");
      transformer.setOutputProperty(OutputKeys.ENCODING, "UTF-8");
      StringWriter writer = new StringWriter();
      transformer.transform(new DOMSource(document), new StreamResult(writer));
      return writer.toString();
    } catch (TransformerException e) {
      throw new HopException("Unable to write the XML Schema: " + e.getMessage(), e);
    }
  }

  private static IPlugin plugin(Class<? extends IPluginType> pluginType, String pluginId)
      throws HopException {
    IPlugin plugin = PluginRegistry.getInstance().getPlugin(pluginType, pluginId);
    if (plugin == null) {
      throw new HopException(
          "There is no "
              + (TransformPluginType.class.equals(pluginType) ? "transform" : "action")
              + " plugin with id '"
              + pluginId
              + "'");
    }
    return plugin;
  }

  private static Class<?> pluginClass(IPlugin plugin, Class<?> mainType) throws HopException {
    Object object = PluginRegistry.getInstance().loadClass(plugin, mainType);
    if (object == null) {
      throw new HopException("Unable to load the class of plugin '" + plugin.getIds()[0] + "'");
    }
    return object.getClass();
  }

  private static String documentation(
      String kind, IPlugin plugin, Class<?> pluginClass, Class<?> base) {
    String text = documentation(kind, plugin);
    return writesOwnXml(pluginClass, base)
        ? text
            + " This plugin writes its own XML, so this schema takes any content and checks none"
            + " of its settings."
        : text;
  }

  private static String documentation(String kind, IPlugin plugin) {
    StringBuilder text = new StringBuilder();
    text.append(kind).append(' ').append(plugin.getIds()[0]);
    if (StringUtils.isNotEmpty(plugin.getName())) {
      text.append(": ").append(plugin.getName());
    }
    if (StringUtils.isNotEmpty(plugin.getDescription())) {
      text.append(". ").append(plugin.getDescription());
    }
    if (StringUtils.isNotEmpty(plugin.getDocumentationUrl())) {
      text.append(" ").append(plugin.getDocumentationUrl());
    }
    return text.toString();
  }

  /** The root element declaration: the first xs:element child of xs:schema. */
  private static Element rootElement(Document document) {
    for (Node node = document.getDocumentElement().getFirstChild();
        node != null;
        node = node.getNextSibling()) {
      if (node instanceof Element element && "element".equals(element.getLocalName())) {
        return element;
      }
    }
    throw new IllegalStateException("The schema has no root element");
  }

  private static void key(Element root, String name, String selector, String field) {
    root.appendChild(identity(root, "key", name, null, selector, field));
  }

  private static void keyrefs(Element root, String refer, List<NameReference> references) {
    for (NameReference reference : references) {
      root.appendChild(
          identity(
              root, "keyref", reference.name(), refer, reference.selector(), reference.field()));
    }
  }

  private static Element identity(
      Element root, String kind, String name, String refer, String selector, String field) {
    Document document = root.getOwnerDocument();
    Element constraint = document.createElementNS(XmlMetadataSchema.XSD, "xs:" + kind);
    constraint.setAttribute("name", name);
    if (refer != null) {
      constraint.setAttribute("refer", refer);
    }
    Element selectorElement = document.createElementNS(XmlMetadataSchema.XSD, "xs:selector");
    selectorElement.setAttribute("xpath", selector);
    constraint.appendChild(selectorElement);
    Element fieldElement = document.createElementNS(XmlMetadataSchema.XSD, "xs:field");
    fieldElement.setAttribute("xpath", field);
    constraint.appendChild(fieldElement);
    return constraint;
  }

  /** Log and skip a plugin whose schema can't be made, for an export of all of them. */
  static void logSkipped(String name, Exception e) {
    LogChannel.GENERAL.logError("Unable to make the XML Schema " + name, e);
  }
}
