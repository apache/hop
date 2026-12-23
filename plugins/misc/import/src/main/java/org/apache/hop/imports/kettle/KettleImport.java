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

package org.apache.hop.imports.kettle;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileFilterSelector;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.filter.NameFileFilter;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.database.BaseDatabaseMeta;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.DatabasePluginType;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.NoneDatabaseMeta;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.plugins.TransformPluginType;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlFormatter;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.core.xml.XmlParserFactoryProducer;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.imp.ConnectionNameMap;
import org.apache.hop.imp.HopImportBase;
import org.apache.hop.imp.IHopImport;
import org.apache.hop.imp.ImportPlugin;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.api.IHopMetadataSerializer;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;

@ImportPlugin(
    id = "kettle",
    name = "Kettle Import",
    description = "Imports Kettle/PDI files, metadata and variables",
    documentationUrl = "/hop-vs-kettle/import-kettle-projects.html")
public class KettleImport extends HopImportBase implements IHopImport {
  private static final Class<?> PKG = KettleImport.class;
  private static final String CONST_RUN_CONFIGURATION = "run_configuration";
  private static final String CONST_TRANS_NAME = "trans_name";
  private static final String CONST_FILENAME = "filename";
  private static final String CONST_DESCRIPTION = "description";
  private static final String CONST_USERNAME = "username";
  private static final String CONST_CONNECTION = "connection";
  public static final String CONST_SERVERNAME = "servername";
  public static final String CONST_PASSWORD = "password";
  private static final String SFTP_PUT_TYPE = "SFTPPut";
  private static final String TRANS_EXECUTOR_TYPE = "TransExecutor";
  private static final String SFTP_CONNECTION_METADATA_KEY = "sftp-connection";

  /**
   * Kettle type ids for the Kafka consumer, plus {@code KafkaConsumer} once {@code
   * KettleKafkaConsumerInput} has been renamed. The sub-pipeline lives in {@code
   * transformationPath}, which this import renames to {@code pipelinePath}.
   */
  private static final List<String> KAFKA_CONSUMER_TYPES =
      List.of("KafkaConsumerInput", "KettleKafkaConsumerInput", "KafkaConsumer");

  /** The run configuration every Hop project is created with. */
  private static final String DEFAULT_RUN_CONFIGURATION = "local";

  /** The elements of a Kettle SFTPPut step which describe the server, not the upload itself. */
  private static final List<String> SFTP_CONNECTION_TAGS =
      List.of(
          CONST_SERVERNAME,
          "serverport",
          CONST_USERNAME,
          CONST_PASSWORD,
          "usekeyfilename",
          "keyfilename",
          "keyfilepass",
          "compression",
          "proxyType",
          "proxyHost",
          "proxyPort",
          "proxyUsername",
          "proxyPassword");

  /** The SFTP connections created during this import, by the step settings they came from. */
  private final Map<String, String> sftpConnectionNames = new HashMap<>();

  public static final String CONST_TABLESPACE = "tablespace";
  public static final String CONST_DATA_TABLESPACE = "data_tablespace";
  public static final String CONST_INDEX_TABLESPACE = "index_tablespace";

  private int kjbCounter;
  private int ktrCounter;
  private int otherCounter;

  /** Files left unchanged because the target already existed, per source type. */
  private int kjbSkippedCounter;

  private int ktrSkippedCounter;
  private int otherSkippedCounter;
  private String variablesTargetConfigFile;
  private String connectionsReportFileName;

  private enum EntryType {
    TRANS,
    JOB,
    START,
    DUMMY,
    FORMULA,
    GOOGLE_SHEETS_INPUT,
    METAINJECT,
    SIMPLE_MAPPING,
    OTHER
  };

  public KettleImport() {
    super();
  }

  @Override
  public void findFilesToImport() throws HopException {
    AtomicInteger count = new AtomicInteger();
    try {
      // Reset counters
      this.kjbCounter = 0;
      this.ktrCounter = 0;
      this.otherCounter = 0;
      this.kjbSkippedCounter = 0;
      this.ktrSkippedCounter = 0;
      this.otherSkippedCounter = 0;

      // Find all files...
      //
      List<FileObject> allFiles = new ArrayList<>();
      allFiles.addAll(HopVfs.findFiles(getInputFolder(), null, !skippingFolders));

      for (FileObject file : allFiles) {
        // Skip hidden files?
        //
        if (skippingHiddenFilesAndFolders && file.isHidden()) {
          continue;
        }

        String ext = file.getName().getExtension();
        if ("ktr".equalsIgnoreCase(ext) || "kjb".equalsIgnoreCase(ext)) {
          // This is a Kettle transformation or job
          //
          handleHopFile(file);
          count.incrementAndGet();
        } else {
          // Make sure it's not a folder or .git/ (redundant I know)
          //
          try {
            if (!file.getName().getURI().contains(".git/") && !file.isFolder()) {
              migratedFilesMap.put(file.getName().getURI(), null);
              otherCounter++;
              count.incrementAndGet();
            }
          } catch (IOException e) {
            throw new HopException("Error handling file " + file, e);
          }
        }
      }
    } catch (Exception e) {
      throw new HopException("Error find files to import from PDI/Kettle into Hop project", e);
    }

    getLog().logBasic("We found " + count.get() + " kettle files. ");
  }

  private void handleHopFile(FileObject kettleFile) throws HopException {
    Document doc = getDocFromFile(kettleFile);

    // import connections first
    //
    importDbConnections(doc, kettleFile);

    // move to processNode?
    String extension = kettleFile.getName().getExtension();
    Element documentElement = doc.getDocumentElement();

    // We need to add an element to the document:
    //
    //   name_sync_with_filename
    //
    Element nameSync = doc.createElement("name_sync_with_filename");
    nameSync.appendChild(doc.createTextNode("Y"));
    documentElement.appendChild(nameSync);

    if (extension.equalsIgnoreCase("ktr")) {
      ktrCounter++;
      renameNode(doc, documentElement, "pipeline");

      // Add the name-sync node in /pipeline/info/
      //
      Node targetNode = XmlHandler.getSubNode(documentElement, "info");
      if (targetNode != null) {
        targetNode.insertBefore(nameSync, XmlHandler.getSubNode(targetNode, CONST_DESCRIPTION));
        addCreatedHopVersion(doc, targetNode);
      }
    } else if (extension.equalsIgnoreCase("kjb")) {
      kjbCounter++;
      renameNode(doc, documentElement, "workflow");

      // Add the name-sync node in /workflow/
      //
      documentElement.insertBefore(
          nameSync, XmlHandler.getSubNode(documentElement, CONST_DESCRIPTION));
      addCreatedHopVersion(doc, documentElement);
    }

    processNode(doc, documentElement, EntryType.OTHER, 0);

    // Align x/y locations with a grid size...
    //
    int gridSize = Const.toInt(new Props().getProperty("CanvasGridSize"), 16);
    if (gridSize > 1) {
      alignLocations(documentElement, gridSize);
    }

    // Keep the document for later saving...
    //
    DOMSource domSource = new DOMSource(doc);
    getMigratedFilesMap().put(kettleFile.getName().getURI(), domSource);
  }

  /**
   * Grab the list of files to be migrated and copy them over...
   *
   * @throws HopException
   */
  @Override
  public void importFiles() throws HopException {

    try {
      TransformerFactory transformerFactory = XmlHandler.createSecureTransformerFactory();
      Transformer transformer = transformerFactory.newTransformer();
      transformer.setOutputProperty(OutputKeys.INDENT, "yes");

      Iterator<String> filesIterator = getMigratedFilesMap().keySet().iterator();
      while (filesIterator.hasNext() && (monitor == null || !monitor.isCanceled())) {

        String filename = filesIterator.next();
        DOMSource domSource = getMigratedFilesMap().get(filename);

        FileObject sourceFile = HopVfs.getFileObject(filename);
        if (sourceFile.isFolder()) {
          continue;
        }

        String targetFilename =
            filename.replaceAll(inputFolder.getName().getURI(), outputFolderName);

        if (domSource != null) {
          // We need to rename the target file extensions for these pipelines and workflows...
          targetFilename =
              targetFilename.replaceAll("\\.ktr$", ".hpl").replaceAll("\\.kjb$", ".hwf");
        }

        if (monitor != null) {
          monitor.subTask("Saving file " + targetFilename);
        }

        FileObject targetFile = HopVfs.getFileObject(targetFilename);
        if (isSkippingExistingTargetFiles() && targetFile.exists()) {
          recordSkippedExistingTarget(sourceFile, domSource);
          continue;
        }

        // Make sure the parent folder(s) exist...
        //
        if (!targetFile.getParent().exists()) {
          targetFile.getParent().createFolder();
        }

        if (domSource == null) {
          // copy any non-Hop files as is
          //
          try {
            NameFileFilter filter =
                new NameFileFilter(Collections.singletonList(sourceFile.getName().getBaseName()));
            targetFile.getParent().copyFrom(sourceFile.getParent(), new FileFilterSelector(filter));
          } catch (IOException e) {
            throw new HopException("Error copying file '" + filename, e);
          }
        } else {
          // Convert Kettle XML metadata to Hop (write the .hpl/.hwf)
          //
          ByteArrayOutputStream os = new ByteArrayOutputStream();

          try (ByteArrayOutputStream outputStream = new ByteArrayOutputStream()) {
            StreamResult streamResult = new StreamResult(outputStream);
            try {
              transformer.transform(domSource, streamResult);
            } catch (TransformerException e) {
              throw new HopException("Error importing file " + filename, e);
            } finally {
              outputStream.flush();
              outputStream.close();

              // Now pretty print the XML...
              //
              String xml =
                  XmlFormatter.format(
                      new String(outputStream.toByteArray(), StandardCharsets.UTF_8));
              try (OutputStream fileStream = HopVfs.getOutputStream(targetFilename, false)) {
                fileStream.write(xml.getBytes(StandardCharsets.UTF_8));
              }
              writtenHopFileNames.add(targetFilename);
            }
          }
        }
      }
    } catch (Exception e) {
      throw new HopException("Error importing Kettle files into Hop", e);
    }
  }

  @Override
  public void importConnections() throws HopException {
    collectConnectionsFromSharedXml();
    collectConnectionsFromJdbcProperties();
    importCollectedConnections();
  }

  @Override
  protected void afterConnectionRewrite() throws HopException {
    saveConnectionsReport();
  }

  private void saveConnectionsReport() throws HopException {
    // only create connections csv if we have connections
    if (!connectionsList.isEmpty()) {
      this.connectionsReportFileName = getOutputFolderName() + "/connections.csv";
      try (OutputStream outputStream =
          HopVfs.getOutputStream(this.connectionsReportFileName, false)) {
        writeCsvRow(outputStream, "file", "original_name", "target_name", "note");
        ConnectionNameMap nameMap =
            connectionRewriteResult != null ? connectionRewriteResult.getNameMap() : null;
        for (Map.Entry<String, String> entry : connectionFileMap.entrySet()) {
          String original = entry.getValue();
          String target = nameMap != null ? nameMap.targetFor(original) : original;
          writeCsvRow(outputStream, entry.getKey(), original, target, "");
        }
        if (nameMap != null) {
          for (ConnectionNameMap.Collision collision : nameMap.getCollisions()) {
            writeCsvRow(
                outputStream,
                "",
                "",
                collision.targetName(),
                "collision: '"
                    + collision.leftOriginal()
                    + "' and '"
                    + collision.rightOriginal()
                    + "'");
          }
        }
      } catch (IOException e) {
        throw new HopException("Error writing connections.csv file to project", e);
      }
    }
  }

  static void writeCsvRow(OutputStream outputStream, String... fields) throws IOException {
    for (int i = 0; i < fields.length; i++) {
      if (i > 0) {
        outputStream.write(',');
      }
      outputStream.write(csvField(fields[i]).getBytes(StandardCharsets.UTF_8));
    }
    outputStream.write(Const.CR.getBytes(StandardCharsets.UTF_8));
  }

  static String csvField(String value) {
    String field = Const.NVL(value, "");
    if (field.indexOf(',') >= 0
        || field.indexOf('"') >= 0
        || field.indexOf('\n') >= 0
        || field.indexOf('\r') >= 0) {
      return '"' + field.replace("\"", "\"\"") + '"';
    }
    return field;
  }

  private void importCollectedConnections() throws HopException {
    // Simply add the collected connections to the metadata provider...
    //
    IHopMetadataSerializer<DatabaseMeta> serializer =
        metadataProvider.getSerializer(DatabaseMeta.class);
    for (DatabaseMeta databaseMeta : connectionsList) {
      serializer.save(databaseMeta);
    }
  }

  public void collectConnectionsFromSharedXml() throws HopException {
    if (StringUtils.isEmpty(sharedXmlFilename)) {
      return;
    }
    collectingFromSharedXml = true;
    try {
      Document doc = getDocFromFile(HopVfs.getFileObject(sharedXmlFilename));
      importDbConnections(doc, HopVfs.getFileObject(sharedXmlFilename));
    } finally {
      collectingFromSharedXml = false;
    }
  }

  public void collectConnectionsFromJdbcProperties() throws HopException {
    if (StringUtils.isEmpty(jdbcPropertiesFilename)) {
      return;
    }
    try {
      Properties properties = new Properties();
      FileObject varFile = HopVfs.getFileObject(jdbcPropertiesFilename);
      InputStream inputStream = HopVfs.getInputStream(varFile);
      properties.load(inputStream);
      List<String> connNamesList = new ArrayList<>();
      for (String connKey : properties.stringPropertyNames()) {
        String connName = connKey.split("/")[0];
        if (!connNamesList.contains(connName)) {
          connNamesList.add(connName);
        }
      }

      for (String connName : connNamesList) {
        NoneDatabaseMeta database = new NoneDatabaseMeta();
        database.setDriverClass((String) properties.get(connName + "/driver"));
        database.setManualUrl((String) properties.get(connName + "/url"));
        database.setUsername((String) properties.get(connName + "/user"));
        database.setPassword((String) properties.get(connName + "/password"));
        DatabaseMeta databaseMeta = new DatabaseMeta();
        databaseMeta.setName(connName);
        database.setPluginId(databaseMeta.getPluginName());
        databaseMeta.setIDatabase(database);

        addDatabaseMeta(varFile.getName().getURI(), databaseMeta);
      }
    } catch (Exception e) {
      throw new HopException("Error importing properties database connection", e);
    }
  }

  private void importDbConnections(Document doc, FileObject kettleFile) throws HopException {

    PluginRegistry registry = PluginRegistry.getInstance();

    NodeList connectionList = doc.getElementsByTagName(CONST_CONNECTION);
    for (int i = 0; i < connectionList.getLength(); i++) {
      if (connectionList.item(i).getParentNode().equals(doc.getDocumentElement())) {
        Element connElement = (Element) connectionList.item(i);
        String databaseType = connElement.getElementsByTagName("type").item(0).getTextContent();
        IPlugin databasePlugin =
            registry.findPluginWithId(
                DatabasePluginType.class,
                connElement.getElementsByTagName("type").item(0).getTextContent());

        try {
          DatabaseMeta databaseMeta = new DatabaseMeta();
          IDatabase iDatabase = (BaseDatabaseMeta) registry.loadClass(databasePlugin);
          databaseMeta.setIDatabase(iDatabase);
          databaseMeta.setDatabaseType(databaseType);

          if (connElement.getElementsByTagName("name").getLength() > 0) {
            databaseMeta.setName(getTextContent(connElement, "name", 0));
          }
          if (connElement.getElementsByTagName("server").getLength() > 0) {
            databaseMeta.getIDatabase().setHostname(getTextContent(connElement, "server", 0));
          }
          if (connElement.getElementsByTagName("access").getLength() > 0) {
            databaseMeta
                .getIDatabase()
                .setAccessType(
                    DatabaseMeta.getAccessType(getTextContent(connElement, "access", 0)));
          }
          if (connElement.getElementsByTagName("database").getLength() > 0) {
            databaseMeta.getIDatabase().setDatabaseName(getTextContent(connElement, "database", 0));
          }
          if (connElement.getElementsByTagName("port").getLength() > 0) {
            databaseMeta.getIDatabase().setPort(getTextContent(connElement, "port", 0));
          }
          if (connElement.getElementsByTagName(CONST_USERNAME).getLength() > 0) {
            databaseMeta.getIDatabase().setUsername(getTextContent(connElement, CONST_USERNAME, 0));
          }
          if (connElement.getElementsByTagName(CONST_PASSWORD).getLength() > 0) {
            databaseMeta.getIDatabase().setPassword(getTextContent(connElement, CONST_PASSWORD, 0));
          }
          if (connElement.getElementsByTagName(CONST_SERVERNAME).getLength() > 0
              && !Utils.isEmpty(getTextContent(connElement, CONST_SERVERNAME, 0))) {
            databaseMeta
                .getIDatabase()
                .setServername(getTextContent(connElement, CONST_SERVERNAME, 0));
          }
          if (connElement.getElementsByTagName(CONST_TABLESPACE).getLength() > 0
              && !Utils.isEmpty(getTextContent(connElement, CONST_TABLESPACE, 0))) {
            databaseMeta
                .getIDatabase()
                .setDataTablespace(getTextContent(connElement, CONST_TABLESPACE, 0));
          }
          if (connElement.getElementsByTagName(CONST_DATA_TABLESPACE).getLength() > 0
              && !Utils.isEmpty(getTextContent(connElement, CONST_DATA_TABLESPACE, 0))) {
            databaseMeta
                .getIDatabase()
                .setDataTablespace(getTextContent(connElement, CONST_DATA_TABLESPACE, 0));
          }
          if (connElement.getElementsByTagName(CONST_INDEX_TABLESPACE).getLength() > 0
              && !Utils.isEmpty(getTextContent(connElement, CONST_INDEX_TABLESPACE, 0))) {
            databaseMeta
                .getIDatabase()
                .setIndexTablespace(getTextContent(connElement, CONST_INDEX_TABLESPACE, 0));
          }
          Map<String, String> attributesMap = new HashMap<>();
          NodeList connNodeList = connElement.getElementsByTagName("attributes");
          for (int j = 0; j < connNodeList.getLength(); j++) {
            if (connNodeList.item(j).getNodeName().equals("attributes")) {
              Node attributesNode = connNodeList.item(j);
              for (int k = 0; k < attributesNode.getChildNodes().getLength(); k++) {
                Node attributeNode = attributesNode.getChildNodes().item(k);
                String code = "";
                String attribute = "";
                for (int l = 0; l < attributeNode.getChildNodes().getLength(); l++) {
                  if (attributeNode.getChildNodes().item(l).getNodeName().equals("code")) {
                    code = attributeNode.getChildNodes().item(l).getTextContent();
                  }
                  if (attributeNode.getChildNodes().item(l).getNodeName().equals("attribute")) {
                    attribute = attributeNode.getChildNodes().item(l).getTextContent();
                  }
                  if (!Utils.isEmpty(code) && !Utils.isEmpty(attribute)) {
                    attributesMap.put(code, attribute);
                  }
                }
              }
            }
          }

          databaseMeta.getIDatabase().setAttributes(attributesMap);

          // Kettle stores the JDBC connection string of a generic database connection in a
          // CUSTOM_URL attribute, but Hop's GenericDatabaseMeta reads its URL from the manualUrl
          // field. Map it across so the imported connection keeps its URL (#5383). The driver
          // class is preserved automatically because both use the CUSTOM_DRIVER_CLASS attribute.
          if ("GENERIC".equals(databaseType) && attributesMap.containsKey("CUSTOM_URL")) {
            databaseMeta.getIDatabase().setManualUrl(attributesMap.get("CUSTOM_URL"));
          }

          addDatabaseMeta(kettleFile.getName().getURI(), databaseMeta);

        } catch (Exception e) {
          throw new HopException(
              "Error importing database type '"
                  + databaseType
                  + "' from file '"
                  + kettleFile.getName().getURI()
                  + "'",
              e);
        }
      }
    }
  }

  @Override
  public void importVariables() throws HopException {
    if (StringUtils.isEmpty(kettlePropertiesFilename)
        || StringUtils.isEmpty(targetConfigFilename)) {
      return;
    }

    collectVariablesFromKettleProperties();

    // Have the projects plugin handle the collected variables: add to project config
    //
    this.variablesTargetConfigFile = outputFolderName + "/" + targetConfigFilename;
    Object[] payload = {this.variablesTargetConfigFile, collectedVariables};
    ExtensionPointHandler.callExtensionPoint(log, variables, "HopImportVariables", payload);
  }

  private void renameNode(Document doc, Element element, String newElementName) {
    doc.renameNode(element, null, newElementName);
  }

  /**
   * The Kettle SFTPPut step keeps the server and its credentials in the step itself. Hop keeps them
   * in an SFTP connection in the metadata, so that the same server can be reached from every
   * transform and action. Move the settings of this step into such a connection and point the step
   * at it.
   */
  private void migrateSftpPutStep(Document doc, Node stepNode) {
    Map<String, String> settings = new LinkedHashMap<>();
    for (String tag : SFTP_CONNECTION_TAGS) {
      settings.put(tag, Const.NVL(XmlHandler.getTagValue(stepNode, tag), ""));
    }

    String transformName = Const.NVL(XmlHandler.getTagValue(stepNode, "name"), "SFTP Put");
    String connectionName = createSftpConnection(settings, transformName);

    for (String tag : SFTP_CONNECTION_TAGS) {
      removeChildElement(stepNode, tag);
    }

    // Very old files stored "delete the file after the upload" in a separate <remove> element.
    //
    Element removeElement = getChildElement(stepNode, "remove");
    if (removeElement != null) {
      if ("Y".equalsIgnoreCase(removeElement.getTextContent())
          && StringUtils.isEmpty(XmlHandler.getTagValue(stepNode, "aftersftpput"))) {
        setChildElement(doc, stepNode, "aftersftpput", "delete");
      }
      removeChildElement(stepNode, "remove");
    }

    // Kettle's typo, fixed in Hop.
    //
    Element addFilenameElement = getChildElement(stepNode, "addFilenameResut");
    if (addFilenameElement != null) {
      renameNode(doc, addFilenameElement, "addFilenameToResult");
    }

    setChildElement(doc, stepNode, CONST_CONNECTION, connectionName);
  }

  /**
   * Kettle writes the parameters of a mapping, a job executor and a transformation executor step as
   * {@code <parameters><variablemapping>}. Hop reads them the same way, except for the pipeline
   * executor, which reads {@code <variable_mapping>}.
   */
  private void migrateTransExecutorParameters(Document doc, Node stepNode) {
    Element parametersElement = getChildElement(stepNode, "parameters");
    if (parametersElement == null) {
      return;
    }
    Element variableMapping;
    while ((variableMapping = getChildElement(parametersElement, "variablemapping")) != null) {
      renameNode(doc, variableMapping, "variable_mapping");
    }
  }

  /**
   * Create an SFTP connection in the metadata for the given step settings, or return the name of
   * the one created earlier for the very same settings: a transformation with five steps talking to
   * the same server ends up with one connection, not five.
   *
   * @return the name of the connection to point the step at
   */
  private String createSftpConnection(Map<String, String> settings, String transformName) {
    String signature = settings.toString();
    String existingName = sftpConnectionNames.get(signature);
    if (existingName != null) {
      return existingName;
    }

    String name = uniqueSftpConnectionName(settings.get(CONST_SERVERNAME), transformName);
    sftpConnectionNames.put(signature, name);

    try {
      Class<IHopMetadata> connectionClass =
          metadataProvider.getMetadataClassForKey(SFTP_CONNECTION_METADATA_KEY);
      IHopMetadata connection = connectionClass.getDeclaredConstructor().newInstance();

      setSftpProperty(connection, "setName", name);
      setSftpProperty(
          connection,
          "setDescription",
          "Imported from the Kettle SFTPPut step \"" + transformName + "\"");
      setSftpProperty(connection, "setServerName", settings.get(CONST_SERVERNAME));
      setSftpProperty(connection, "setServerPort", Const.NVL(settings.get("serverport"), "22"));
      setSftpProperty(connection, "setUsername", settings.get(CONST_USERNAME));
      setSftpProperty(
          connection,
          "setPassword",
          Encr.decryptPasswordOptionallyEncrypted(settings.get(CONST_PASSWORD)));
      setSftpProperty(connection, "setKeyFilename", settings.get("keyfilename"));
      setSftpProperty(
          connection,
          "setKeyPassphrase",
          Encr.decryptPasswordOptionallyEncrypted(settings.get("keyfilepass")));
      setSftpProperty(connection, "setCompression", Const.NVL(settings.get("compression"), "none"));
      setSftpProperty(connection, "setProxyType", settings.get("proxyType"));
      setSftpProperty(connection, "setProxyHost", settings.get("proxyHost"));
      setSftpProperty(connection, "setProxyPort", settings.get("proxyPort"));
      setSftpProperty(connection, "setProxyUsername", settings.get("proxyUsername"));
      setSftpProperty(
          connection,
          "setProxyPassword",
          Encr.decryptPasswordOptionallyEncrypted(settings.get("proxyPassword")));
      connectionClass
          .getMethod("setUseKeyFile", boolean.class)
          .invoke(connection, "Y".equalsIgnoreCase(settings.get("usekeyfilename")));

      metadataProvider.getSerializer(connectionClass).save(connection);
      log.logBasic("Created SFTP connection '" + name + "' for step '" + transformName + "'");
    } catch (Exception e) {
      // Without the SFTP plugin there's no connection to create. The step is still pointed at the
      // name we picked, so all that's left for the user to do is to create it.
      //
      log.logError(
          "Unable to create SFTP connection '"
              + name
              + "' for step '"
              + transformName
              + "'. Please create it by hand in the metadata.",
          e);
    }
    return name;
  }

  /**
   * The name of an SFTP connection doubles as a VFS scheme, so it can only hold the characters a
   * URI scheme allows.
   */
  private String uniqueSftpConnectionName(String serverName, String transformName) {
    String base = StringUtils.isEmpty(serverName) ? transformName : serverName;
    String cleaned = StringUtils.strip(base.toLowerCase().replaceAll("[^a-z0-9]+", "-"), "-");
    String name = "sftp-" + (StringUtils.isEmpty(cleaned) ? CONST_CONNECTION : cleaned);
    String uniqueName = name;
    int copy = 2;
    while (sftpConnectionNames.containsValue(uniqueName)) {
      uniqueName = name + "-" + copy++;
    }
    return uniqueName;
  }

  private void setSftpProperty(IHopMetadata connection, String setter, String value)
      throws HopException {
    try {
      connection
          .getClass()
          .getMethod(setter, String.class)
          .invoke(connection, Const.NVL(value, ""));
    } catch (Exception e) {
      throw new HopException("Unable to set " + setter + " on an SFTP connection", e);
    }
  }

  private Element getChildElement(Node parent, String name) {
    NodeList children = parent.getChildNodes();
    for (int i = 0; i < children.getLength(); i++) {
      Node child = children.item(i);
      if (child.getNodeType() == Node.ELEMENT_NODE && child.getNodeName().equals(name)) {
        return (Element) child;
      }
    }
    return null;
  }

  private void removeChildElement(Node parent, String name) {
    Element child = getChildElement(parent, name);
    if (child != null) {
      parent.removeChild(child);
    }
  }

  /**
   * Record the version of Hop that imported this pipeline or workflow. The Kettle created and
   * modified date and user elements carry the same names in Hop, so they pass through the import
   * untouched and keep their original Kettle values.
   *
   * @param doc the document being imported
   * @param parent the node holding the metadata: /pipeline/info/ for a pipeline, /workflow/ for a
   *     workflow
   */
  private void addCreatedHopVersion(Document doc, Node parent) {
    // An empty element when the version isn't known, which happens when we're not running from
    // the packaged jars. That matches what the serializer writes for an unknown version.
    //
    Element createdHopVersion = doc.createElement("created_hop_version");
    createdHopVersion.appendChild(doc.createTextNode(Const.NVL(Const.getHopVersion(), "")));
    parent.insertBefore(createdHopVersion, XmlHandler.getSubNode(parent, CONST_DESCRIPTION));
  }

  private void setChildElement(Document doc, Node parent, String name, String value) {
    Element child = getChildElement(parent, name);
    if (child == null) {
      child = doc.createElement(name);
      parent.appendChild(child);
    }
    child.setTextContent(value);
  }

  /**
   * A Pipeline or Workflow action without a run configuration name refuses to run: both actions
   * throw "You need to specify a run configuration" when the name is empty, and neither falls back
   * to the parent's engine the way a Mapping transform does. Kettle only started writing the {@code
   * run_configuration} element in PDI 8, writes it empty when one was never selected, and later
   * versions still leave it out entirely, so fill it in at import time (#3814).
   *
   * <p>An element that is absent and one that is present but empty are the same thing here: neither
   * carries a name to preserve, so both get the default. An element that names a run configuration
   * is left to the main loop in {@link #processNode}, which keeps that name unless a default was
   * configured.
   *
   * @param entryNode the Kettle {@code entry} node being imported
   * @param entryType the type of the entry, only JOB and TRANS are handled
   */
  private void addMissingRunConfiguration(Document doc, Node entryNode, EntryType entryType) {
    if (entryType != EntryType.JOB && entryType != EntryType.TRANS) {
      return;
    }
    if (StringUtils.isNotBlank(getChildText(entryNode, CONST_RUN_CONFIGURATION))) {
      return;
    }
    // Reuses the element when the source wrote an empty one, so this never adds a second.
    setChildElement(
        doc, entryNode, CONST_RUN_CONFIGURATION, defaultActionRunConfiguration(entryType));
  }

  /**
   * The run configuration to give a Pipeline or Workflow action that has none. Falls back to the
   * {@code local} run configuration every Hop project is created with, because an empty name leaves
   * the action unable to execute. An action that already names one keeps that name when no default
   * is configured, so this fallback only applies to a missing or empty element.
   */
  private String defaultActionRunConfiguration(EntryType entryType) {
    String runConfiguration =
        entryType == EntryType.JOB
            ? defaultWorkflowRunConfiguration
            : defaultPipelineRunConfiguration;
    return StringUtils.isNotEmpty(runConfiguration) ? runConfiguration : DEFAULT_RUN_CONFIGURATION;
  }

  /**
   * Kettle spells some transform ids with a different case than Hop, for example {@code CsvInput}
   * and {@code CSVInput}, or uses another id of the plugin. Hop finds the plugin either way, but
   * icons and checks on the plugin id use the main id, so the imported transform gets that one.
   */
  private static void useMainTransformId(Node typeNode) {
    String type = typeNode.getTextContent();
    if (StringUtils.isEmpty(type)) {
      return;
    }
    IPlugin plugin = PluginRegistry.getInstance().getPlugin(TransformPluginType.class, type);
    if (plugin != null) {
      typeNode.setTextContent(plugin.getIds()[0]);
    }
  }

  private void processNode(Document doc, Node node, EntryType entryType, int depth) {
    Node nodeToProcess = node;
    NodeList nodeList = nodeToProcess.getChildNodes();

    // Set depth level
    depth += 1;

    // do a first pass to remove repository definitions
    for (int i = 0; i < nodeList.getLength(); i++) {
      Node repositoryNode = nodeList.item(i);
      if (repositoryNode.getNodeType() == Node.ELEMENT_NODE
          && KettleConst.repositoryTypes.contains(repositoryNode.getTextContent())) {
        for (int j = 0; j < node.getChildNodes().getLength(); j++) {
          Node childNode = node.getChildNodes().item(j);
          if ((childNode.getNodeName().equals("jobname")
                  || childNode.getNodeName().equals("transname")
                  || childNode.getNodeName().equals(CONST_TRANS_NAME))
              && !StringUtil.isEmpty(childNode.getTextContent())) {
            nodeToProcess = processRepositoryNode(node);
          }
        }
        nodeList = nodeToProcess.getChildNodes();
      }
    }

    Node firstFormulaNode = null;

    for (int i = 0; i < nodeList.getLength(); i++) {
      Node currentNode = nodeList.item(i);

      if (currentNode.getNodeType() == Node.ELEMENT_NODE) {
        // Identify if an entry is of type START or DUMMY type because they must be managed properly
        if (currentNode.getNodeName().equals("entry")) {
          entryType = EntryType.OTHER;
          Node entryTypeNode = null;
          boolean isEntryTypeSpecial = false;
          NodeList currentNodeChildNodes = currentNode.getChildNodes();
          for (int i1 = 0; i1 < currentNodeChildNodes.getLength(); i1++) {
            Node childNode = currentNodeChildNodes.item(i1);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
              if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0).getNodeValue().equals("SPECIAL")) {
                isEntryTypeSpecial = true;
                entryTypeNode = childNode;
              } else if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0).getNodeValue().equals("TRANS")) {
                entryType = EntryType.TRANS;
              } else if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0).getNodeValue().equals("JOB")) {
                entryType = EntryType.JOB;
              } else if (isEntryTypeSpecial
                  && childNode.getNodeName().equals("start")
                  && childNode.getChildNodes().item(0).getNodeValue().equals("Y")) {
                entryType = EntryType.START;
              } else if (isEntryTypeSpecial
                  && childNode.getNodeName().equals("dummy")
                  && childNode.getChildNodes().item(0).getNodeValue().equals("Y")) {
                entryType = EntryType.DUMMY;
                // Immediately change entry type to DUMMY to not bother about it later on
                entryTypeNode.getFirstChild().setTextContent("DUMMY");
              }
            }
          }
          addMissingRunConfiguration(doc, currentNode, entryType);
        }

        if (currentNode.getNodeName().equals("step")) {
          entryType = EntryType.OTHER;
          boolean sftpPutStep = false;
          boolean transExecutorStep = false;
          NodeList currentNodeChildNodes = currentNode.getChildNodes();
          for (int i1 = 0; i1 < currentNodeChildNodes.getLength(); i1++) {
            Node childNode = currentNodeChildNodes.item(i1);
            if (childNode.getNodeType() == Node.ELEMENT_NODE) {
              if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0).getNodeValue().equals(SFTP_PUT_TYPE)) {
                sftpPutStep = true;
              }
              if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0).getNodeValue().equals(TRANS_EXECUTOR_TYPE)) {
                transExecutorStep = true;
              }
              if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0) != null
                  && "Formula".equals(childNode.getChildNodes().item(0).getNodeValue())) {
                // Kettle/PDI Formula uses OpenFormula (semicolon arguments). Hop's Formula
                // transform is the POI engine, so imported steps take the OpenFormula id.
                entryType = EntryType.FORMULA;
                childNode.setTextContent("OpenFormula");
              }
              if (childNode.getNodeName().equals("type")
                  && childNode
                      .getChildNodes()
                      .item(0)
                      .getNodeValue()
                      .equals("PentahoGoogleSheetsPluginInputMeta")) {
                entryType = EntryType.GOOGLE_SHEETS_INPUT;
              }
              if (childNode.getNodeName().equals("type")
                  && KettleConst.mappingTypes.contains(
                      childNode.getChildNodes().item(0).getNodeValue())) {
                entryType = EntryType.SIMPLE_MAPPING;
              }
              if (childNode.getNodeName().equals("type")
                  && childNode.getChildNodes().item(0).getNodeValue().equals("MetaInject")) {
                entryType = EntryType.METAINJECT;
              }
              if (childNode.getNodeName().equals("type")) {
                useMainTransformId(childNode);
              }
            }
          }
          if (sftpPutStep) {
            migrateSftpPutStep(doc, currentNode);
          }
          if (transExecutorStep) {
            migrateTransExecutorParameters(doc, currentNode);
          }
        }

        // remove superfluous elements
        if (entryType == EntryType.OTHER) {
          if (KettleConst.kettleElementsToRemove.containsKey(currentNode.getNodeName())) {
            if (!StringUtils.isEmpty(
                KettleConst.kettleElementsToRemove.get(currentNode.getNodeName()))) {
              // see if we have multiple parent nodes to check for:
              if (KettleConst.kettleElementsToRemove.get(currentNode.getNodeName()).contains(",")) {
                Node parentNode = currentNode.getParentNode();
                String[] parentNodeNames =
                    KettleConst.kettleElementsToRemove.get(currentNode.getNodeName()).split(",");
                for (String parentNodeName : parentNodeNames) {
                  if (parentNode.getNodeName().equals(parentNodeName)) {
                    parentNode.removeChild(currentNode);
                  }
                }
              } else {
                if (currentNode
                    .getParentNode()
                    .getNodeName()
                    .equals(KettleConst.kettleElementsToRemove.get(currentNode.getNodeName()))) {
                  currentNode.getParentNode().removeChild(currentNode);
                }
              }
            } else {
              currentNode.getParentNode().removeChild(currentNode);
            }
          }
        } else if (entryType == EntryType.START) {
          if (KettleConst.kettleStartEntryElementsToRemove.containsKey(currentNode.getNodeName())) {
            currentNode.getParentNode().removeChild(currentNode);
          }
        } else if (entryType == EntryType.DUMMY
            && KettleConst.kettleDummyEntryElementsToRemove.containsKey(
                currentNode.getNodeName())) {
          currentNode.getParentNode().removeChild(currentNode);
        }

        if (entryType == EntryType.FORMULA && currentNode.getNodeName().equals("formula")) {
          if (firstFormulaNode == null) {
            Element formulasElement = doc.createElement("formulas");
            formulasElement.appendChild(currentNode);
            firstFormulaNode = formulasElement;
          } else {
            // Append new one to collection of new formula nodes
            firstFormulaNode.appendChild(currentNode);
          }
        } else if (entryType == EntryType.FORMULA
            && !currentNode.getNodeName().equals("formula")
            && firstFormulaNode != null
            && depth == 2) {
          // Always in same steps' nodeset, same depth level and we finished formula definition
          // nodes
          // Add new collections to formlua nodeset
          node.appendChild(firstFormulaNode);
          // reset the entry type to OTHER because we left the formula nodeset
          entryType = EntryType.OTHER;
          firstFormulaNode = null;
        } else if (entryType == EntryType.FORMULA
            && currentNode.getNodeName().equals("value_type")) {
          String formulaType = currentNode.getFirstChild().getNodeValue();
          currentNode
              .getFirstChild()
              .setNodeValue(Integer.toString(ValueMetaFactory.getIdForValueMeta(formulaType)));
        }

        if ((entryType == EntryType.JOB || entryType == EntryType.TRANS)
            && currentNode.getNodeName().equals(CONST_RUN_CONFIGURATION)) {
          String defaultRunConfiguration =
              entryType == EntryType.JOB
                  ? defaultWorkflowRunConfiguration
                  : defaultPipelineRunConfiguration;
          // Without a default, keep the name the source file carried. Blanking it leaves the
          // imported workflow or pipeline without a run configuration to execute with.
          if (StringUtils.isNotEmpty(defaultRunConfiguration)) {
            currentNode.setTextContent(defaultRunConfiguration);
          }
        }

        // rename Kettle elements to Hop elements
        if (KettleConst.kettleElementReplacements.containsKey(currentNode.getNodeName())) {
          renameNode(
              doc,
              (Element) currentNode,
              KettleConst.kettleElementReplacements.get(currentNode.getNodeName()));
        }

        // replace element contents with Hop equivalent
        if (KettleConst.kettleReplaceContent.containsKey(currentNode.getTextContent())) {
          currentNode.setTextContent(
              KettleConst.kettleReplaceContent.get(currentNode.getTextContent()));
        }

        processNode(doc, currentNode, entryType, depth);
      }

      // partial node content replacement
      if (currentNode.getNodeType() == Node.TEXT_NODE
          && !StringUtils.isEmpty(currentNode.getTextContent())) {
        for (Map.Entry<String, String> entry : KettleConst.kettleReplaceInContent.entrySet()) {
          if (currentNode.getTextContent().contains(entry.getKey())) {
            currentNode.setTextContent(
                currentNode.getTextContent().replace(entry.getKey(), entry.getValue()));
          }
        }
      }

      if ("pipelinePath".equals(currentNode.getNodeName())
          && isKafkaConsumerStep(currentNode.getParentNode())) {
        ensureKafkaPipelineExtension(currentNode);
      }

      if ((entryType == EntryType.SIMPLE_MAPPING || entryType == EntryType.METAINJECT)
          && currentNode.getNodeName().equals("transform")) {

        migrateTransformationReference(doc, currentNode);

        // Add the default pipeline run configuration. Metadata Injection reads a differently
        // named element than a mapping does. Without a default, keep what the source carried:
        // an empty element leaves the step without a run configuration to execute with.
        if (StringUtils.isNotEmpty(defaultPipelineRunConfiguration)) {
          setChildElement(
              doc,
              currentNode,
              entryType == EntryType.METAINJECT ? CONST_RUN_CONFIGURATION : "runConfiguration",
              defaultPipelineRunConfiguration);
        }
      }

      if (entryType == EntryType.GOOGLE_SHEETS_INPUT
          && currentNode.getNodeName().equals("jsonCredentialPath")) {
        String jsonCredentialKeyPath = currentNode.getTextContent();
        currentNode.setTextContent(jsonCredentialKeyPath.replace('\\', '/'));
      }
      if (entryType == EntryType.GOOGLE_SHEETS_INPUT && currentNode.getNodeName().equals("field")) {

        // get the second (1) child node to replace data types
        for (int j = 0; j < currentNode.getChildNodes().getLength(); j++) {
          Node childNode = currentNode.getChildNodes().item(j);
          if (childNode.getNodeName().equals("type")) {
            String typeNodeValue = childNode.getTextContent();
            switch (typeNodeValue) {
              case "Avro Record":
                childNode.setTextContent("20");
                break;
              case "BigNumber":
                childNode.setTextContent("6");
                break;
              case "Binary":
                childNode.setTextContent("8");
                break;
              case "Boolean":
                childNode.setTextContent("4");
                break;
              case "Date":
                childNode.setTextContent("3");
                break;
              case "Integer":
                childNode.setTextContent("5");
                break;
              case "Internet Address":
                childNode.setTextContent("10");
                break;
              case "Number":
                childNode.setTextContent("1");
                break;
              case "Serializable":
                childNode.setTextContent("7");
                break;
              case "String":
                childNode.setTextContent("2");
                break;
              case "Timestamp":
                childNode.setTextContent("9");
                break;
              // default to String
              default:
                childNode.setTextContent("2");
                break;
            }
          }
          if (childNode.getNodeName().equals("trim_type")) {
            String trimTypeNode = childNode.getTextContent();
            switch (trimTypeNode) {
              case "none":
                childNode.setTextContent("0");
                break;
              case "left":
                childNode.setTextContent("1");
                break;
              case "right":
                childNode.setTextContent("2");
                break;
              case "both":
                childNode.setTextContent("3");
                break;
              // don't trim if not known
              default:
                childNode.setTextContent("0");
                break;
            }
          }
        }
      }
    }
  }

  private boolean isKafkaConsumerStep(Node stepNode) {
    return stepNode != null && KAFKA_CONSUMER_TYPES.contains(getChildText(stepNode, "type"));
  }

  /**
   * Pentaho stores the Kafka consumer sub-transformation in {@code transformationPath}. A
   * repository reference, and a filename PDI resolves by appending {@code .ktr} itself, has no
   * extension. Hop only opens that sub-pipeline when {@code pipelinePath} ends with {@code .hpl}.
   */
  private void ensureKafkaPipelineExtension(Node pipelinePathNode) {
    String path = StringUtils.trimToEmpty(pipelinePathNode.getTextContent());
    if (path.isEmpty()
        || StringUtils.endsWithIgnoreCase(path, ".hpl")
        || StringUtils.endsWithIgnoreCase(path, ".hwf")
        || StringUtils.endsWithIgnoreCase(path, ".kjb")) {
      return;
    }
    if (StringUtils.endsWithIgnoreCase(path, ".ktr")) {
      pipelinePathNode.setTextContent(path.substring(0, path.length() - 4) + ".hpl");
      return;
    }
    int slash = Math.max(path.lastIndexOf('/'), path.lastIndexOf('\\'));
    String name = path.substring(slash + 1);
    if (!name.isEmpty() && name.indexOf('.') < 0) {
      pipelinePathNode.setTextContent(path + ".hpl");
    }
  }

  /**
   * A Kettle mapping or metadata injection step refers to its sub-transformation either by filename
   * or, when it was saved in a repository, by name and repository folder. Hop only knows filenames,
   * so a repository reference becomes a path below the project home. The repository elements are
   * removed either way.
   */
  private void migrateTransformationReference(Document doc, Node transformNode) {
    String specificationMethod = getChildText(transformNode, "specification_method");
    String transName = getChildText(transformNode, CONST_TRANS_NAME);
    String directoryPath = getChildText(transformNode, "directory_path");
    for (String name :
        new String[] {
          "specification_method", "trans_object_id", CONST_TRANS_NAME, "directory_path"
        }) {
      removeChildElement(transformNode, name);
    }

    Element filenameElement = getChildElement(transformNode, CONST_FILENAME);
    String filename = filenameElement == null ? "" : filenameElement.getTextContent();

    // Kettle keeps the repository name when you switch a step to a filename, so a filename wins
    // unless the step explicitly refers to the repository.
    if (StringUtils.isEmpty(transName)
        || (StringUtils.isNotEmpty(filename)
            && !StringUtils.startsWith(specificationMethod, "REPOSITORY"))) {
      return;
    }

    String folder = directoryPath == null ? "" : StringUtils.strip(directoryPath, "/");
    if (filenameElement == null) {
      filenameElement = doc.createElement(CONST_FILENAME);
      transformNode.appendChild(filenameElement);
    }
    filenameElement.setTextContent(
        Const.VAR_PROJECT_HOME + (folder.isEmpty() ? "" : "/" + folder) + "/" + transName + ".hpl");
  }

  private String getChildText(Node parent, String name) {
    Element child = getChildElement(parent, name);
    return child == null ? null : child.getTextContent();
  }

  private Node processRepositoryNode(Node repositoryNode) {

    String filename = "";
    String directory = Const.VAR_PROJECT_HOME;
    String type = "";
    Node filenameNode = null;

    for (int i = 0; i < repositoryNode.getChildNodes().getLength(); i++) {
      Node childNode = repositoryNode.getChildNodes().item(i);
      if (childNode.getNodeName().equals("directory")) {
        if (childNode.getTextContent().startsWith(System.getProperty("file.separator"))) {
          directory += childNode.getTextContent();
        } else {
          directory += System.getProperty("file.separator") + childNode.getTextContent();
        }
        repositoryNode.removeChild(childNode);
      }
      if (childNode.getNodeName().equals("type")) {
        if (KettleConst.jobTypes.contains(childNode.getTextContent())) {
          type = ".hwf";
        }
        if (KettleConst.transTypes.contains(childNode.getTextContent())) {
          type = ".hpl";
        }
      }
      if (childNode.getNodeName().equals(CONST_FILENAME)) {
        filename = childNode.getTextContent().replaceAll(".ktr", "").replaceAll(".kjb", "");
        childNode.setTextContent(filename + type);
        filenameNode = childNode;
      }

      if (childNode.getNodeName().equals(CONST_RUN_CONFIGURATION)) {
        childNode.setTextContent(DEFAULT_RUN_CONFIGURATION);
      }
      if (childNode.getNodeName().equals("jobname")
          || childNode.getNodeName().equals("transname")) {
        filename = childNode.getTextContent();
        repositoryNode.removeChild(childNode);
      }
    }

    filenameNode.setTextContent(directory + "/" + filename + type);

    return repositoryNode;
  }

  private Document getDocFromFile(FileObject kettleFile) throws HopException {
    try {
      DocumentBuilderFactory dbFactory = XmlParserFactoryProducer.createSecureDocBuilderFactory();
      dbFactory.setIgnoringElementContentWhitespace(true);
      DocumentBuilder dBuilder = dbFactory.newDocumentBuilder();
      return dBuilder.parse(HopVfs.getInputStream(kettleFile));
    } catch (Exception e) {
      throw new HopException("Error importing file '" + kettleFile + "'", e);
    }
  }

  private String getTextContent(Element element, String tagName, Integer itemIndex) {
    return element.getElementsByTagName(tagName).item(itemIndex).getTextContent();
  }

  @SuppressWarnings("java:S2184") // pixel values, cannot overflow
  private void alignLocations(Node parentNode, int gridSize) {
    NodeList childNodes = parentNode.getChildNodes();
    for (int i = 0; i < childNodes.getLength(); i++) {
      Node childNode = childNodes.item(i);
      String nodeName = childNode.getNodeName();
      if (nodeName.equals("xloc") || nodeName.equals("yloc")) {
        int value = Const.toInt(childNode.getTextContent(), 0);
        childNode.setTextContent(Integer.toString(gridSize * Math.round(value / gridSize)));
      }
      // Find more children
      //
      alignLocations(childNode, gridSize);
    }
  }

  /**
   * The find phase counts every source file as imported. A later skip leaves that file unchanged,
   * so move it from the imported count to the skipped count before the summary is shown.
   */
  private void recordSkippedExistingTarget(FileObject sourceFile, DOMSource domSource) {
    String extension = sourceFile.getName().getExtension();
    if (domSource != null && "kjb".equalsIgnoreCase(extension)) {
      kjbCounter = Math.max(0, kjbCounter - 1);
      kjbSkippedCounter++;
    } else if (domSource != null && "ktr".equalsIgnoreCase(extension)) {
      ktrCounter = Math.max(0, ktrCounter - 1);
      ktrSkippedCounter++;
    } else {
      otherCounter = Math.max(0, otherCounter - 1);
      otherSkippedCounter++;
    }
  }

  @Override
  public String getImportReport() {
    String eol = System.getProperty("line.separator");
    String messageString =
        BaseMessages.getString(PKG, "KettleImportDialog.ImportSummary.Imported.Label") + eol;
    messageString +=
        importedCountLine(
            getKjbCounter(),
            kjbSkippedCounter,
            "KettleImportDialog.ImportSummary.ImportedJobs.Label",
            "KettleImportDialog.ImportSummary.ImportedJobsSkipped.Label",
            eol);
    messageString +=
        importedCountLine(
            getKtrCounter(),
            ktrSkippedCounter,
            "KettleImportDialog.ImportSummary.ImportedTransf.Label",
            "KettleImportDialog.ImportSummary.ImportedTransfSkipped.Label",
            eol);
    messageString +=
        importedCountLine(
            getOtherCounter(),
            otherSkippedCounter,
            "KettleImportDialog.ImportSummary.ImportedOther.Label",
            "KettleImportDialog.ImportSummary.ImportedOtherSkipped.Label",
            eol);
    if (getVariableCounter() > 0) {
      messageString +=
          getVariableCounter()
              + " variables were imported into environment config file "
              + getVariablesTargetConfigFile()
              + eol
              + "You can use this as a configuration file in an environment."
              + eol;
    }
    if (getConnectionCounter() > 0) {
      messageString +=
          getConnectionCounter()
              + " database connections where saved in metadata folder "
              + getMetadataTargetFolder()
              + eol
              + eol;
      messageString +=
          "Connections with the same name and different configurations have only been saved once."
              + eol;
      if (appliedNamingSchemeName != null) {
        messageString +=
            "Relational connection names were rewritten with naming scheme '"
                + appliedNamingSchemeName
                + "'."
                + eol;
      } else {
        messageString +=
            "Relational connection names were aligned to a single case-sensitive spelling." + eol;
      }
      if (connectionRewriteResult != null) {
        messageString +=
            connectionRewriteResult.getConnectionsRenamed()
                + " connection metadata object(s) renamed, "
                + connectionRewriteResult.getFilesRewritten()
                + " pipeline/workflow file(s) updated."
                + eol;
        if (!connectionRewriteResult.getNameMap().getCollisions().isEmpty()) {
          messageString +=
              connectionRewriteResult.getNameMap().getCollisions().size()
                  + " name collision(s) were recorded (distinct connections mapping to the same target name)."
                  + eol;
        }
      }
      messageString +=
          "Check the following file for a list of connections that might need extra attention: "
              + getConnectionsReportFileName();
    }

    return messageString;
  }

  /**
   * One summary line. With nothing skipped this stays "{count} {label}". Otherwise it names both
   * the files written and the files left in place, including a zero written count.
   */
  private static String importedCountLine(
      int imported, int skipped, String labelKey, String skippedKey, String eol) {
    if (imported <= 0 && skipped <= 0) {
      return "";
    }
    if (skipped > 0) {
      return BaseMessages.getString(
              PKG, skippedKey, Integer.toString(imported), Integer.toString(skipped))
          + eol;
    }
    return imported + " " + BaseMessages.getString(PKG, labelKey) + eol;
  }

  /**
   * Gets kjbCounter
   *
   * @return value of kjbCounter
   */
  public int getKjbCounter() {
    return kjbCounter;
  }

  /**
   * @param kjbCounter The kjbCounter to set
   */
  public void setKjbCounter(int kjbCounter) {
    this.kjbCounter = kjbCounter;
  }

  /**
   * Gets ktrCounter
   *
   * @return value of ktrCounter
   */
  public int getKtrCounter() {
    return ktrCounter;
  }

  /**
   * @param ktrCounter The ktrCounter to set
   */
  public void setKtrCounter(int ktrCounter) {
    this.ktrCounter = ktrCounter;
  }

  /**
   * Gets otherCounter
   *
   * @return value of otherCounter
   */
  public int getOtherCounter() {
    return otherCounter;
  }

  /**
   * @param otherCounter The otherCounter to set
   */
  public void setOtherCounter(int otherCounter) {
    this.otherCounter = otherCounter;
  }

  public int getKjbSkippedCounter() {
    return kjbSkippedCounter;
  }

  public int getKtrSkippedCounter() {
    return ktrSkippedCounter;
  }

  public int getOtherSkippedCounter() {
    return otherSkippedCounter;
  }

  /**
   * Gets variablesTargetConfigFile
   *
   * @return value of variablesTargetConfigFile
   */
  public String getVariablesTargetConfigFile() {
    return variablesTargetConfigFile;
  }

  /**
   * @param variablesTargetConfigFile The variablesTargetConfigFile to set
   */
  public void setVariablesTargetConfigFile(String variablesTargetConfigFile) {
    this.variablesTargetConfigFile = variablesTargetConfigFile;
  }

  /**
   * Gets connectionsReportFileName
   *
   * @return value of connectionsReportFileName
   */
  public String getConnectionsReportFileName() {
    return connectionsReportFileName;
  }

  /**
   * @param connectionsReportFileName The connectionsReportFileName to set
   */
  public void setConnectionsReportFileName(String connectionsReportFileName) {
    this.connectionsReportFileName = connectionsReportFileName;
  }
}
