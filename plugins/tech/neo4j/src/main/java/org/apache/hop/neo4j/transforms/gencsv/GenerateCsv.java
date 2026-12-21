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

package org.apache.hop.neo4j.transforms.gencsv;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.neo4j.core.data.GraphData;
import org.apache.hop.neo4j.core.data.GraphNodeData;
import org.apache.hop.neo4j.core.data.GraphPropertyData;
import org.apache.hop.neo4j.core.data.GraphPropertyDataType;
import org.apache.hop.neo4j.core.data.GraphRelationshipData;
import org.apache.hop.neo4j.core.value.ValueMetaGraph;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class GenerateCsv extends BaseTransform<GenerateCsvMeta, GenerateCsvData> {

  public static final String CONST_IMPORT = "import/";

  /**
   * This is the base transform that forms that basis for all transform. You can derive from this
   * class to implement your own transform.
   *
   * @param transformMeta The TransformMeta object to run.
   * @param meta the transform specific metadata,
   * @param data the data object to store temporary data, database connections, caches, result sets,
   *     hashtables etc.
   * @param copyNr The copynumber for this transform.
   * @param pipelineMeta The TransInfo of which the transform transformMeta is part of.
   * @param pipeline The (running) pipeline to obtain information shared among the transform.
   */
  public GenerateCsv(
      TransformMeta transformMeta,
      GenerateCsvMeta meta,
      GenerateCsvData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    final var attributes = new LinkedHashMap<String, Object>();
    attributes.put("hop.graph.csv.uniqueness_strategy", meta.getUniquenessStrategy().name());
    attributes.put("hop.graph.csv.header_format", meta.getHeaderFormat().name());
    ExecutionAttributes.merge(this, attributes);
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {

    Object[] row = getRow();
    if (row == null) {
      // Write data in the buffer to CSV files...
      //
      writeBufferToCsv();

      // Close all files and pass the filenames to the next transform.
      // These are stored in the fileMap
      //
      if (data.fileMap != null) {
        for (CsvFile csvFile : data.fileMap.values()) {

          try {
            csvFile.closeFile();
          } catch (Exception e) {
            setErrors(1L);
            logError("Error flushing/closing file '" + csvFile.getFilename() + "'", e);
          }

          Object[] nodeFileRow = RowDataUtil.allocateRowData(data.outputRowMeta.size());
          nodeFileRow[0] = csvFile.getShortFilename();
          nodeFileRow[1] = csvFile.getFileType();
          putRow(data.outputRowMeta, nodeFileRow);
        }
      }

      if (getErrors() > 0) {
        stopAll();
      }

      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      data.fileMap = new HashMap<>();

      data.graphFieldIndex = getInputRowMeta().indexOfValue(meta.getGraphFieldName());
      if (data.graphFieldIndex < 0) {
        throw new HopException(
            "Unable to find graph field " + meta.getGraphFieldName() + "' in the transform input");
      }
      if (getInputRowMeta().getValueMeta(data.graphFieldIndex).getType()
          != ValueMetaGraph.TYPE_GRAPH) {
        throw new HopException("Field " + meta.getGraphFieldName() + "' needs to be of type Graph");
      }

      if (meta.getUniquenessStrategy() != UniquenessStrategy.None) {
        data.indexedGraphData =
            new IndexedGraphData(meta.getUniquenessStrategy(), meta.getUniquenessStrategy());
      } else {
        data.indexedGraphData = null;
      }
      data.filesPrefix = resolve(meta.getFilesPrefix());

      data.filenameField = resolve(meta.getFilenameField());
      data.fileTypeField = resolve(meta.getFileTypeField());

      data.baseFolder = resolve(meta.getBaseFolder());
      if (!data.baseFolder.endsWith(File.separator)) {
        data.baseFolder += File.separator;
      }

      data.importFolder = data.baseFolder + CONST_IMPORT;
    }

    if (meta.getUniquenessStrategy() != UniquenessStrategy.None) {

      // Add the row to the internal buffer...
      //
      addRowToBuffer(getInputRowMeta(), row);

    } else {

      // Get the graph data
      //
      ValueMetaGraph valueMetaGraph =
          (ValueMetaGraph) getInputRowMeta().getValueMeta(data.graphFieldIndex);
      GraphData graphData = valueMetaGraph.getGraphData(row[data.graphFieldIndex]);

      // Now we're going to build a map between the input graph data property sets and the file the
      // data will end up in.
      // This is stored in data.fileMap
      //
      if (data.fileMap == null) {
        data.fileMap = new HashMap<>();
      }

      // Process all the nodes and relationships in the graph data...
      // Write it all to CSV file
      //
      writeGraphDataToCsvFiles(graphData);
    }

    // Don't pass the rows to the next transform, only the file names at the end.
    //
    return true;
  }

  protected void writeGraphDataToCsvFiles(GraphData graphData) throws HopException {

    if (graphData == null) {
      return;
    }

    // First update the CSV files...
    //
    writeNodesToCsvFiles(graphData);

    // Now do the relationships...
    //
    writeRelationshipsToCsvFiles(graphData);
  }

  protected void writeNodesToCsvFiles(GraphData graphData) throws HopException {
    for (GraphNodeData nodeData : graphData.getNodes()) {

      // The files we're generating for import need to have the same sets of properties
      // This set of properties is the same for every transform generating the graph data types.
      // So we can use the name of the property transform given by the transform in combination with
      // the
      // pipeline and transform name.
      //
      String propertySetKey =
          GenerateCsvData.getPropertySetKey(
              graphData.getSourcePipelineName(),
              graphData.getSourceTransformName(),
              nodeData.getPropertySetId());

      // See if we have this set already?
      //
      CsvFile csvFile = data.fileMap.get(propertySetKey);
      if (csvFile == null) {
        // Create a new file and write the header for the node...
        //
        String filename = calculateNodeFilename(propertySetKey);
        String shortFilename = calculateNodeShortFilename(propertySetKey);
        csvFile = new CsvFile(filename, shortFilename, "Nodes");
        data.fileMap.put(propertySetKey, csvFile);

        try {
          csvFile.openFile();
        } catch (Exception e) {
          throw new HopException(
              "Unable to create nodes CSV file '" + csvFile.getFilename() + "'", e);
        }

        // The columns are the properties of every node of this property set in the graph data,
        // not only those of the first node: a node can leave out a property without a value.
        //
        setCsvFileColumns(
            csvFile,
            graphData.getNodes().stream()
                .filter(
                    node -> Objects.equals(node.getPropertySetId(), nodeData.getPropertySetId()))
                .map(GraphNodeData::getProperties)
                .toList());

        try {
          writeNodeCsvHeader(
              csvFile.getOutputStream(), csvFile.getPropsList(), csvFile.getIdFieldName());
        } catch (Exception e) {
          throw new HopException(
              "Unable to write node header to file '" + csvFile.getFilename() + "'", e);
        }
      }

      // Write a node data row to the CSV file...
      //
      GraphPropertyData[] columnProperties =
          getColumnProperties(csvFile, nodeData.getProperties(), "Node");
      try {
        writeNodeCsvRow(
            csvFile.getOutputStream(),
            nodeData,
            columnProperties,
            csvFile.getPropsList(),
            csvFile.getIdFieldName());
      } catch (Exception e) {
        throw new HopException("Unable to write a node to file '" + csvFile.getFilename() + "'", e);
      }
    }
  }

  /**
   * Set the columns of a CSV file: every property of the given nodes or relationships, in the order
   * they first appear, with the first data type found for each. The ID column is the first primary
   * property, or {@code id} without one.
   *
   * @param propertyLists the properties of each node or relationship of the file
   */
  private static void setCsvFileColumns(
      CsvFile csvFile, List<List<GraphPropertyData>> propertyLists) {
    Map<String, GraphPropertyDataType> types = new LinkedHashMap<>();
    String idFieldName = null;
    for (List<GraphPropertyData> properties : propertyLists) {
      for (GraphPropertyData property : properties) {
        if (types.get(property.getId()) == null) {
          types.put(property.getId(), property.getType());
        }
        if (idFieldName == null && property.isPrimary()) {
          idFieldName = property.getId();
        }
      }
    }
    for (Map.Entry<String, GraphPropertyDataType> entry : types.entrySet()) {
      csvFile.getPropsIndexes().put(entry.getKey(), csvFile.getPropsList().size());
      csvFile.getPropsList().add(new IdType(entry.getKey(), entry.getValue()));
    }
    csvFile.setIdFieldName(idFieldName == null ? "id" : idFieldName);
  }

  /**
   * Put the properties of a node or relationship in the order of the columns of its CSV file. A
   * column the node or relationship has no property for stays null and gets an empty value.
   */
  private static GraphPropertyData[] getColumnProperties(
      CsvFile csvFile, List<GraphPropertyData> properties, String kind) throws HopException {
    GraphPropertyData[] columnProperties = new GraphPropertyData[csvFile.getPropsList().size()];
    for (GraphPropertyData property : properties) {
      Integer index = csvFile.getPropsIndexes().get(property.getId());
      if (index == null) {
        throw new HopException(
            kind
                + " property '"
                + property.getId()
                + "' is not a column of file '"
                + csvFile.getFilename()
                + "': its header was written from the graph data that came before it. Choose a"
                + " uniqueness strategy to build the header from all the graph data.");
      }
      columnProperties[index] = property;
    }
    return columnProperties;
  }

  protected void writeRelationshipsToCsvFiles(GraphData graphData) throws HopException {
    for (GraphRelationshipData relationshipData : graphData.getRelationships()) {

      // The files we're generating for import need to have the same sets of properties
      // This set of properties is the same for every transform generating the graph data types.
      // So we can use the name of the property transform given by the transform in combination with
      // the
      // pipeline and transform name.
      //
      String propertySetKey =
          GenerateCsvData.getPropertySetKey(
              graphData.getSourcePipelineName(),
              graphData.getSourceTransformName(),
              relationshipData.getPropertySetId());

      // See if we have this set already?
      //
      CsvFile csvFile = data.fileMap.get(propertySetKey);
      if (csvFile == null) {
        // Create a new file and write the header for the node...
        //
        String filename = calculateRelatiohshipsFilename(propertySetKey);
        String shortFilename = calculateRelatiohshipsShortFilename(propertySetKey);
        csvFile = new CsvFile(filename, shortFilename, "Relationships");
        data.fileMap.put(propertySetKey, csvFile);

        try {
          csvFile.openFile();
        } catch (Exception e) {
          throw new HopException(
              "Unable to create relationships CSV file '" + csvFile.getFilename() + "'", e);
        }

        // The columns are the properties of every relationship of this property set in the graph
        // data, not only those of the first relationship.
        //
        setCsvFileColumns(
            csvFile,
            graphData.getRelationships().stream()
                .filter(
                    relationship ->
                        Objects.equals(
                            relationship.getPropertySetId(), relationshipData.getPropertySetId()))
                .map(GraphRelationshipData::getProperties)
                .toList());

        try {
          writeRelsCsvHeader(
              csvFile.getOutputStream(), csvFile.getPropsList(), csvFile.getPropsIndexes());
        } catch (Exception e) {
          throw new HopException(
              "Unable to write relationships header to file '" + csvFile.getFilename() + "'", e);
        }
      }

      // Write a relationships data row to the CSV file...
      //
      GraphPropertyData[] columnProperties =
          getColumnProperties(csvFile, relationshipData.getProperties(), "Relationship");
      try {
        writeRelsCsvRow(csvFile.getOutputStream(), relationshipData, columnProperties);
      } catch (Exception e) {
        throw new HopException(
            "Unable to write a relationship to file '" + csvFile.getFilename() + "'", e);
      }
    }
  }

  protected void writeBufferToCsv() throws HopException {

    try {

      if (meta.getUniquenessStrategy() != UniquenessStrategy.None) {

        // Same logic
        //
        writeGraphDataToCsvFiles(data.indexedGraphData);
      }

    } catch (Exception e) {
      throw new HopException("Unable to generate CSV data for Neo4j import", e);
    }
  }

  private String calculateNodeShortFilename(String propertySetKey) {
    return CONST_IMPORT
        + Const.NVL(data.filesPrefix + "-", "")
        + "nodes-"
        + propertySetKey
        + "-"
        + resolve("${" + Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR + "}")
        + ".csv";
  }

  private String calculateNodeFilename(String propertySetKey) {
    return data.importFolder
        + Const.NVL(data.filesPrefix + "-", "")
        + "nodes-"
        + propertySetKey
        + "-"
        + resolve("${" + Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR + "}")
        + ".csv";
  }

  private String calculateRelatiohshipsShortFilename(String propertySetKey) {
    return CONST_IMPORT
        + Const.NVL(data.filesPrefix + "-", "")
        + "rels-"
        + propertySetKey
        + "-"
        + resolve("${" + Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR + "}")
        + ".csv";
  }

  private String calculateRelatiohshipsFilename(String propertySetKey) {
    return data.importFolder
        + Const.NVL(data.filesPrefix + "-", "")
        + "rels-"
        + propertySetKey
        + "-"
        + resolve("${" + Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR + "}")
        + ".csv";
  }

  /** True for plain column names, false for the headers of neo4j-admin import. */
  private boolean isPlainHeader() {
    return meta.getHeaderFormat() == CsvHeaderFormat.PLAIN;
  }

  private static String noTypeMessage(IdType prop) {
    return "Property '"
        + prop.getId()
        + "' has no data type: this transform can't import a property without one.";
  }

  void writeNodeCsvHeader(OutputStream os, List<IdType> props, String idFieldName)
      throws HopException, IOException {
    // Write the values to the file...
    //

    StringBuffer header = new StringBuffer();
    boolean plain = isPlainHeader();

    // The id...
    //
    header.append(idFieldName);
    if (!plain) {
      header.append(":ID");
    }

    for (IdType prop : props) {

      if (!prop.getId().equals(idFieldName)) {
        header.append(",");

        header.append(prop.getId());
        if (prop.getType() == null) {
          throw new HopException(noTypeMessage(prop));
        }
        if (!plain) {
          header.append(":").append(prop.getType().getImportType());
        }
      }
    }
    header.append(plain ? ",label" : ",:LABEL");
    header.append(Const.CR);

    os.write(header.toString().getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Write a node in the columns of the header written by {@link #writeNodeCsvHeader}: the ID, then
   * every other property, then the labels.
   *
   * @param columnProperties the properties of the node in the order of the columns, null for a
   *     column the node has no property for
   */
  private void writeNodeCsvRow(
      OutputStream os,
      GraphNodeData node,
      GraphPropertyData[] columnProperties,
      List<IdType> props,
      String idFieldName)
      throws IOException {

    StringBuilder row = new StringBuilder();

    // First write the ID: the primary property that names the ID column, or the node ID.
    //
    GraphPropertyData idProperty = null;
    for (GraphPropertyData prop : columnProperties) {
      if (prop != null && prop.isPrimary() && prop.getId().equals(idFieldName)) {
        idProperty = prop;
        break;
      }
    }
    if (idProperty != null) {
      appendValue(row, idProperty);
    } else {
      row.append('"').append(GraphPropertyData.escapeString(node.getId())).append('"');
    }

    // Now write the other properties, an empty value for a property the node doesn't have
    //
    for (int i = 0; i < props.size(); i++) {
      if (!props.get(i).getId().equals(idFieldName)) {
        row.append(",");
        appendPropertyValue(row, columnProperties[i]);
      }
    }

    // Now write the labels for this node
    //
    for (int i = 0; i < node.getLabels().size(); i++) {
      if (i == 0) {
        row.append(",");
      } else {
        row.append(";");
      }
      String label = node.getLabels().get(i);
      row.append(label);
    }
    row.append(Const.CR);

    // Write it out
    //
    os.write(row.toString().getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Append the value of a property to a CSV row. A missing property or a null value gets an empty
   * field, which neo4j-admin import reads as no property. A quoted empty string would set an empty
   * string.
   */
  private static void appendPropertyValue(StringBuilder row, GraphPropertyData prop) {
    if (prop != null && prop.getValue() != null) {
      appendValue(row, prop);
    }
  }

  /** Append the value of a property to a CSV row, a String in quotes, also when it is null. */
  private static void appendValue(StringBuilder row, GraphPropertyData prop) {
    if (prop.getType() == GraphPropertyDataType.String) {
      row.append('"').append(prop.toString()).append('"');
    } else {
      row.append(prop.toString());
    }
  }

  /**
   * Write a relationship in the columns of the header written by {@link #writeRelsCsvHeader}.
   *
   * @param columnProperties the properties of the relationship in the order of the columns, null
   *     for a column the relationship has no property for
   */
  private void writeRelsCsvRow(
      OutputStream os, GraphRelationshipData relationship, GraphPropertyData[] columnProperties)
      throws IOException, HopException {

    StringBuilder row = new StringBuilder();
    row.append('"')
        .append(GraphPropertyData.escapeString(relationship.getSourceNodeId()))
        .append('"');

    // Now write the list of properties to the file, an empty value for a missing property.
    //
    for (GraphPropertyData prop : columnProperties) {
      row.append(",");
      appendPropertyValue(row, prop);
    }

    row.append(",")
        .append('"')
        .append(GraphPropertyData.escapeString(relationship.getTargetNodeId()))
        .append('"');

    // Now write the relationship type/label
    // Neo4j import requires a valid relationship type - cannot be null
    String relationshipLabel = relationship.getLabel();
    if (StringUtils.isEmpty(relationshipLabel)) {
      throw new HopException(
          "Relationship label/type cannot be null or empty. All relationships must have a type specified.");
    }
    row.append(",").append(relationshipLabel);
    row.append(Const.CR);

    // Write it out
    //
    os.write(row.toString().getBytes(StandardCharsets.UTF_8));
  }

  void writeRelsCsvHeader(OutputStream os, List<IdType> props, Map<String, Integer> propertyIndexes)
      throws HopException, IOException {
    StringBuffer header = new StringBuffer();
    boolean plain = isPlainHeader();

    header.append(plain ? "start_id" : ":START_ID");

    for (IdType prop : props) {

      header.append(",");

      header.append(prop.getId());
      if (prop.getType() == null) {
        throw new HopException(noTypeMessage(prop));
      }
      if (!plain) {
        header.append(":").append(prop.getType().getImportType());
      }
    }

    header.append(plain ? ",end_id,type" : ",:END_ID,:TYPE").append(Const.CR);

    os.write(header.toString().getBytes(StandardCharsets.UTF_8));
  }

  protected void addRowToBuffer(IRowMeta inputRowMeta, Object[] row) throws HopException {

    try {

      ValueMetaGraph valueMetaGraph =
          (ValueMetaGraph) inputRowMeta.getValueMeta(data.graphFieldIndex);
      if (valueMetaGraph == null) {
        throw new HopException(
            "Unable to find graph field '" + meta.getGraphFieldName() + "' in the input row");
      }
      GraphData graphData = valueMetaGraph.getGraphData(row[data.graphFieldIndex]);
      if (graphData == null) {
        // An empty graph value has nothing to add, as in writeGraphDataToCsvFiles()
        return;
      }

      // Add all nodes and relationship to the indexed graph...
      //
      for (GraphNodeData node : graphData.getNodes()) {

        // Copy the data and calculate a unique property set ID
        //
        GraphNodeData nodeCopy = new GraphNodeData(node);
        nodeCopy.setPropertySetId(
            graphData.getSourcePipelineName()
                + "-"
                + graphData.getSourceTransformName()
                + "-"
                + node.getPropertySetId());

        data.indexedGraphData.addAndIndexNode(nodeCopy);
      }

      for (GraphRelationshipData relationship : graphData.getRelationships()) {

        // Copy the data and calculate a unique property set ID
        //
        GraphRelationshipData relationshipCopy = new GraphRelationshipData(relationship);
        relationshipCopy.setPropertySetId(
            graphData.getSourcePipelineName()
                + "-"
                + graphData.getSourceTransformName()
                + "-"
                + relationship.getPropertySetId());

        data.indexedGraphData.addAndIndexRelationship(relationshipCopy);
      }

    } catch (Exception e) {
      throw new HopException("Error adding row to gencsv buffer", e);
    }
  }
}
