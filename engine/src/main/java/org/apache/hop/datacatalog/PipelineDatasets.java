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

package org.apache.hop.datacatalog;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaNone;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.LineageDefinitions;
import org.apache.hop.lineage.LineageFileIdentity;
import org.apache.hop.lineage.LineageRelationalIdentity;
import org.apache.hop.lineage.LineageSqlTables;
import org.apache.hop.lineage.model.DatasetIoLineagePayload;
import org.apache.hop.lineage.model.DatasetIoOperation;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoLineagePayload;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.lineage.model.LineagePayload;
import org.apache.hop.lineage.model.RelationalIoLineagePayload;
import org.apache.hop.lineage.model.RelationalTable;
import org.apache.hop.lineage.model.RelationalWriteColumn;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * The tables, files and other datasets a pipeline declares it reads and writes, named the way
 * lineage names them, so a catalog finds the datasets the lineage sinks write. Nothing runs and no
 * database is asked for anything. Experimental.
 */
public final class PipelineDatasets {

  /**
   * A dataset a pipeline touches.
   *
   * @param dataset how a catalog finds it
   * @param readBy the transforms that read it
   * @param writtenBy the transforms that write it
   */
  public record TouchedDataset(DatasetRef dataset, Set<String> readBy, Set<String> writtenBy) {}

  /**
   * A dataset one transform declares, with the fields it declares for it.
   *
   * @param dataset how a catalog finds it
   * @param read true when the transform reads it, false when it writes it
   * @param fields the fields the transform declares for the dataset, or null when it declares none:
   *     it takes them from the dataset when it runs, such as a Table input that runs its query
   * @param wholeLayout true when the fields are the whole layout of the dataset, with their types,
   *     such as the fields of a file; false when they are only the names of some of its columns,
   *     such as the columns a Table output writes
   */
  public record DeclaredDataset(
      DatasetRef dataset, boolean read, IRowMeta fields, boolean wholeLayout) {}

  private PipelineDatasets() {}

  /**
   * The datasets the transforms of a pipeline declare, each once, in the order of the transforms. A
   * transform whose declaration can't be resolved (a connection that doesn't exist, a variable that
   * isn't set) adds nothing.
   */
  public static List<TouchedDataset> of(PipelineMeta meta, IVariables variables) {
    Map<DatasetRef, TouchedDataset> found = new LinkedHashMap<>();
    for (TransformMeta transform : meta.getTransforms()) {
      for (DeclaredDataset declared : declaredBy(meta, transform, variables)) {
        TouchedDataset touched =
            found.computeIfAbsent(
                declared.dataset(),
                d -> new TouchedDataset(d, new LinkedHashSet<>(), new LinkedHashSet<>()));
        (declared.read() ? touched.readBy() : touched.writtenBy()).add(transform.getName());
      }
    }
    return new ArrayList<>(found.values());
  }

  /**
   * The datasets one transform declares, in the order it declares them, with the fields it declares
   * for each. Empty when its declaration can't be resolved (a connection that doesn't exist, a
   * variable that isn't set). Nothing runs and no database is asked for anything.
   *
   * <p>A transform that declares the fields of its table itself ({@link IDeclaresDatasetFields},
   * such as with a schema definition) gives those fields, with their types, for the one table it
   * reads or writes.
   */
  public static List<DeclaredDataset> declaredBy(
      PipelineMeta meta, TransformMeta transform, IVariables variables) {
    List<LineagePayload> declared;
    try {
      declared = LineageDefinitions.declaredIo(meta, transform, variables, false);
    } catch (Exception e) {
      // The fields the transform declares itself can still be there
      declared = List.of();
    }
    List<DeclaredDataset> found = new ArrayList<>();
    for (LineagePayload payload : declared) {
      if (payload instanceof FileIoLineagePayload file) {
        boolean read = file.getOperation() == FileIoOperation.READ;
        LineageFileIdentity.Identity identity =
            LineageFileIdentity.of(read ? file.getSourceUri() : file.getTargetUri());
        if (identity != null) {
          IRowMeta fields = fileFields(file.getContentSchema());
          add(
              found,
              DatasetRef.of(identity.namespace(), identity.name()),
              read,
              fields,
              fields != null);
        }
      } else if (payload instanceof DatasetIoLineagePayload other) {
        // A topic, a BigQuery table, a Pub/Sub subscription, ...
        if (!Utils.isEmpty(other.getNamespace()) && !Utils.isEmpty(other.getName())) {
          add(
              found,
              DatasetRef.of(other.getNamespace(), other.getName()),
              other.getOperation() == DatasetIoOperation.READ,
              null,
              false);
        }
      } else if (payload instanceof RelationalIoLineagePayload relational
          && !Utils.isEmpty(relational.getDatasetNamespace())) {
        List<RelationalTable> inputs = relational.getInputs();
        List<RelationalTable> outputs = relational.getOutputs();
        if (inputs.isEmpty() && outputs.isEmpty() && !Utils.isEmpty(relational.getSqlText())) {
          // Table input: the tables are in its SQL, found as the sinks find them
          LineageSqlTables.Tables parsed =
              LineageSqlTables.parse(relational.getSqlText(), relational.getDatasetNamespace());
          inputs = parsed.inputs();
          outputs = parsed.outputs();
        }
        addTables(found, relational, inputs, true, null);
        // The columns a transform writes belong to the one table it declares
        addTables(
            found,
            relational,
            outputs,
            false,
            outputs.size() == 1 ? columnNames(relational.getWriteColumns()) : null);
      }
    }
    addDeclaredFields(found, meta, transform, variables);
    return found;
  }

  /**
   * The fields a transform declares itself, with their types, such as with a schema definition.
   * They replace the fields of the one table its lineage declaration names in the same direction.
   * With no table or several (a join), nothing is replaced.
   */
  private static void addDeclaredFields(
      List<DeclaredDataset> found,
      PipelineMeta meta,
      TransformMeta transform,
      IVariables variables) {
    if (!(transform.getTransform() instanceof IDeclaresDatasetFields declaresFields)) {
      return;
    }
    IDeclaresDatasetFields.DeclaredFields declared;
    try {
      declared = declaresFields.declaredFields(meta, variables);
    } catch (Exception e) {
      return;
    }
    if (declared == null || declared.fields() == null || declared.fields().isEmpty()) {
      return;
    }
    int index = -1;
    for (int i = 0; i < found.size(); i++) {
      if (found.get(i).read() == declared.read()) {
        if (index >= 0) {
          // Several tables, such as a join: the fields can't be told apart
          return;
        }
        index = i;
      }
    }
    if (index >= 0) {
      DeclaredDataset table = found.get(index);
      found.set(index, new DeclaredDataset(table.dataset(), table.read(), declared.fields(), true));
    }
  }

  /** The fields of a file, or null when its layout is not declared. */
  private static IRowMeta fileFields(FileIoContentSchema content) {
    if (content == null || content.getColumns().isEmpty()) {
      return null;
    }
    IRowMeta fields = new RowMeta();
    for (FileIoTabularColumn column : content.getColumns()) {
      if (Utils.isEmpty(column.getName())) {
        continue;
      }
      fields.addValueMeta(valueMeta(column));
    }
    return fields.isEmpty() ? null : fields;
  }

  /** A field of a file, typed as declared; a type Hop doesn't know has no type. */
  private static IValueMeta valueMeta(FileIoTabularColumn column) {
    int type =
        Utils.isEmpty(column.getHopTypeName())
            ? IValueMeta.TYPE_NONE
            : ValueMetaFactory.getIdForValueMeta(column.getHopTypeName());
    if (type != IValueMeta.TYPE_NONE) {
      try {
        return ValueMetaFactory.createValueMeta(
            column.getName(), type, column.getLength(), column.getPrecision());
      } catch (Exception e) {
        // No such value type plugin: no type to compare
      }
    }
    return new ValueMetaNone(column.getName());
  }

  /** The names of the columns a transform writes, or null when it doesn't list them. */
  private static IRowMeta columnNames(List<RelationalWriteColumn> columns) {
    if (columns == null || columns.isEmpty()) {
      return null;
    }
    IRowMeta fields = new RowMeta();
    for (RelationalWriteColumn column : columns) {
      if (!Utils.isEmpty(column.getTargetColumn())
          && fields.searchValueMeta(column.getTargetColumn()) == null) {
        fields.addValueMeta(new ValueMetaString(column.getTargetColumn()));
      }
    }
    return fields.isEmpty() ? null : fields;
  }

  private static void addTables(
      List<DeclaredDataset> found,
      RelationalIoLineagePayload relational,
      List<RelationalTable> tables,
      boolean read,
      IRowMeta fields) {
    for (RelationalTable table : tables) {
      String name =
          LineageRelationalIdentity.datasetName(
              LineageRelationalIdentity.withDefaults(
                  table, relational.getDefaultCatalog(), relational.getDefaultSchema()));
      if (!Utils.isEmpty(name)) {
        add(found, DatasetRef.of(relational.getDatasetNamespace(), name), read, fields, false);
      }
    }
  }

  private static void add(
      List<DeclaredDataset> found,
      DatasetRef dataset,
      boolean read,
      IRowMeta fields,
      boolean wholeLayout) {
    if (dataset.isComplete()) {
      found.add(new DeclaredDataset(dataset, read, fields, wholeLayout));
    }
  }
}
