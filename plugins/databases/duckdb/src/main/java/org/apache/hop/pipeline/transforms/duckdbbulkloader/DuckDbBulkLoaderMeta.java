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

package org.apache.hop.pipeline.transforms.duckdbbulkloader;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.ActionTransformType;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.api.RelationalLineage;
import org.apache.hop.lineage.model.RelationalIoOperation;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Loads rows into a DuckDB table through DuckDB's appender, which writes them straight into the
 * table's storage instead of running an INSERT per row or per batch.
 */
@Getter
@Setter
@Transform(
    id = "DuckDbBulkLoader",
    image = "duckdb.svg",
    name = "i18n::DuckDbBulkLoader.Name",
    description = "i18n::DuckDbBulkLoader.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Bulk",
    keywords = "duckdb,bulk,load,appender,database",
    documentationUrl = "/pipeline/transforms/duckdb-bulkloader.html",
    isIncludeJdbcDrivers = true,
    classLoaderGroup = "duckdb-db",
    actionTransformTypes = {ActionTransformType.RDBMS})
@RelationalLineage(operation = RelationalIoOperation.WRITE)
@GuiPlugin
public class DuckDbBulkLoaderMeta
    extends BaseTransformMeta<DuckDbBulkLoader, DuckDbBulkLoaderData> {
  private static final Class<?> PKG = DuckDbBulkLoaderMeta.class;

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "DUCKDB_BULK_LOADER_DIALOG";

  private static final String GROUP_TARGET = "i18n::DuckDbBulkLoader.Group.Target";

  @GuiWidgetElement(
      order = "0100",
      type = GuiElementType.METADATA,
      metadata = DatabaseMeta.class,
      label = "i18n::DuckDbBulkLoader.Connection.Label",
      toolTip = "i18n::DuckDbBulkLoader.Connection.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_TARGET)
  @HopMetadataProperty(
      key = "connection",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  @GuiWidgetElement(
      order = "0200",
      type = GuiElementType.TEXT,
      label = "i18n::DuckDbBulkLoader.Schema.Label",
      toolTip = "i18n::DuckDbBulkLoader.Schema.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_TARGET)
  @HopMetadataProperty(
      key = "schema",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_SCHEMA)
  private String schemaName;

  @GuiWidgetElement(
      order = "0300",
      type = GuiElementType.TEXT,
      label = "i18n::DuckDbBulkLoader.Table.Label",
      toolTip = "i18n::DuckDbBulkLoader.Table.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_TARGET)
  @HopMetadataProperty(key = "table", hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TABLE)
  private String tableName;

  @GuiWidgetElement(
      order = "0400",
      type = GuiElementType.CHECKBOX,
      label = "i18n::DuckDbBulkLoader.Truncate.Label",
      toolTip = "i18n::DuckDbBulkLoader.Truncate.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.BOXES,
      group = GROUP_TARGET)
  @HopMetadataProperty(
      key = "truncate",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_TRUNCATE)
  private boolean truncateTable;

  /**
   * The fields to load and their columns. Empty loads every input field into the column with the
   * same name. A column no field goes into gets its default value, or null.
   */
  @HopMetadataProperty(groupKey = "fields", key = "field")
  private List<DuckDbBulkLoaderField> fields;

  public DuckDbBulkLoaderMeta() {
    fields = new ArrayList<>();
  }

  public DuckDbBulkLoaderMeta(DuckDbBulkLoaderMeta other) {
    this();
    connection = other.connection;
    schemaName = other.schemaName;
    tableName = other.tableName;
    truncateTable = other.truncateTable;
    for (DuckDbBulkLoaderField field : other.fields) {
      fields.add(new DuckDbBulkLoaderField(field));
    }
  }

  @Override
  public DuckDbBulkLoaderMeta clone() {
    return new DuckDbBulkLoaderMeta(this);
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    DatabaseMeta databaseMeta = null;
    if (Utils.isEmpty(connection)) {
      remarks.add(error(transformMeta, "DuckDbBulkLoader.Check.NoConnection"));
    } else {
      databaseMeta = pipelineMeta.findDatabase(connection, variables);
      if (databaseMeta == null) {
        remarks.add(error(transformMeta, "DuckDbBulkLoader.Check.ConnectionNotFound", connection));
      } else if (!databaseMeta.getIDatabase().isDuckDbVariant()) {
        remarks.add(error(transformMeta, "DuckDbBulkLoader.Check.NotDuckDb", connection));
        databaseMeta = null;
      }
    }
    if (Utils.isEmpty(tableName)) {
      remarks.add(error(transformMeta, "DuckDbBulkLoader.Check.NoTable"));
    } else if (databaseMeta != null) {
      checkTable(remarks, transformMeta, prev, variables, databaseMeta);
    }
    if (transformMeta.getCopies(variables) > 1) {
      remarks.add(error(transformMeta, "DuckDbBulkLoader.Check.Copies"));
    }
    if (input.length == 0) {
      remarks.add(error(transformMeta, "DuckDbBulkLoader.Check.NoInput"));
    }
    if (prev != null) {
      for (DuckDbBulkLoaderField field : fields) {
        if (!Utils.isEmpty(field.getStreamField())
            && prev.indexOfValue(field.getStreamField()) < 0) {
          remarks.add(
              error(transformMeta, "DuckDbBulkLoader.Check.FieldNotFound", field.getStreamField()));
        }
      }
    }
  }

  /**
   * Looks the table up: whether it is there, whether the fields go into columns that exist, and
   * whether the loader can write the type of every column a field goes into.
   */
  private void checkTable(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      IRowMeta prev,
      IVariables variables,
      DatabaseMeta databaseMeta) {
    DuckDbTarget target =
        DuckDbTarget.of(variables.resolve(schemaName), variables.resolve(tableName));
    List<DuckDbTarget.Column> columns;
    try (Database db = new Database(loggingObject, variables, databaseMeta)) {
      db.connect();
      columns = target.readColumns(db.getConnection());
    } catch (Exception e) {
      remarks.add(
          error(
              transformMeta,
              "DuckDbBulkLoader.Check.TableUnreadable",
              target.qualifiedName(),
              e.getMessage()));
      return;
    }
    if (columns.isEmpty()) {
      remarks.add(error(transformMeta, "DuckDbBulkLoader.Error.NoTable", target.qualifiedName()));
      return;
    }
    if (prev == null) {
      return;
    }
    Map<String, Integer> fieldOfColumn;
    try {
      fieldOfColumn = DuckDbBulkLoader.fieldOfColumn(columns, prev, fields);
    } catch (HopException e) {
      remarks.add(
          new CheckResult(ICheckResult.TYPE_RESULT_ERROR, e.getMessage().trim(), transformMeta));
      return;
    }
    for (DuckDbTarget.Column column : columns) {
      if (fieldOfColumn.containsKey(DuckDbBulkLoader.key(column.name()))
          && !DuckDbColumnWriter.isSupported(column.type())) {
        remarks.add(
            error(
                transformMeta,
                "DuckDbBulkLoader.Error.UnsupportedColumnType",
                column.name(),
                column.type()));
      }
    }
  }

  private static CheckResult error(TransformMeta transformMeta, String key, String... parameters) {
    return new CheckResult(
        ICheckResult.TYPE_RESULT_ERROR,
        BaseMessages.getString(PKG, key, parameters),
        transformMeta);
  }

  @Override
  public boolean supportsErrorHandling() {
    return false;
  }
}
