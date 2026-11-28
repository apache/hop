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

package org.apache.hop.pipeline.transforms.delete;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.SqlStatement;
import org.apache.hop.core.annotations.ActionTransformType;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.api.RelationalLineage;
import org.apache.hop.lineage.model.RelationalIoOperation;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.DatabaseImpact;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * This class takes care of deleting values in a table using a certain condition and values for
 * input.
 */
@Getter
@Setter
@Transform(
    id = "Delete",
    image = "delete.svg",
    name = "i18n::Delete.Name",
    description = "i18n::Delete.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Output",
    keywords = "i18n::DeleteMeta.Keyword",
    documentationUrl = "/pipeline/transforms/delete.html",
    actionTransformTypes = {ActionTransformType.DELETE, ActionTransformType.RDBMS})
@RelationalLineage(operation = RelationalIoOperation.DELETE)
public class DeleteMeta extends BaseTransformMeta<Delete, DeleteData> {
  private static final Class<?> PKG = DeleteMeta.class;

  /** database connection */
  @HopMetadataProperty(key = "lookup")
  private DeleteLookupField lookup;

  /** database connection */
  @HopMetadataProperty(
      key = "connection",
      injectionKeyDescription = "DeleteMeta.Injection.Connection",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  /** Commit size for inserts/updates */
  @HopMetadataProperty(key = "commit", injectionKeyDescription = "DeleteMeta.Injection.CommitSize")
  private String commitSize;

  /** Flag to indicate the use of batch deletes, disabled by default for backward compatibility */
  @HopMetadataProperty(
      key = "use_batch",
      injectionKeyDescription = "DeleteMeta.Injection.UseBatchUpdate",
      injectionKey = "BATCH_UPDATE")
  private boolean useBatchUpdate;

  /** The rows per statement of a new Delete transform. */
  public static final String DEFAULT_ROWS_PER_STATEMENT = "100";

  /**
   * With batch deletes, how many rows one DELETE statement carries, when every key condition is "="
   * on a column of its own and the database declares a DELETE of several rows. A new transform has
   * {@link #DEFAULT_ROWS_PER_STATEMENT}; a transform loaded without the option deletes one row per
   * statement.
   */
  @HopMetadataProperty(
      key = "rows_per_statement",
      injectionKey = "ROWS_PER_STATEMENT",
      injectionKeyDescription = "DeleteMeta.Injection.RowsPerStatement")
  private String rowsPerStatement;

  public DeleteMeta() {
    super();
    lookup = new DeleteLookupField();
    // allocate BaseTransformMeta
  }

  /**
   * @return Returns the commitSize.
   */
  public String getCommitSizeVar() {
    return commitSize;
  }

  /**
   * @param vs - variable variables to be used for searching variable value usually "this" for a
   *     calling transform
   * @return Returns the commitSize.
   */
  public int getCommitSize(IVariables vs) {
    // this happens when the transform is created via API and no setDefaults was called
    commitSize = Const.NVL(commitSize, "0");
    String resolved = vs.resolve(commitSize);
    String expanded = Const.expandIntegerString(resolved);
    return Integer.parseInt(expanded != null ? expanded : resolved);
  }

  /**
   * @param variables resolves a variable in the rows per statement
   * @return the rows per statement asked for; 1 when it is blank, not a number or less than 1
   */
  public int getRowsPerStatement(IVariables variables) {
    String resolved = variables.resolve(Const.NVL(rowsPerStatement, ""));
    if (Utils.isEmpty(resolved)) {
      return 1;
    }
    String expanded = Const.expandIntegerString(resolved.trim());
    return Math.max(1, Const.toInt(expanded != null ? expanded : resolved.trim(), 1));
  }

  public DeleteMeta(DeleteMeta obj) {

    this.connection = obj.connection;
    this.commitSize = obj.commitSize;
    this.useBatchUpdate = obj.useBatchUpdate;
    this.rowsPerStatement = obj.rowsPerStatement;
    this.lookup = new DeleteLookupField(obj.lookup);
  }

  @Override
  public void setDefault() {
    commitSize = "100";
    rowsPerStatement = DEFAULT_ROWS_PER_STATEMENT;
    lookup.setSchemaName("");
    lookup.setTableName(BaseMessages.getString(PKG, "DeleteMeta.DefaultTableName.Label"));
  }

  @Override
  public void getFields(
      IRowMeta rowMeta,
      String origin,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    // Default: nothing changes to rowMeta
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
    CheckResult cr;
    String errorMessage = "";
    DatabaseMeta databaseMeta = null;

    try {
      databaseMeta =
          metadataProvider.getSerializer(DatabaseMeta.class).load(variables.resolve(connection));
    } catch (HopException e) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG, "DeleteMeta.CheckResult.DatabaseMetaError", variables.resolve(connection)),
              transformMeta);
      remarks.add(cr);
    }

    if (databaseMeta != null) {
      Database db = new Database(loggingObject, variables, databaseMeta);
      try {
        db.connect();

        if (!Utils.isEmpty(lookup.getTableName())) {
          cr =
              new CheckResult(
                  ICheckResult.TYPE_RESULT_OK,
                  BaseMessages.getString(PKG, "DeleteMeta.CheckResult.TablenameOK"),
                  transformMeta);
          remarks.add(cr);

          boolean first = true;
          boolean errorFound = false;
          errorMessage = "";

          // Check fields in table
          IRowMeta r = db.getTableFieldsMeta(lookup.getSchemaName(), lookup.getTableName());
          if (r != null) {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(PKG, "DeleteMeta.CheckResult.VisitTableSuccessfully"),
                    transformMeta);
            remarks.add(cr);

            List<DeleteKeyField> keyFields = lookup.getFields();
            for (DeleteKeyField keyField : keyFields) {
              String lufield = keyField.getKeyLookup();

              IValueMeta v = r.searchValueMeta(lufield);
              if (v == null) {
                if (first) {
                  first = false;
                  errorMessage +=
                      BaseMessages.getString(
                              PKG, "DeleteMeta.CheckResult.MissingCompareFieldsInTargetTable")
                          + Const.CR;
                }
                errorFound = true;
                errorMessage += "\t\t" + lufield + Const.CR;
              }
            }
            if (errorFound) {
              cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
            } else {
              cr =
                  new CheckResult(
                      ICheckResult.TYPE_RESULT_OK,
                      BaseMessages.getString(PKG, "DeleteMeta.CheckResult.FoundLookupFields"),
                      transformMeta);
            }
            remarks.add(cr);
          } else {
            errorMessage =
                BaseMessages.getString(PKG, "DeleteMeta.CheckResult.CouldNotReadTableInfo");
            cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
            remarks.add(cr);
          }
        }

        // Look up fields in the input stream <prev>
        if (prev != null && !prev.isEmpty()) {
          cr =
              new CheckResult(
                  ICheckResult.TYPE_RESULT_OK,
                  BaseMessages.getString(
                      PKG,
                      "DeleteMeta.CheckResult.ConnectedTransformSuccessfully",
                      String.valueOf(prev.size())),
                  transformMeta);
          remarks.add(cr);

          boolean first = true;
          errorMessage = "";
          boolean errorFound = false;

          List<DeleteKeyField> keyFields = lookup.getFields();
          for (DeleteKeyField field : keyFields) {
            String keyStr = field.getKeyStream();
            IValueMeta v = prev.searchValueMeta(keyStr);
            if (v == null) {
              if (first) {
                first = false;
                errorMessage +=
                    BaseMessages.getString(PKG, "DeleteMeta.CheckResult.MissingFields") + Const.CR;
              }
              errorFound = true;
              errorMessage += "\t\t" + keyStr + Const.CR;
            }
          }
          for (DeleteKeyField keyField : keyFields) {
            String keyStr2 = keyField.getKeyStream2();
            if (!StringUtils.isEmpty(keyStr2)) {
              IValueMeta v = prev.searchValueMeta(keyStr2);
              if (v == null) {
                if (first) {
                  first = false;
                  errorMessage +=
                      BaseMessages.getString(PKG, "DeleteMeta.CheckResult.MissingFields2")
                          + Const.CR;
                }
                errorFound = true;
                errorMessage += "\t\t" + keyStr2 + Const.CR;
              }
            }
          }
          if (errorFound) {
            cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
          } else {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(PKG, "DeleteMeta.CheckResult.AllFieldsFound"),
                    transformMeta);
          }
          remarks.add(cr);

        } else {
          errorMessage =
              BaseMessages.getString(PKG, "DeleteMeta.CheckResult.MissingFields3") + Const.CR;
          cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
          remarks.add(cr);
        }
      } catch (HopException e) {
        errorMessage =
            BaseMessages.getString(PKG, "DeleteMeta.CheckResult.DatabaseError") + e.getMessage();
        cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
        remarks.add(cr);
      } finally {
        db.disconnect();
      }
    } else {
      errorMessage = BaseMessages.getString(PKG, "DeleteMeta.CheckResult.InvalidConnection");
      cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
      remarks.add(cr);
    }

    // See if we have input streams leading to this transform!
    if (input.length > 0) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "DeleteMeta.CheckResult.TransformReceivingInfo"),
              transformMeta);
      remarks.add(cr);
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "DeleteMeta.CheckResult.NoInputReceived"),
              transformMeta);
      remarks.add(cr);
    }
  }

  @Override
  public SqlStatement getSqlStatements(
      IVariables variables,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      IHopMetadataProvider metadataProvider) {

    DatabaseMeta databaseMeta = pipelineMeta.findDatabase(connection, variables);

    // default: nothing to do!
    SqlStatement ret = new SqlStatement(transformMeta.getName(), databaseMeta, null);

    if (databaseMeta != null) {
      if (prev != null && !prev.isEmpty()) {
        if (!Utils.isEmpty(lookup.getTableName())) {
          Database db = new Database(loggingObject, variables, databaseMeta);
          try {
            db.connect();

            String schemaTable =
                databaseMeta.getQuotedSchemaTableCombination(
                    variables, lookup.getSchemaName(), lookup.getTableName());
            String crTable = db.getDDL(schemaTable, prev, null, false, null, true);

            String crIndex = "";
            String[] idxFields = null;
            List<DeleteKeyField> keyFields = lookup.getFields();
            if (!keyFields.isEmpty()) {
              idxFields = new String[keyFields.size()];
              for (int i = 0; i < keyFields.size(); i++) {
                idxFields[i] = keyFields.get(i).getKeyLookup();
              }
            } else {
              ret.setError(BaseMessages.getString(PKG, "DeleteMeta.CheckResult.KeyFieldsRequired"));
            }

            // Key lookup dimensions...
            if (idxFields != null
                && idxFields.length > 0
                && !db.checkIndexExists(schemaTable, idxFields)) {
              String indexName = "idx_" + lookup.getTableName() + "_lookup";
              crIndex =
                  db.getCreateIndexStatement(
                      lookup.getSchemaName(),
                      lookup.getTableName(),
                      indexName,
                      idxFields,
                      false,
                      false,
                      false,
                      true);
            }

            String sql = crTable + crIndex;
            if (sql.isEmpty()) {
              ret.setSql(null);
            } else {
              ret.setSql(sql);
            }
          } catch (HopException e) {
            ret.setError(
                BaseMessages.getString(PKG, "DeleteMeta.Returnvalue.ErrorOccurred")
                    + e.getMessage());
          }
        } else {
          ret.setError(
              BaseMessages.getString(PKG, "DeleteMeta.Returnvalue.NoTableDefinedOnConnection"));
        }
      } else {
        ret.setError(BaseMessages.getString(PKG, "DeleteMeta.Returnvalue.NoReceivingAnyFields"));
      }
    } else {
      ret.setError(BaseMessages.getString(PKG, "DeleteMeta.Returnvalue.NoConnectionDefined"));
    }

    return ret;
  }

  @Override
  public void analyseImpact(
      IVariables variables,
      List<DatabaseImpact> impact,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {

    if (prev != null) {
      // Lookup: we do a lookup on the natural keys
      List<DeleteKeyField> keyFields = lookup.getFields();
      for (DeleteKeyField keyField : keyFields) {
        String keyStr = keyField.getKeyStream();
        IValueMeta v = prev.searchValueMeta(keyStr);

        try {
          DatabaseMeta databaseMeta =
              metadataProvider
                  .getSerializer(DatabaseMeta.class)
                  .load(variables.resolve(connection));
          DatabaseImpact ii =
              new DatabaseImpact(
                  DatabaseImpact.TYPE_IMPACT_DELETE,
                  pipelineMeta.getName(),
                  transformMeta.getName(),
                  databaseMeta.getDatabaseName(),
                  lookup.getTableName(),
                  keyField.getKeyLookup(),
                  keyField.getKeyStream(),
                  v != null ? v.getOrigin() : "?",
                  "",
                  "Type = " + v.toStringMeta());
          impact.add(ii);
        } catch (HopException e) {
          throw new HopTransformException(
              "Unable to get databaseMeta for connection: "
                  + Const.CR
                  + variables.resolve(connection),
              e);
        }
      }
    }
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
