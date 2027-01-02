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

package org.apache.hop.pipeline.transforms.update;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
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
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.util.StringUtil;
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
import org.apache.hop.pipeline.transform.utils.RowMetaUtils;

@Transform(
    id = "Update",
    image = "update.svg",
    name = "i18n::Update.Name",
    description = "i18n::Update.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Output",
    keywords = "i18n::UpdateMeta.keyword",
    documentationUrl = "/pipeline/transforms/update.html",
    actionTransformTypes = {ActionTransformType.RDBMS, ActionTransformType.OUTPUT})
@Getter
@Setter
@RelationalLineage(operation = RelationalIoOperation.WRITE)
public class UpdateMeta extends BaseTransformMeta<Update, UpdateData> {
  private static final Class<?> PKG = UpdateMeta.class;

  /** The rows per statement of a new transform. */
  public static final String DEFAULT_ROWS_PER_STATEMENT = "100";

  /** Commit size for inserts/updates */
  @HopMetadataProperty(
      key = "commit",
      injectionKeyDescription = "UpdateMeta.Injection.CommitSize",
      injectionKey = "COMMIT_SIZE")
  private String commitSize;

  /** Lookup key fields * */
  @HopMetadataProperty(key = "lookup")
  private UpdateLookupField lookupField;

  /** update errors are ignored if this flag is set to true */
  @HopMetadataProperty(
      key = "error_ignored",
      injectionKeyDescription = "UpdateMeta.Injection.IgnoreLookupFailure",
      injectionKey = "IGNORE_LOOKUP_FAILURE")
  private boolean errorIgnored;

  /** adds a boolean field to the output indicating success of the update */
  @HopMetadataProperty(
      key = "ignore_flag_field",
      injectionKeyDescription = "UpdateMeta.Injection.IgnoreFlagField",
      injectionKey = "FLAG_FIELD")
  private String ignoreFlagField;

  /** adds a boolean field to skip lookup and directly update selected fields */
  @HopMetadataProperty(
      key = "skip_lookup",
      injectionKeyDescription = "UpdateMeta.Injection.SkipLookup",
      injectionKey = "SKIP_LOOKUP")
  private boolean skipLookup;

  @HopMetadataProperty(
      key = "skip_lookup_variable",
      injectionKeyDescription = "UpdateMeta.Injection.SkipLookupVariable",
      injectionKey = "SKIP_LOOKUP_VARIABLE")
  private String skipLookupVariable;

  /**
   * Compare the values in the database instead of looking them up first: no SELECT runs, and the
   * UPDATE only touches a row whose update fields differ from the input (NULL-safe). A key that is
   * not found and a row that is unchanged both update nothing, so they can't be told apart: this
   * needs "skip lookup" or "ignore lookup failure" without a flag field, see {@link
   * #getCompareInDatabaseConflict()}.
   */
  @HopMetadataProperty(
      key = "compare_in_database",
      injectionKeyDescription = "UpdateMeta.Injection.CompareInDatabase",
      injectionKey = "COMPARE_IN_DATABASE")
  private boolean compareInDatabase;

  /**
   * Flag to indicate the use of batch updates, enabled by default but disabled for backward
   * compatibility
   */
  @HopMetadataProperty(
      key = "use_batch",
      injectionKeyDescription = "UpdateMeta.Injection.UseBatchUpdate",
      injectionKey = "BATCH_UPDATE")
  private boolean useBatchUpdate;

  /**
   * In batch mode, how many rows one UPDATE statement carries when the database declares an UPDATE
   * of several rows. A new transform has {@link #DEFAULT_ROWS_PER_STATEMENT}; a transform loaded
   * without the option updates one row per statement.
   */
  @HopMetadataProperty(
      key = "rows_per_statement",
      injectionKeyDescription = "UpdateMeta.Injection.RowsPerStatement",
      injectionKey = "ROWS_PER_STATEMENT")
  private String rowsPerStatement;

  /** database connection */
  @HopMetadataProperty(
      key = "connection",
      injectionKeyDescription = "UpdateMeta.Injection.Connection",
      injectionKey = "CONNECTIONNAME",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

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

  /**
   * @return the value of the skip lookup variable, or null when no variable is set or it is not
   *     defined (the checkbox applies then)
   */
  public Boolean resolveBooleanVariable(String variableName, IVariables variables) {
    if (Utils.isEmpty(variableName)) {
      return null;
    }
    String name = variableName.trim();
    String expression = name.startsWith("${") ? name : "${" + name + "}";
    String value = variables.resolve(expression);
    // Undefined variable: resolve() gives back the expression
    if (Utils.isEmpty(value) || value.equals(expression)) {
      return null;
    }
    return ValueMetaBase.convertStringToBoolean(value.trim());
  }

  public Boolean resolveSkipLookupVariable(IVariables variables) {
    return resolveBooleanVariable(skipLookupVariable, variables);
  }

  /**
   * @return the effective "skip lookup": the variable when it is defined, otherwise the checkbox
   */
  public boolean isSkipLookup(IVariables variables) {
    Boolean fromVariable = resolveSkipLookupVariable(variables);
    return fromVariable != null ? fromVariable : skipLookup;
  }

  public UpdateMeta() {
    super();
    lookupField = new UpdateLookupField();
  }

  @Override
  public void setDefault() {
    skipLookup = false;
    commitSize = "100";
    rowsPerStatement = DEFAULT_ROWS_PER_STATEMENT;

    lookupField.setSchemaName("");
    lookupField.setTableName(BaseMessages.getString(PKG, "UpdateMeta.DefaultTableName"));
  }

  /**
   * "Compare in database" can't tell a key that is not found from a row that is unchanged: both
   * update nothing. Without "skip lookup" the transform would otherwise report a missing key as an
   * error, or flag it in the flag field, so those combinations are refused rather than silently
   * changing what happens to such a row.
   *
   * @return the message key of the conflict, or null when the options can be used together
   */
  public String getCompareInDatabaseConflict(IVariables variables) {
    if (!compareInDatabase || isSkipLookup(variables)) {
      return null;
    }
    if (!errorIgnored) {
      return "UpdateMeta.CheckResult.CompareInDatabaseNeedsIgnoredLookupFailure";
    }
    if (!Utils.isEmpty(ignoreFlagField)) {
      return "UpdateMeta.CheckResult.CompareInDatabaseWithoutFlagField";
    }
    return null;
  }

  @Override
  public void getFields(
      IRowMeta row,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    if (!Utils.isEmpty(ignoreFlagField)) {
      IValueMeta v = new ValueMetaBoolean(ignoreFlagField);
      v.setOrigin(name);

      row.addValueMeta(v);
    }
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
    StringBuilder errorMessage = new StringBuilder();

    DatabaseMeta databaseMeta = null;

    try {
      databaseMeta =
          metadataProvider.getSerializer(DatabaseMeta.class).load(variables.resolve(connection));
    } catch (HopException e) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG, "UpdateMeta.CheckResult.DatabaseMetaError", variables.resolve(connection)),
              transformMeta);
      remarks.add(cr);
    }

    if (databaseMeta != null) {
      try (Database db = new Database(loggingObject, variables, databaseMeta)) {
        db.connect();

        if (!Utils.isEmpty(lookupField.getTableName())) {
          cr =
              new CheckResult(
                  ICheckResult.TYPE_RESULT_OK,
                  BaseMessages.getString(PKG, "UpdateMeta.CheckResult.TableNameOK"),
                  transformMeta);
          remarks.add(cr);

          boolean first = true;
          boolean errorFound = false;

          // Check fields in table
          IRowMeta r =
              db.getTableFieldsMeta(lookupField.getSchemaName(), lookupField.getTableName());
          if (r != null) {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(PKG, "UpdateMeta.CheckResult.TableExists"),
                    transformMeta);
            remarks.add(cr);

            for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
              UpdateKeyField keyItem = lookupField.getLookupKeys().get(i);
              IValueMeta v = r.searchValueMeta(keyItem.getKeyLookup());
              if (v == null) {
                if (first) {
                  first = false;
                  errorMessage
                      .append(
                          BaseMessages.getString(
                              PKG, "UpdateMeta.CheckResult.MissingCompareFieldsInTargetTable"))
                      .append(Const.CR);
                }
                errorFound = true;
                errorMessage.append("\t\t").append(keyItem.getKeyLookup()).append(Const.CR);
              }
            }
            if (errorFound) {
              cr =
                  new CheckResult(
                      ICheckResult.TYPE_RESULT_ERROR, errorMessage.toString(), transformMeta);
            } else {
              cr =
                  new CheckResult(
                      ICheckResult.TYPE_RESULT_OK,
                      BaseMessages.getString(PKG, "UpdateMeta.CheckResult.AllLookupFieldsFound"),
                      transformMeta);
            }
            remarks.add(cr);

            // How about the fields to insert/update in the table?
            first = true;
            errorFound = false;
            errorMessage.setLength(0);

            for (int i = 0; i < lookupField.getUpdateFields().size(); i++) {

              UpdateField fieldItem = lookupField.getUpdateFields().get(i);
              IValueMeta v = r.searchValueMeta(fieldItem.getUpdateLookup());
              if (v == null) {
                if (first) {
                  first = false;
                  errorMessage
                      .append(
                          BaseMessages.getString(
                              PKG, "UpdateMeta.CheckResult.MissingFieldsToUpdateInTargetTable"))
                      .append(Const.CR);
                }
                errorFound = true;
                errorMessage.append("\t\t").append(fieldItem.getUpdateLookup()).append(Const.CR);
              }
            }
            if (errorFound) {
              cr =
                  new CheckResult(
                      ICheckResult.TYPE_RESULT_ERROR, errorMessage.toString(), transformMeta);
            } else {
              cr =
                  new CheckResult(
                      ICheckResult.TYPE_RESULT_OK,
                      BaseMessages.getString(
                          PKG, "UpdateMeta.CheckResult.AllFieldsToUpdateFoundInTargetTable"),
                      transformMeta);
            }
            remarks.add(cr);
          } else {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_ERROR,
                    BaseMessages.getString(PKG, "UpdateMeta.CheckResult.CouldNotReadTableInfo"),
                    transformMeta);
            remarks.add(cr);
          }
        }

        // Look up fields in the input stream <prev>
        if (prev != null && !prev.isEmpty()) {
          cr =
              new CheckResult(
                  ICheckResult.TYPE_RESULT_OK,
                  BaseMessages.getString(
                      PKG, "UpdateMeta.CheckResult.TransformReceivingDatas", prev.size() + ""),
                  transformMeta);
          remarks.add(cr);

          boolean first = true;
          errorMessage.setLength(0);
          boolean errorFound = false;

          for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
            UpdateKeyField keyItem = lookupField.getLookupKeys().get(i);
            IValueMeta v = prev.searchValueMeta(keyItem.getKeyStream());
            if (v == null) {
              if (first) {
                first = false;
                errorMessage
                    .append(
                        BaseMessages.getString(PKG, "UpdateMeta.CheckResult.MissingFieldsInInput"))
                    .append(Const.CR);
              }
              errorFound = true;
              errorMessage.append("\t\t").append(keyItem.getKeyStream()).append(Const.CR);
            }
          }
          for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
            UpdateKeyField keyItem = lookupField.getLookupKeys().get(i);
            if (!StringUtil.isEmpty(keyItem.getKeyStream2())) {
              IValueMeta v = prev.searchValueMeta(keyItem.getKeyStream2());
              if (v == null) {
                if (first) {
                  first = false;
                  errorMessage
                      .append(
                          BaseMessages.getString(
                              PKG, "UpdateMeta.CheckResult.MissingFieldsInInput2"))
                      .append(Const.CR);
                }
                errorFound = true;
                errorMessage.append("\t\t").append(keyItem.getKeyStream2()).append(Const.CR);
              }
            }
          }
          if (errorFound) {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_ERROR, errorMessage.toString(), transformMeta);
          } else {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(PKG, "UpdateMeta.CheckResult.AllFieldsFoundInInput"),
                    transformMeta);
          }
          remarks.add(cr);

          // How about the fields to insert/update the table with?
          first = true;
          errorFound = false;
          errorMessage.setLength(0);

          for (int i = 0; i < lookupField.getUpdateFields().size(); i++) {
            UpdateField fieldItem = lookupField.getUpdateFields().get(i);
            IValueMeta v = prev.searchValueMeta(fieldItem.getUpdateStream());
            if (v == null) {
              if (first) {
                first = false;
                errorMessage
                    .append(
                        BaseMessages.getString(
                            PKG, "UpdateMeta.CheckResult.MissingInputStreamFields"))
                    .append(Const.CR);
              }
              errorFound = true;
              errorMessage.append("\t\t").append(fieldItem.getUpdateStream()).append(Const.CR);
            }
          }
          if (errorFound) {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_ERROR, errorMessage.toString(), transformMeta);
          } else {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(PKG, "UpdateMeta.CheckResult.AllFieldsFoundInInput2"),
                    transformMeta);
          }
          remarks.add(cr);
        } else {
          cr =
              new CheckResult(
                  ICheckResult.TYPE_RESULT_ERROR,
                  BaseMessages.getString(PKG, "UpdateMeta.CheckResult.MissingFieldsInInput3")
                      + Const.CR,
                  transformMeta);
          remarks.add(cr);
        }
      } catch (HopException e) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(PKG, "UpdateMeta.CheckResult.DatabaseErrorOccurred")
                    + e.getMessage(),
                transformMeta);
        remarks.add(cr);
      }
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "UpdateMeta.CheckResult.InvalidConnection"),
              transformMeta);
      remarks.add(cr);
    }

    // Without lookup keys we cannot build the WHERE clause of the UPDATE statement, not even when
    // the lookup is skipped.
    if (lookupField.getLookupKeys().isEmpty()) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "UpdateMeta.CheckResult.MissingKeyFields"),
              transformMeta);
      remarks.add(cr);
    }

    String compareConflict = getCompareInDatabaseConflict(variables);
    if (compareConflict != null) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, compareConflict),
              transformMeta));
    }

    // See if we have input streams leading to this transform!
    if (input.length > 0) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "UpdateMeta.CheckResult.TransformReceivingInfoFromOtherTransforms"),
              transformMeta);
      remarks.add(cr);
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "UpdateMeta.CheckResult.NoInputError"),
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
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {

    SqlStatement retval = null;

    try {
      DatabaseMeta databaseMeta =
          metadataProvider.getSerializer(DatabaseMeta.class).load(variables.resolve(connection));
      // default: nothing to do!
      retval = new SqlStatement(transformMeta.getName(), databaseMeta, null);

      if (databaseMeta != null) {
        if (prev != null && !prev.isEmpty()) {

          String[] keyLookup = null;
          String[] keyStream = null;
          String[] updateLookup = null;
          String[] updateStream = null;

          if (!lookupField.getLookupKeys().isEmpty()) {
            keyLookup = new String[lookupField.getLookupKeys().size()];
            for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
              keyLookup[i] = lookupField.getLookupKeys().get(i).getKeyLookup();
            }
          }

          if (!lookupField.getLookupKeys().isEmpty()) {
            keyStream = new String[lookupField.getLookupKeys().size()];
            for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
              keyStream[i] = lookupField.getLookupKeys().get(i).getKeyStream();
            }
          }

          if (!lookupField.getLookupKeys().isEmpty()) {
            updateLookup = new String[lookupField.getUpdateFields().size()];
            for (int i = 0; i < lookupField.getUpdateFields().size(); i++) {
              updateLookup[i] = lookupField.getUpdateFields().get(i).getUpdateLookup();
            }
          }

          if (!lookupField.getLookupKeys().isEmpty()) {
            updateStream = new String[lookupField.getUpdateFields().size()];
            for (int i = 0; i < lookupField.getUpdateFields().size(); i++) {
              updateStream[i] = lookupField.getUpdateFields().get(i).getUpdateStream();
            }
          }
          // Copy the row
          IRowMeta tableFields =
              RowMetaUtils.getRowMetaForUpdate(
                  prev, keyLookup, keyStream, updateLookup, updateStream);
          if (!Utils.isEmpty(lookupField.getTableName())) {
            String schemaTable =
                databaseMeta.getQuotedSchemaTableCombination(
                    variables, lookupField.getSchemaName(), lookupField.getTableName());

            Database db = new Database(loggingObject, variables, databaseMeta);
            try {
              db.connect();

              if (!Utils.isEmpty(getIgnoreFlagField())) {
                prev.addValueMeta(new ValueMetaBoolean(getIgnoreFlagField()));
              }

              String crTable = db.getDDL(schemaTable, tableFields, null, false, null, true);

              String crIndex = "";
              String[] idxFields = null;

              if (!lookupField.getLookupKeys().isEmpty()) {
                idxFields = new String[lookupField.getLookupKeys().size()];
                for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
                  idxFields[i] = lookupField.getLookupKeys().get(i).getKeyLookup();
                }
              } else {
                retval.setError(
                    BaseMessages.getString(PKG, "UpdateMeta.CheckResult.MissingKeyFields"));
              }

              // Key lookup dimensions...
              if (idxFields != null
                  && idxFields.length > 0
                  && !db.checkIndexExists(schemaTable, idxFields)) {
                String indexname = "idx_" + lookupField.getTableName() + "_lookup";
                crIndex =
                    db.getCreateIndexStatement(
                        schemaTable, indexname, idxFields, false, false, false, true);
              }

              String sql = crTable + crIndex;
              if (sql.isEmpty()) {
                retval.setSql(null);
              } else {
                retval.setSql(sql);
              }
            } catch (HopException e) {
              retval.setError(
                  BaseMessages.getString(PKG, "UpdateMeta.ReturnValue.ErrorOccurred")
                      + e.getMessage());
            }
          } else {
            retval.setError(
                BaseMessages.getString(PKG, "UpdateMeta.ReturnValue.NoTableDefinedOnConnection"));
          }
        } else {
          retval.setError(
              BaseMessages.getString(PKG, "UpdateMeta.ReturnValue.NotReceivingAnyFields"));
        }
      } else {
        retval.setError(BaseMessages.getString(PKG, "UpdateMeta.ReturnValue.NoConnectionDefined"));
      }
    } catch (HopException e) {
      throw new HopTransformException(
          "Unable to get databaseMeta for connection: " + Const.CR + variables.resolve(connection),
          e);
    }
    return retval;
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

    try {
      DatabaseMeta databaseMeta =
          metadataProvider.getSerializer(DatabaseMeta.class).load(variables.resolve(connection));
      if (prev != null) {
        // Lookup: we do a lookup on the natural keys
        for (int i = 0; i < lookupField.getLookupKeys().size(); i++) {
          UpdateKeyField keyFieldItem = lookupField.getLookupKeys().get(i);
          IValueMeta v = prev.searchValueMeta(keyFieldItem.getKeyStream());

          DatabaseImpact ii =
              new DatabaseImpact(
                  DatabaseImpact.TYPE_IMPACT_READ,
                  pipelineMeta.getName(),
                  transformMeta.getName(),
                  databaseMeta.getDatabaseName(),
                  lookupField.getTableName(),
                  keyFieldItem.getKeyLookup(),
                  keyFieldItem.getKeyStream(),
                  v != null ? v.getOrigin() : "?",
                  "",
                  "Type = " + v.toStringMeta());
          impact.add(ii);
        }

        // Update fields : read/write
        for (int i = 0; i < lookupField.getUpdateFields().size(); i++) {
          UpdateField fieldItem = lookupField.getUpdateFields().get(i);
          IValueMeta v = prev.searchValueMeta(fieldItem.getUpdateStream());

          DatabaseImpact ii =
              new DatabaseImpact(
                  DatabaseImpact.TYPE_IMPACT_UPDATE,
                  pipelineMeta.getName(),
                  transformMeta.getName(),
                  databaseMeta.getDatabaseName(),
                  lookupField.getTableName(),
                  fieldItem.getUpdateLookup(),
                  fieldItem.getUpdateStream(),
                  v != null ? v.getOrigin() : "?",
                  "",
                  "Type = " + v.toStringMeta());
          impact.add(ii);
        }
      }
    } catch (HopException e) {
      throw new HopTransformException(
          "Unable to get databaseMeta for connection: " + Const.CR + variables.resolve(connection),
          e);
    }
  }

  @Override
  public IRowMeta getRequiredFields(IVariables variables) throws HopException {

    String realSchemaName = variables.resolve(lookupField.getSchemaName());
    String realTableName = variables.resolve(lookupField.getTableName());
    DatabaseMeta databaseMeta =
        getParentTransformMeta().getParentPipelineMeta().findDatabase(connection, variables);

    if (databaseMeta != null) {
      try (Database db = new Database(loggingObject, variables, databaseMeta)) {
        db.connect();

        if (!Utils.isEmpty(realTableName)) {
          // Check if this table exists...
          if (db.checkTableExists(realSchemaName, realTableName)) {
            return db.getTableFieldsMeta(realSchemaName, realTableName);
          } else {
            throw new HopException(
                BaseMessages.getString(PKG, "UpdateMeta.Exception.TableNotFound"));
          }
        } else {
          throw new HopException(
              BaseMessages.getString(PKG, "UpdateMeta.Exception.TableNotSpecified"));
        }
      } catch (Exception e) {
        throw new HopException(
            BaseMessages.getString(PKG, "UpdateMeta.Exception.ErrorGettingFields"), e);
      }
    } else {
      throw new HopException(
          BaseMessages.getString(PKG, "UpdateMeta.Exception.ConnectionNotDefined"));
    }
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
