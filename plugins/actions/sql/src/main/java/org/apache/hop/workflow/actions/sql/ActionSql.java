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

package org.apache.hop.workflow.actions.sql;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.annotations.ActionTransformType;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.file.IHasFilename;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.LineageRelationalIoEmitter;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.resource.IResourceNaming;
import org.apache.hop.resource.ResourceDefinition;
import org.apache.hop.resource.ResourceEntry;
import org.apache.hop.resource.ResourceEntry.ResourceType;
import org.apache.hop.resource.ResourceReference;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.IAction;

/** This defines an SQL action. */
@Action(
    id = "SQL",
    name = "i18n::ActionSQL.Name",
    description = "i18n::ActionSQL.Description",
    image = "sql.svg",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.Scripting",
    keywords = "i18n::ActionSql.keyword",
    documentationUrl = "/workflow/actions/sql.html",
    actionTransformTypes = {ActionTransformType.RDBMS})
@Getter
@Setter
public class ActionSql extends ActionBase implements Cloneable, IAction {
  private static final Class<?> PKG = ActionSql.class;
  private static final String CONST_ACTION_SQL_NO_SQL_FILE_SPECIFIED =
      "ActionSQL.NoSQLFileSpecified";

  @HopMetadataProperty(
      key = "sql",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_SQL_SELECT)
  private String sql;

  @HopMetadataProperty(
      key = "connection",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  @HopMetadataProperty(key = "useVariableSubstitution")
  private boolean useVariableSubstitution = false;

  @HopMetadataProperty(key = "sqlfromfile")
  private boolean sqlFromFile = false;

  @HopMetadataProperty(key = "sqlfilename")
  private String sqlFilename;

  @HopMetadataProperty(key = "sqlfilename_encoding")
  private String sqlFilenameEncoding;

  @HopMetadataProperty(key = "sendOneStatement")
  private boolean sendOneStatement = false;

  public ActionSql(String n) {
    super(n, "");
    sql = null;
    connection = null;
  }

  public ActionSql() {
    this("");
  }

  @Override
  public Result execute(Result previousResult, int nr) {

    Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.action.sql.from_file", isSqlFromFile());
    attributes.put("hop.action.sql.variable_substitution", isUseVariableSubstitution());
    attributes.put("hop.action.sql.single_statement", isSendOneStatement());
    ExecutionAttributes.merge(this, attributes);
    Result result = previousResult;

    DatabaseMeta databaseMeta = parentWorkflowMeta.findDatabase(connection, getVariables());
    if (databaseMeta != null) {
      FileObject sqlFile = null;
      String executionSql = null;
      try (Database db = new Database(this, this, databaseMeta)) {
        StringBuilder theSql = new StringBuilder();
        db.connect();

        if (sqlFromFile) {
          if (sqlFilename == null) {
            throw new HopDatabaseException(
                BaseMessages.getString(PKG, CONST_ACTION_SQL_NO_SQL_FILE_SPECIFIED));
          }

          try {
            String realfilename = resolve(sqlFilename);
            sqlFile = HopVfs.getFileObject(realfilename);
            if (!sqlFile.exists()) {
              logError(BaseMessages.getString(PKG, "ActionSQL.SQLFileNotExist", realfilename));
              throw new HopDatabaseException(
                  BaseMessages.getString(PKG, "ActionSQL.SQLFileNotExist", realfilename));
            }
            if (isDetailed()) {
              logDetailed(BaseMessages.getString(PKG, "ActionSQL.SQLFileExists", realfilename));
            }

            InputStream inputStream = HopVfs.getInputStream(sqlFile);
            try {
              String encoding = resolve(getSqlFilenameEncoding());
              InputStreamReader inputStreamReader;
              if (Utils.isEmpty(encoding)) {
                inputStreamReader =
                    new InputStreamReader(new BufferedInputStream(inputStream, 500));
              } else {
                inputStreamReader =
                    new InputStreamReader(new BufferedInputStream(inputStream, 500), encoding);
              }
              StringBuilder lineSB = new StringBuilder(256);
              lineSB.setLength(0);

              BufferedReader buff = new BufferedReader(inputStreamReader);
              String sLine = null;
              theSql.append(Const.CR);

              while ((sLine = buff.readLine()) != null) {
                if (Utils.isEmpty(sLine)) {
                  theSql.append(Const.CR);
                } else {
                  theSql.append(Const.CR).append(sLine);
                }
              }
            } finally {
              inputStream.close();
            }
          } catch (Exception e) {
            throw new HopDatabaseException(
                BaseMessages.getString(PKG, "ActionSQL.ErrorRunningSQLfromFile"), e);
          }

        } else {
          theSql.append(sql);
        }
        if (!Utils.isEmpty(theSql)) {
          // let it run
          executionSql = theSql.toString();
          if (useVariableSubstitution) {
            executionSql = resolve(executionSql);
          }
          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "ActionSQL.Log.SQlStatement", executionSql));
          }
          if (sendOneStatement) {
            db.execStatement(executionSql);
          } else {
            db.execStatements(executionSql);
          }
          // Lineage: the sink finds the tables the SQL reads and writes, as for Execute SQL script
          LineageRelationalIoEmitter.emitWorkflowActionRelationalExec(
              getParentWorkflow(), this, databaseMeta, executionSql, true, null);
        }
      } catch (HopDatabaseException je) {
        result.setNrErrors(1);
        logError(BaseMessages.getString(PKG, "ActionSQL.ErrorRunAction", je.getMessage()));
        // Statements before the failing one may have run, and written tables
        LineageRelationalIoEmitter.emitWorkflowActionRelationalExec(
            getParentWorkflow(), this, databaseMeta, executionSql, false, je.getMessage());
      } finally {
        if (sqlFile != null) {
          try {
            sqlFile.close();
          } catch (Exception e) {
            // Ignore errors
          }
        }
      }
    } else {
      result.setNrErrors(1);
      logError(BaseMessages.getString(PKG, "ActionSQL.NoDatabaseConnection"));
    }

    result.setResult(result.getNrErrors() == 0);

    return result;
  }

  @Override
  public boolean isEvaluation() {
    return true;
  }

  @Override
  public boolean isUnconditional() {
    return true;
  }

  @Override
  public List<ResourceReference> getResourceDependencies(
      IVariables variables, WorkflowMeta workflowMeta) {
    List<ResourceReference> references = super.getResourceDependencies(variables, workflowMeta);
    DatabaseMeta databaseMeta = parentWorkflowMeta.findDatabase(connection, getVariables());
    if (databaseMeta != null) {
      ResourceReference reference = new ResourceReference(this);
      reference
          .getEntries()
          .add(new ResourceEntry(databaseMeta.getHostname(), ResourceType.SERVER));
      reference
          .getEntries()
          .add(new ResourceEntry(databaseMeta.getDatabaseName(), ResourceType.DATABASENAME));
      references.add(reference);
    }
    return references;
  }

  /**
   * Packs the SQL file behind {@code sqlFilename} into the export so it travels with the workflow
   * to a remote server (see #9582). The reference is rewritten to the bundled copy, next to the
   * exported workflow in the archive. When the file can't be found the reference is left alone: the
   * action fails at runtime either way.
   */
  @Override
  public String exportResources(
      IVariables variables,
      Map<String, ResourceDefinition> definitions,
      IResourceNaming namingInterface,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    try {
      if (!sqlFromFile || Utils.isEmpty(sqlFilename)) {
        return null;
      }
      String filename = variables.resolve(sqlFilename);
      FileObject fileObject = HopVfs.getFileObject(filename);
      if (!fileObject.exists()) {
        return null;
      }
      // Bundle the file under a plain, unique name in the archive: a ${DATA_PATH_n} style name
      // from FileNamingType.DATA_FILE points at a folder mapping, which is not where the archive
      // keeps the file.
      //
      String bundledName =
          namingInterface.nameResource(
              fileObject.getName().getBaseName(),
              fileObject.getParent().getURL().toString(),
              "sql",
              IResourceNaming.FileNamingType.PIPELINE);
      if (definitions.get(bundledName) == null) {
        String encoding = variables.resolve(Const.NVL(sqlFilenameEncoding, ""));
        ResourceDefinition definition =
            new ResourceDefinition(
                bundledName,
                HopVfs.getTextFileContent(
                    filename,
                    Utils.isEmpty(encoding) ? StandardCharsets.UTF_8 : Charset.forName(encoding)));
        definition.setOrigin(filename);
        definitions.put(bundledName, definition);
      }
      sqlFilename = "${" + Const.INTERNAL_VARIABLE_ENTRY_CURRENT_FOLDER + "}/" + bundledName;
      return null;
    } catch (Exception e) {
      throw new HopException("Error exporting SQL file '" + sqlFilename + "'", e);
    }
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      WorkflowMeta workflowMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    // The statement is either typed in or read from a file. Only the source in use has to be set.
    if (sqlFromFile) {
      if (StringUtils.isBlank(sqlFilename)) {
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(PKG, CONST_ACTION_SQL_NO_SQL_FILE_SPECIFIED),
                this));
      }
      return;
    }
    if (StringUtils.isBlank(sql)) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "ActionSQL.NoSQLSpecified"),
              this));
    }
  }

  @Override
  public String[] getReferencedObjectDescriptions() {
    if (!sqlFromFile) {
      return null;
    }
    return new String[] {
      BaseMessages.getString(PKG, "ActionSQL.ReferencedObject.Description"),
    };
  }

  @Override
  public boolean[] isReferencedObjectEnabled() {
    if (!sqlFromFile) {
      return null;
    }
    return new boolean[] {!Utils.isEmpty(sqlFilename)};
  }

  @Override
  public IHasFilename loadReferencedObject(
      int index, IHopMetadataProvider metadataProvider, IVariables variables) throws HopException {
    if (index != 0 || !sqlFromFile || Utils.isEmpty(sqlFilename)) {
      throw new HopException(BaseMessages.getString(PKG, CONST_ACTION_SQL_NO_SQL_FILE_SPECIFIED));
    }
    return () -> sqlFilename;
  }
}
