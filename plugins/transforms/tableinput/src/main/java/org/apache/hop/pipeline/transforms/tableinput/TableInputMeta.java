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

package org.apache.hop.pipeline.transforms.tableinput;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.ActionTransformType;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.datacatalog.IDeclaresDatasetFields;
import org.apache.hop.datacatalog.IDeclaresDatasetFields.DeclaredFields;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.RelationalIoOperation;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.validation.ReferencedDatabaseConnectionChecker;
import org.apache.hop.pipeline.DatabaseImpact;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.TransformIOMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.apache.hop.pipeline.transform.stream.IStream.StreamType;
import org.apache.hop.pipeline.transform.stream.Stream;
import org.apache.hop.pipeline.transform.stream.StreamIcon;
import org.apache.hop.resource.IResourceNaming;
import org.apache.hop.resource.ResourceDefinition;
import org.apache.hop.staticschema.util.SchemaDefinitionCheck;
import org.apache.hop.staticschema.util.SchemaDefinitionUtil;

@Transform(
    id = "TableInput",
    image = "tableinput.svg",
    name = "i18n::TableInput.Name",
    description = "i18n::TableInput.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Input",
    documentationUrl = "/pipeline/transforms/tableinput.html",
    keywords = "i18n::TableInputMeta.keyword",
    actionTransformTypes = {ActionTransformType.INPUT, ActionTransformType.RDBMS})
@Getter
@Setter
public class TableInputMeta extends BaseTransformMeta<TableInput, TableInputData>
    implements IDeclaresLineage, IDeclaresDatasetFields {
  private static final String CONST_TABLE_INPUT_EXCEPTION_SPECIFY_FIELDS_EMPTY =
      "TableInput.Exception.SpecifyFieldsEmpty";

  private static final Class<?> PKG = TableInputMeta.class;

  @HopMetadataProperty(
      key = "sql",
      injectionKey = "SQL",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_SQL_SELECT)
  private String sql;

  @HopMetadataProperty(key = "limit", injectionKey = "LIMIT")
  private String rowLimit;

  /** Should I execute once per row? */
  @HopMetadataProperty(key = "execute_each_row", injectionKey = "EXECUTE_FOR_EACH_ROW")
  private boolean executeEachInputRow;

  @HopMetadataProperty(key = "variables_active", injectionKey = "REPLACE_VARIABLES")
  private boolean variableReplacementActive;

  @HopMetadataProperty(
      key = "connection",
      injectionKey = "CONNECTIONNAME",
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  @HopMetadataProperty private String lookup;

  /**
   * When set, SQL is loaded from this file (VFS path, supports variables). SQL editor is read-only.
   */
  @HopMetadataProperty(key = "sql_from_file", injectionKey = "SQL_FROM_FILE")
  private String sqlFromFile;

  /**
   * When true, {@code {fieldName}} in SQL is bound as a prepared-statement parameter. Defaults to
   * false for existing metadata (HopMetadataProperty default). New transforms enable this in the
   * constructor.
   */
  @HopMetadataProperty(
      key = "use_named_parameters",
      injectionKey = "USE_NAMED_PARAMETERS",
      injectionKeyDescription = "TableInputMeta.Injection.UseNamedParameters")
  private boolean useNamedParameters;

  /** When true, output fields come from {@link #fields} instead of the database query metadata. */
  @HopMetadataProperty(
      key = "specify_fields",
      injectionKey = "SPECIFY_FIELDS",
      injectionKeyDescription = "TableInputMeta.Injection.SpecifyFields")
  private boolean specifyFields;

  /**
   * When true (and {@link #specifyFields} is true), the query result metadata is compared with
   * {@link #fields} and the transform fails on missing columns or type mismatches.
   */
  @HopMetadataProperty(
      key = "validate_specified_fields",
      injectionKey = "VALIDATE_SPECIFIED_FIELDS",
      injectionKeyDescription = "TableInputMeta.Injection.ValidateSpecifiedFields")
  private boolean validateSpecifiedFields;

  /**
   * The schema definition the specified fields come from. When set (and {@link #specifyFields} is
   * true), its fields are used instead of {@link #fields}, and the transform's check compares them
   * with the columns the query returns.
   */
  @HopMetadataProperty(
      key = "schema_definition",
      injectionKey = "SCHEMA_DEFINITION",
      injectionKeyDescription = "TableInputMeta.Injection.SchemaDefinition",
      hopMetadataPropertyType = HopMetadataPropertyType.STATIC_SCHEMA_DEFINITION)
  private String schemaDefinition;

  /**
   * JDBC partition column used for a parallel (partitioned) read. When set together with {@link
   * #jdbcLowerBound}, {@link #jdbcUpperBound} and {@link #jdbcNumPartitions}, the query is sliced
   * into disjoint ranges of this column. The classic Hop engine reads one slice per transform copy,
   * the native Spark engine reads one slice per Spark task via spark.read.jdbc. Empty (default) =
   * one single full read, current behavior.
   */
  @HopMetadataProperty(key = "jdbc_partition_column")
  private String jdbcPartitionColumn;

  /** Inclusive lower bound of the partition column range. Variable-resolvable. */
  @HopMetadataProperty(key = "jdbc_lower_bound")
  private String jdbcLowerBound;

  /** Exclusive upper bound of the partition column range. Variable-resolvable. */
  @HopMetadataProperty(key = "jdbc_upper_bound")
  private String jdbcUpperBound;

  /**
   * Number of parallel reads (slices). On the classic engine this should match the transform copy
   * count; on the native Spark engine it becomes spark.read.jdbc numPartitions. Empty or 0
   * (default) = one single full read, current behavior.
   */
  @HopMetadataProperty(key = "jdbc_num_partitions")
  private String jdbcNumPartitions;

  @HopMetadataProperty(
      key = "field",
      groupKey = "fields",
      injectionGroupKey = "OUTPUT_FIELDS",
      injectionGroupDescription = "TableInputMeta.Injection.OutputFields",
      injectionKeyDescription = "TableInputMeta.Injection.OutputField")
  private List<TableInputField> fields;

  public TableInputMeta() {
    super();
    this.fields = new ArrayList<>();
    this.useNamedParameters = true;
  }

  @Override
  public boolean canStartWithoutInput() {
    return true;
  }

  @Override
  public void setDefault() {
    sql = "SELECT <values> FROM <table name> WHERE <conditions>";
    rowLimit = "0";
  }

  @Override
  public void getFields(
      IRowMeta row,
      String origin,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {

    IRowMeta incomingParameters = row.clone();
    row.clear();

    if (specifyFields) {
      addSpecifiedFields(row, origin, variables, metadataProvider);
      return;
    }

    variables = asFirstCopy(variables);

    boolean param = false;

    DatabaseMeta databaseMeta = null;

    try {
      databaseMeta =
          metadataProvider.getSerializer(DatabaseMeta.class).load(variables.resolve(connection));
    } catch (HopException e) {
      throw new HopTransformException(
          "Unable to get databaseMeta for connection: " + Const.CR + variables.resolve(connection),
          e);
    }

    // The connection name can be a variable which isn't set at design time.  Without a connection
    // we can't determine any fields, so report it instead of failing with an NPE further down.
    //
    if (databaseMeta == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "TableInputMeta.Exception.ConnectionNotFound", variables.resolve(connection)));
    }

    Database db = new Database(loggingObject, variables, databaseMeta);
    super.databases = new Database[] {db}; // keep track of it for canceling purposes...

    // First try without connecting to the database... (can be S L O W)
    String effectiveSql;
    try {
      effectiveSql = getEffectiveSql(variables);
    } catch (HopException e) {
      throw new HopTransformException(e.getMessage(), e);
    }
    String sNewSql = effectiveSql;
    if (isVariableReplacementActive()) {
      sNewSql = db.resolve(effectiveSql);
      if (variables != null) {
        sNewSql = variables.resolve(sNewSql);
      }
    }

    String jdbcSql = sNewSql;
    if (useNamedParameters) {
      try {
        jdbcSql = TableInputSql.parse(sNewSql).getJdbcSql();
      } catch (HopException e) {
        throw new HopTransformException(e.getMessage(), e);
      }
    }

    IRowMeta add = null;
    try {
      add = db.getQueryFields(jdbcSql, param);
    } catch (HopDatabaseException dbe) {
      throw new HopTransformException(
          "Unable to get queryfields for SQL: " + Const.CR + jdbcSql, dbe);
    }

    if (add != null) {
      for (int i = 0; i < add.size(); i++) {
        IValueMeta v = add.getValueMeta(i);
        v.setOrigin(origin);
      }
      row.addRowMeta(add);
    } else {
      try {
        db.connect();

        IRowMeta paramRowMeta = null;
        Object[] paramData = null;

        IRowMeta incoming = parameterRowMeta(info, incomingParameters);
        if (incoming != null && !incoming.isEmpty()) {
          param = true;
          paramRowMeta = incoming;
          paramData = RowDataUtil.allocateRowData(paramRowMeta.size());
        }

        add = db.getQueryFields(jdbcSql, param, paramRowMeta, paramData);

        if (add == null) {
          return;
        }
        for (int i = 0; i < add.size(); i++) {
          IValueMeta v = add.getValueMeta(i);
          v.setOrigin(origin);
        }
        row.addRowMeta(add);
      } catch (HopException ke) {
        throw new HopTransformException(
            "Unable to get queryfields for SQL: " + Const.CR + jdbcSql, ke);
      } finally {
        db.disconnect();
      }
    }
  }

  /**
   * The variables to look up the fields with. Only a running copy knows its copy number and
   * partition, and the fields of all copies are the same: without them, those of the first copy.
   */
  private IVariables asFirstCopy(IVariables variables) {
    if (variables == null
        || !Utils.isEmpty(variables.getVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR))) {
      return variables;
    }
    String partitionId = "0";
    if (parentTransformMeta != null
        && parentTransformMeta.isPartitioned()
        && parentTransformMeta.getTransformPartitioningMeta().getPartitionSchema() != null) {
      List<String> ids =
          parentTransformMeta
              .getTransformPartitioningMeta()
              .getPartitionSchema()
              .calculatePartitionIds(variables);
      if (!Utils.isEmpty(ids)) {
        partitionId = ids.get(0);
      }
    }
    return asCopy(variables, "0", "000", partitionId);
  }

  private static IVariables asCopy(
      IVariables variables, String copyNr, String partitionNr, String partitionId) {
    IVariables copy = new Variables();
    copy.copyFrom(variables);
    copy.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_COPYNR, copyNr);
    copy.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_NR, partitionNr);
    copy.setVariable(Const.INTERNAL_VARIABLE_TRANSFORM_PARTITION_ID, partitionId);
    return copy;
  }

  /**
   * One reader per JDBC partition, or one per copy when the query or the connection differs per
   * copy: {@code WHERE MOD(id, 4) = ${Internal.Transform.CopyNr}}. The same query in every copy
   * reads the table again in each of them, which a distributed engine does once.
   */
  @Override
  public int getSourceReaders(IVariables variables, int copies) throws HopException {
    if (TableInputPartitioning.isPartitioningConfigured(this, variables)) {
      // A row limit counts over the whole result, which takes one reader
      boolean limited = Const.toIntExpanded(variables.resolve(rowLimit), 0) > 0;
      return limited ? 1 : TableInputPartitioning.resolveNumPartitions(this, variables);
    }
    return copies > 1 && differsPerCopy(variables) ? copies : 1;
  }

  private boolean differsPerCopy(IVariables variables) throws HopException {
    IVariables one = asCopy(variables, "0", "000", "a");
    IVariables other = asCopy(variables, "1", "001", "b");
    String query = variableReplacementActive ? getEffectiveSql(variables) : null;
    return !Objects.equals(one.resolve(query), other.resolve(query))
        || !Objects.equals(one.resolve(connection), other.resolve(connection));
  }

  /**
   * Returns the SQL to execute: either from the inline editor or loaded from the file specified by
   * sqlFromFile (using VFS). Variables are resolved in the file path.
   */
  public String getEffectiveSql(IVariables variables) throws HopException {
    if (!Utils.isEmpty(sqlFromFile)) {
      String path = variables.resolve(sqlFromFile);
      try {
        return HopVfs.getTextFileContent(path, StandardCharsets.UTF_8);
      } catch (HopFileException e) {
        throw new HopException(
            BaseMessages.getString(PKG, "TableInputMeta.Exception.CouldNotLoadSqlFromFile", path),
            e);
      }
    }
    return sql;
  }

  /**
   * Packs the SQL file behind {@code sqlFromFile} into the export so it travels with the pipeline
   * to a remote server (see #9582). The reference is rewritten to the bundled copy, next to the
   * exported pipeline in the archive. When the file can't be found the reference is left alone: the
   * pipeline fails at runtime either way.
   */
  @Override
  public String exportResources(
      IVariables variables,
      Map<String, ResourceDefinition> definitions,
      IResourceNaming iResourceNaming,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    try {
      if (Utils.isEmpty(sqlFromFile)) {
        return null;
      }
      String filename = variables.resolve(sqlFromFile);
      FileObject fileObject = HopVfs.getFileObject(filename);
      if (!fileObject.exists()) {
        return null;
      }
      // Bundle the file under a plain, unique name in the archive: a ${DATA_PATH_n} style name
      // from FileNamingType.DATA_FILE points at a folder mapping, which is not where the archive
      // keeps the file.
      //
      String bundledName =
          iResourceNaming.nameResource(
              fileObject.getName().getBaseName(),
              fileObject.getParent().getURL().toString(),
              "sql",
              IResourceNaming.FileNamingType.PIPELINE);
      if (definitions.get(bundledName) == null) {
        ResourceDefinition definition =
            new ResourceDefinition(bundledName, getEffectiveSql(variables));
        definition.setOrigin(filename);
        definitions.put(bundledName, definition);
      }
      sqlFromFile = "${" + Const.INTERNAL_VARIABLE_ENTRY_CURRENT_FOLDER + "}/" + bundledName;
      return null;
    } catch (Exception e) {
      throw new HopException("Error exporting SQL file '" + sqlFromFile + "'", e);
    }
  }

  /** The query this transform runs, as a run resolves it; none when it can't be read. */
  @Override
  public List<IDeclaresLineage.Declaration> declaredLineage(
      IVariables variables, IRowMeta inputRowMeta) {
    String query = resolvedQuery(variables);
    if (query == null) {
      return List.of();
    }
    return List.of(
        new IDeclaresLineage.DeclaredSql(
            RelationalIoOperation.READ, variables.resolve(connection), query));
  }

  /** The query as a run resolves it, or null when it can't be read. */
  private String resolvedQuery(IVariables variables) {
    try {
      String query = getEffectiveSql(variables);
      return variableReplacementActive ? variables.resolve(query) : query;
    } catch (HopException e) {
      return null;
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

    String effectiveSql = null;
    try {
      effectiveSql = getEffectiveSql(variables);
    } catch (HopException e) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              "Could not get SQL: " + e.getMessage(),
              transformMeta);
      remarks.add(cr);
    }

    DatabaseMeta databaseMeta = null;

    String resolvedConnection = variables.resolve(connection);
    // An unset connection is null, the field default on a new transform. Loading it would only
    // raise "you need to specify the name...", and the remark that came out of that said the same
    // thing as the pipeline check (ReferencedDatabaseConnectionChecker, CONNECTION_NOT_ASSIGNED)
    // without carrying its code, so it could not be suppressed or baselined. Leave the unset
    // connection to that check.
    if (!Utils.isEmpty(resolvedConnection)) {
      try {
        databaseMeta = metadataProvider.getSerializer(DatabaseMeta.class).load(resolvedConnection);
      } catch (HopException e) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(
                    PKG, "TableInputMeta.CheckResult.DatabaseMetaError", resolvedConnection),
                transformMeta);
        remarks.add(cr);
      }
    }

    if (databaseMeta != null) {
      cr = new CheckResult(ICheckResult.TYPE_RESULT_OK, "Connection exists", transformMeta);
      remarks.add(cr);

      Database db = new Database(loggingObject, variables, databaseMeta);
      super.databases = new Database[] {db}; // keep track of it for canceling purposes...

      try {
        db.connect();
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_OK, "Connection to database OK", transformMeta);
        remarks.add(cr);

        if (effectiveSql != null) {
          if (!Utils.isEmpty(effectiveSql)) {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK, "SQL statement is entered", transformMeta);
            remarks.add(cr);
          } else {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_ERROR, "SQL statement is missing.", transformMeta);
            remarks.add(cr);
          }
        }

        if (specifyFields && usesSchemaDefinition()) {
          checkSchemaDefinition(
              remarks, transformMeta, db, effectiveSql, variables, metadataProvider);
        } else if (specifyFields) {
          if (Utils.isEmpty(fields) || fields.stream().allMatch(f -> Utils.isEmpty(f.getName()))) {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_ERROR,
                    BaseMessages.getString(PKG, CONST_TABLE_INPUT_EXCEPTION_SPECIFY_FIELDS_EMPTY),
                    transformMeta);
            remarks.add(cr);
          } else {
            cr =
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(PKG, "TableInputMeta.CheckResult.SpecifiedFieldsOk"),
                    transformMeta);
            remarks.add(cr);
          }
        }
      } catch (HopException e) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                "An error occurred: " + e.getMessage(),
                transformMeta);
        remarks.add(cr);
      } finally {
        db.close();
      }
    } else if (!Utils.isEmpty(resolvedConnection)
        && StringUtil.containsVariableToken(resolvedConnection)) {
      // A connection that is not set, or not in the project, is reported by the pipeline check
      // (ReferencedDatabaseConnectionChecker) for every transform, so reporting it here too would
      // tell the user the same thing twice. The one case that check leaves alone is a name that
      // still holds a variable after resolving: it cannot decide such a name at design time. This
      // transform can, because it tried to load the connection with the variables this check ran
      // with and got nothing back.
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              ReferencedDatabaseConnectionChecker.ERROR_NOT_RESOLVED,
              BaseMessages.getString(
                  PKG, "TableInputMeta.CheckResult.ConnectionNotResolved", resolvedConnection),
              transformMeta);
      remarks.add(cr);
    }

    IStream infoStream = getTransformIOMeta().getInfoStreams().get(0);
    IRowMeta parameterFields = parameterRowMeta(new IRowMeta[] {info}, prev);
    boolean hasIncoming = (input != null && input.length > 0) || (prev != null && !prev.isEmpty());

    if (!Utils.isEmpty(infoStream.getTransformName())) {
      boolean found = false;
      if (input != null) {
        for (String s : input) {
          if (infoStream.getTransformName().equalsIgnoreCase(s)) {
            found = true;
          }
        }
      }
      if (found) {
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_OK,
                "Previous transform to read info from ["
                    + infoStream.getTransformName()
                    + "] is found.",
                transformMeta));
      } else if (!hasIncoming) {
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                "Previous transform to read info from ["
                    + infoStream.getTransformName()
                    + "] is not found.",
                transformMeta));
      }
    }

    String sqlForParams = (effectiveSql != null) ? effectiveSql : "";
    if (isVariableReplacementActive() && variables != null) {
      sqlForParams = variables.resolve(sqlForParams);
    }

    if (parameterFields != null && !parameterFields.isEmpty()) {
      checkSqlParameters(remarks, transformMeta, parameterFields, sqlForParams);
    } else if (effectiveSql != null && useNamedParameters) {
      try {
        TableInputSql.Parsed parsedSql = TableInputSql.parse(sqlForParams);
        if (parsedSql.hasNamedParameters()) {
          remarks.add(
              new CheckResult(
                  ICheckResult.TYPE_RESULT_ERROR,
                  BaseMessages.getString(
                      PKG, "TableInputMeta.CheckResult.NamedParametersNeedIncoming"),
                  transformMeta));
        }
      } catch (HopException e) {
        remarks.add(new CheckResult(ICheckResult.TYPE_RESULT_ERROR, e.getMessage(), transformMeta));
      }
    }

    if (hasIncoming) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "TableInputMeta.CheckResult.ReadsIncomingHops"),
              transformMeta));
    } else {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "TableInputMeta.CheckResult.NoInputExpected"),
              transformMeta));
    }
  }

  /**
   * Parameter-row layout from incoming hops. The optional info stream (when {@code lookup} is set)
   * is preferred so named informational hops keep working; otherwise previous hops are used.
   */
  IRowMeta parameterRowMeta(IRowMeta[] info, IRowMeta prev) {
    if (info != null && info.length > 0 && info[0] != null && !info[0].isEmpty()) {
      return info[0];
    }
    if (prev != null && !prev.isEmpty()) {
      return prev;
    }
    return null;
  }

  /**
   * @param transforms optionally search the info transform in a list of transforms
   */
  @Override
  public void searchInfoAndTargetTransforms(List<TransformMeta> transforms) {
    List<IStream> infoStreams = getTransformIOMeta().getInfoStreams();
    for (IStream stream : infoStreams) {
      stream.setTransformMeta(TransformMeta.findTransform(transforms, stream.getSubject()));
    }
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
      String effectiveSql = getEffectiveSql(variables);

      // Find the lookup fields.
      IRowMeta out = new RowMeta();

      getFields(
          out, transformMeta.getName(), new IRowMeta[] {info}, null, variables, metadataProvider);

      if (out != null) {
        for (int i = 0; i < out.size(); i++) {
          IValueMeta outvalue = out.getValueMeta(i);
          DatabaseImpact ii =
              new DatabaseImpact(
                  DatabaseImpact.TYPE_IMPACT_READ,
                  pipelineMeta.getName(),
                  transformMeta.getName(),
                  databaseMeta.getDatabaseName(),
                  "",
                  outvalue.getName(),
                  outvalue.getName(),
                  transformMeta.getName(),
                  effectiveSql,
                  "read from one or more database tables via SQL statement");
          impact.add(ii);
        }
      }
    } catch (HopException e) {
      throw new HopTransformException(
          "Unable to get databaseMeta for connection: " + Const.CR + variables.resolve(connection),
          e);
    }
  }

  /**
   * Returns the Input/Output metadata for this transform. The generator transform only produces
   * output, does not accept input!
   */
  @Override
  public ITransformIOMeta getTransformIOMeta() {
    ITransformIOMeta ioMeta = super.getTransformIOMeta(false);
    if (ioMeta == null) {

      ioMeta = new TransformIOMeta(true, true, false, false, false, false);

      IStream stream =
          new Stream(
              StreamType.INFO,
              null,
              BaseMessages.getString(PKG, "TableInputMeta.InfoStream.Description"),
              StreamIcon.INFO,
              lookup);
      ioMeta.addStream(stream);
      setTransformIOMeta(ioMeta);
    }

    return ioMeta;
  }

  /**
   * Build output row metadata from the specified field list. Used when {@link #specifyFields} is
   * enabled.
   */
  public IRowMeta createSpecifiedRowMeta(String origin, IVariables variables)
      throws HopTransformException {
    return createSpecifiedRowMeta(origin, variables, null);
  }

  /**
   * Build output row metadata from the schema definition, or from the specified field list when
   * there is no schema definition. Used when {@link #specifyFields} is enabled.
   *
   * @param metadataProvider to load the schema definition from
   */
  public IRowMeta createSpecifiedRowMeta(
      String origin, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    IRowMeta specified = new RowMeta();
    addSpecifiedFields(specified, origin, variables, metadataProvider);
    return specified;
  }

  /** True when the specified fields come from a schema definition. */
  public boolean usesSchemaDefinition() {
    return !Utils.isEmpty(schemaDefinition);
  }

  /**
   * With "Specify output fields": the fields of the schema definition, for the check of the table
   * the query reads against a data catalog. Only a {@code SELECT * FROM} query is compared, see
   * {@link SchemaDefinitionUtil#declaredFieldsForQuery}.
   */
  @Override
  public DeclaredFields declaredFields(PipelineMeta pipelineMeta, IVariables variables) {
    if (!specifyFields || !usesSchemaDefinition()) {
      return null;
    }
    return SchemaDefinitionUtil.declaredFieldsForQuery(
        pipelineMeta.getMetadataProvider(),
        variables.resolve(schemaDefinition),
        resolvedQuery(variables));
  }

  /** The fields of the schema definition, without an origin. */
  private IRowMeta schemaDefinitionFields(
      IVariables variables, IHopMetadataProvider metadataProvider) throws HopTransformException {
    String definitionName = variables.resolve(schemaDefinition);
    if (metadataProvider == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "TableInputMeta.Exception.SchemaDefinitionNotLoaded", definitionName));
    }
    try {
      IRowMeta declared =
          new SchemaDefinitionUtil()
              .loadSchemaDefinition(metadataProvider, definitionName)
              .getRowMeta();
      if (declared.isEmpty()) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, "TableInputMeta.Exception.SchemaDefinitionEmpty", definitionName));
      }
      return declared;
    } catch (HopPluginException e) {
      throw new HopTransformException(e.getMessage(), e);
    }
  }

  /**
   * Compares the schema definition with the columns the query returns: a missing column or a
   * changed type is an error, a column the definition doesn't declare a warning.
   */
  private void checkSchemaDefinition(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      Database db,
      String effectiveSql,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    String definitionName = variables.resolve(schemaDefinition);
    IRowMeta declared;
    try {
      declared = schemaDefinitionFields(variables, metadataProvider);
    } catch (HopTransformException e) {
      remarks.add(new CheckResult(ICheckResult.TYPE_RESULT_ERROR, e.getMessage(), transformMeta));
      return;
    }
    if (Utils.isEmpty(effectiveSql)) {
      return; // reported as a missing SQL statement
    }
    IRowMeta queryFields;
    String sqlToRun = effectiveSql;
    HopException failure = null;
    try {
      if (isVariableReplacementActive()) {
        sqlToRun = variables.resolve(db.resolve(sqlToRun));
      }
      if (useNamedParameters) {
        sqlToRun = TableInputSql.parse(sqlToRun).getJdbcSql();
      }
      queryFields = db.getQueryFields(sqlToRun, false);
    } catch (HopException e) {
      queryFields = null;
      failure = e;
    }
    if (queryFields == null) {
      if (hasParameters(sqlToRun)) {
        // A query with parameters can't always be described without its parameter values
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_WARNING,
                BaseMessages.getString(
                    PKG, "TableInputMeta.CheckResult.SchemaDefinitionNotCompared", definitionName),
                transformMeta));
      } else {
        // Without parameters the query should prepare: a dropped column or table ends up here
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(
                    PKG,
                    "TableInputMeta.CheckResult.SchemaDefinitionQueryFailed",
                    definitionName,
                    failure == null
                        ? ""
                        : Const.NVL(failure.getMessage(), failure.getClass().getSimpleName())
                            .trim()),
                transformMeta));
      }
      return;
    }
    SchemaDefinitionCheck.addRemarks(
        remarks,
        transformMeta,
        definitionName,
        BaseMessages.getString(PKG, "TableInputMeta.CheckResult.TheQuery"),
        declared,
        queryFields);
  }

  /**
   * Whether the query gets parameter values when it runs: from rows (execute for each row, an info
   * transform), or through markers in the SQL. Named parameters are markers once the SQL is parsed.
   */
  private boolean hasParameters(String jdbcSql) {
    return executeEachInputRow
        || !Utils.isEmpty(lookup)
        || (jdbcSql != null && TableInputSql.countPositionalPlaceholders(jdbcSql) > 0);
  }

  /**
   * Map specified output fields onto JDBC result columns by name.
   *
   * @param jdbcMeta metadata returned by the query
   * @param specifiedMeta metadata from {@link #createSpecifiedRowMeta}
   * @param validateTypes when true, Hop types must match; when false, values are converted later
   * @return jdbc index for each specified field
   */
  public int[] createSpecifiedMapping(
      IRowMeta jdbcMeta, IRowMeta specifiedMeta, boolean validateTypes) throws HopException {
    return createSpecifiedMapping(jdbcMeta, specifiedMeta, validateTypes, null);
  }

  /**
   * Map specified output fields onto JDBC result columns by name.
   *
   * @param jdbcMeta metadata returned by the query
   * @param specifiedMeta metadata from {@link #createSpecifiedRowMeta}
   * @param validateTypes when true, Hop types must match; when false, values are converted later
   * @param schemaDefinitionName the schema definition the specified fields come from, named in the
   *     errors, or null for the field list of the transform
   * @return jdbc index for each specified field
   */
  public int[] createSpecifiedMapping(
      IRowMeta jdbcMeta, IRowMeta specifiedMeta, boolean validateTypes, String schemaDefinitionName)
      throws HopException {
    boolean fromDefinition = !Utils.isEmpty(schemaDefinitionName);
    if (jdbcMeta == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "TableInput.Exception.SpecifiedFieldMissing", ""));
    }
    int[] mapping = new int[specifiedMeta.size()];
    for (int i = 0; i < specifiedMeta.size(); i++) {
      IValueMeta specified = specifiedMeta.getValueMeta(i);
      int index = jdbcMeta.indexOfValue(specified.getName());
      if (index < 0) {
        throw new HopException(
            fromDefinition
                ? BaseMessages.getString(
                    PKG,
                    "TableInput.Exception.SchemaDefinitionFieldMissing",
                    specified.getName(),
                    schemaDefinitionName)
                : BaseMessages.getString(
                    PKG, "TableInput.Exception.SpecifiedFieldMissing", specified.getName()));
      }
      mapping[i] = index;
      if (validateTypes) {
        IValueMeta jdbc = jdbcMeta.getValueMeta(index);
        if (jdbc.getType() != specified.getType()) {
          throw new HopException(
              fromDefinition
                  ? BaseMessages.getString(
                      PKG,
                      "TableInput.Exception.SchemaDefinitionFieldTypeMismatch",
                      specified.getName(),
                      schemaDefinitionName,
                      specified.getTypeDesc(),
                      jdbc.getTypeDesc())
                  : BaseMessages.getString(
                      PKG,
                      "TableInput.Exception.SpecifiedFieldTypeMismatch",
                      specified.getName(),
                      specified.getTypeDesc(),
                      jdbc.getTypeDesc()));
        }
      }
    }
    return mapping;
  }

  private void addSpecifiedFields(
      IRowMeta row, String origin, IVariables variables, IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    if (usesSchemaDefinition()) {
      for (IValueMeta valueMeta :
          schemaDefinitionFields(variables, metadataProvider).getValueMetaList()) {
        valueMeta.setOrigin(origin);
        row.addValueMeta(valueMeta);
      }
      return;
    }
    if (Utils.isEmpty(fields)) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, CONST_TABLE_INPUT_EXCEPTION_SPECIFY_FIELDS_EMPTY));
    }
    boolean added = false;
    try {
      for (TableInputField field : fields) {
        if (field == null || Utils.isEmpty(field.getName())) {
          continue;
        }
        IValueMeta valueMeta = field.toValueMeta(origin, variables);
        row.addValueMeta(valueMeta);
        added = true;
      }
    } catch (HopPluginException e) {
      throw new HopTransformException(e.getMessage(), e);
    }
    if (!added) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, CONST_TABLE_INPUT_EXCEPTION_SPECIFY_FIELDS_EMPTY));
    }
  }

  private void checkSqlParameters(
      List<ICheckResult> remarks, TransformMeta transformMeta, IRowMeta info, String sqlForParams) {
    if (useNamedParameters) {
      try {
        TableInputSql.Parsed parsedSql = TableInputSql.parse(sqlForParams);
        if (parsedSql.hasNamedParameters()) {
          List<String> missing = new ArrayList<>();
          for (String name : parsedSql.getNamedParameters()) {
            if (info.indexOfValue(name) < 0 && !missing.contains(name)) {
              missing.add(name);
            }
          }
          if (missing.isEmpty()) {
            remarks.add(
                new CheckResult(
                    ICheckResult.TYPE_RESULT_OK,
                    BaseMessages.getString(
                        PKG,
                        "TableInputMeta.CheckResult.NamedParametersOk",
                        Integer.toString(parsedSql.getNamedParameters().size())),
                    transformMeta));
          } else {
            remarks.add(
                new CheckResult(
                    ICheckResult.TYPE_RESULT_ERROR,
                    BaseMessages.getString(
                        PKG,
                        "TableInputMeta.CheckResult.NamedParametersMissing",
                        String.join(", ", missing)),
                    transformMeta));
          }
          return;
        }
        checkPositionalParameters(
            remarks, transformMeta, info, parsedSql.getPositionalParameterCount());
      } catch (HopException e) {
        remarks.add(new CheckResult(ICheckResult.TYPE_RESULT_ERROR, e.getMessage(), transformMeta));
      }
      return;
    }

    int count = 0;
    for (int i = 0; i < sqlForParams.length(); i++) {
      char c = sqlForParams.charAt(i);
      if (c == '\'') {
        do {
          i++;
          if (i >= sqlForParams.length()) {
            break;
          }
          c = sqlForParams.charAt(i);
        } while (c != '\'');
      }
      if (c == '?') {
        count++;
      }
    }
    checkPositionalParameters(remarks, transformMeta, info, count);
  }

  private void checkPositionalParameters(
      List<ICheckResult> remarks, TransformMeta transformMeta, IRowMeta info, int count) {
    if (count == info.size()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              "This transform is expecting and receiving "
                  + info.size()
                  + " fields of input from the previous transform.",
              transformMeta));
    } else {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              "This transform is receiving "
                  + info.size()
                  + " but not the expected "
                  + count
                  + " fields of input from the previous transform.",
              transformMeta));
    }
  }
}
