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

package org.apache.hop.workflow.actions.snowflake;

import static org.apache.hop.workflow.action.validator.ActionValidatorUtils.andValidator;
import static org.apache.hop.workflow.action.validator.ActionValidatorUtils.notBlankValidator;
import static org.apache.hop.workflow.action.validator.AndValidator.putValidators;

import java.util.List;
import java.util.regex.Pattern;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.IAction;

@Getter
@Setter
@Action(
    id = "SnowflakeWarehouseManager",
    image = "snowflake-whm.svg",
    name = "i18n::Action.Name",
    description = "i18n::Action.Description",
    keywords = "snowflake,warehouse,resume,suspend,manage",
    categoryDescription = "i18n::Category.Description",
    documentationUrl = "/workflow/actions/snowflake-whm.html",
    classLoaderGroup = "snowflake")
public class WarehouseManager extends ActionBase implements Cloneable, IAction {
  public static final String MANAGEMENT_ACTION = "managementAction";
  public static final String REPLACE = "replace";
  public static final String FAIL_IF_EXISTS = "failIfExists";
  public static final String WAREHOUSE_NAME = "warehouseName";
  private static final Pattern VALID_IDENTIFIER =
      Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*|\"(?:[^\"]|\"\")+\"");
  public static final String WAREHOUSE_SIZE = "warehouseSize";
  public static final String WAREHOUSE_TYPE = "warehouseType";
  public static final String MAX_CLUSTER_COUNT = "maxClusterCount";
  public static final String MIN_CLUSTER_COUNT = "minClusterCount";
  public static final String AUTO_SUSPEND = "autoSuspend";
  public static final String AUTO_RESUME = "autoResume";
  public static final String INITIALLY_SUSPENDED = "initiallySuspended";
  public static final String COMMENT = "comment";
  public static final String RESOURCE_MONITOR = "resourceMonitor";
  public static final String CONNECTION = "connection";

  /** The type of management actions this action supports */
  private static final String[] MANAGEMENT_ACTIONS = {
    "create", "drop", "resume", "suspend", "alter"
  };

  public static final int MANAGEMENT_ACTION_CREATE = 0;
  public static final int MANAGEMENT_ACTION_DROP = 1;
  public static final int MANAGEMENT_ACTION_RESUME = 2;
  public static final int MANAGEMENT_ACTION_SUSPEND = 3;
  public static final int MANAGEMENT_ACTION_ALTER = 4;

  /** The valid warehouse sizes */
  private static final String[] WAREHOUSE_SIZES = {
    "XSMALL", "SMALL", "MEDIUM", "LARGE", "XLARGE", "XXLARGE", "XXXLARGE"
  };

  /** The valid warehouse types */
  private static final String[] WAREHOUSE_TYPES = {"Standard", "Enterprise"};

  public static final String FAIL_IF_NOT_EXISTS = "failIfNotExists";
  private static final Class<?> PKG =
      WarehouseManager.class; // for i18n purposes, needed by Translator2!! $NON-NLS-1$
  public static final String CONST_SPACES = "      ";
  public static final String CONST_IF_EXISTS = "IF EXISTS ";
  public static final String CONST_ALTER_WAREHOUSE = "ALTER WAREHOUSE ";
  public static final String CONST_COMMIT = ";\ncommit;";

  /** The database to connect to. */
  @HopMetadataProperty(
      key = CONNECTION,
      hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  /** The management action to perform. */
  @HopMetadataProperty(key = MANAGEMENT_ACTION)
  private String managementAction;

  /** The name of the warehouse. */
  @HopMetadataProperty(key = WAREHOUSE_NAME)
  private String warehouseName;

  /** CREATE: If the warehouse exists, should it be replaced */
  @HopMetadataProperty(key = REPLACE)
  private boolean replace;

  /** CREATE: Fail if the warehouse exists */
  @HopMetadataProperty(key = FAIL_IF_EXISTS)
  private boolean failIfExists;

  /** DROP: Fail if the warehouse does not exist */
  @HopMetadataProperty(key = FAIL_IF_NOT_EXISTS)
  private boolean failIfNotExists;

  /** CREATE: The warehouse size to use */
  @HopMetadataProperty(key = WAREHOUSE_SIZE)
  private String warehouseSize;

  /** CREATE: The warehouse type to use */
  @HopMetadataProperty(key = WAREHOUSE_TYPE)
  private String warehouseType;

  /** CREATE: The maximum cluster size */
  @HopMetadataProperty(key = MAX_CLUSTER_COUNT)
  private String maxClusterCount;

  /** CREATE: The minimum cluster size */
  @HopMetadataProperty(key = MIN_CLUSTER_COUNT)
  private String minClusterCount;

  /** CREATE: Should the warehouse automatically suspend */
  @HopMetadataProperty(key = AUTO_SUSPEND)
  private String autoSuspend;

  /** CREATE: Should the warehouse automatically resume when it receives a statement */
  @HopMetadataProperty(key = AUTO_RESUME)
  private boolean autoResume;

  /** CREATE: Should the warehouse start in a suspended state */
  @HopMetadataProperty(key = INITIALLY_SUSPENDED)
  private boolean initiallySuspended;

  /** CREATE: The resource monitor to control the warehouse for billing */
  @HopMetadataProperty(key = RESOURCE_MONITOR)
  private String resourceMonitor;

  /** CREATE: The comment to associate with the statement */
  @HopMetadataProperty(key = COMMENT)
  private String comment;

  public WarehouseManager(String name) {
    super(name, "");
    setDefault();
  }

  public WarehouseManager() {
    this("");
    setDefault();
  }

  public void setDefault() {
    failIfExists = true;
    failIfNotExists = true;
  }

  public int getManagementActionId() {
    if (managementAction != null) {
      for (int i = 0; i < MANAGEMENT_ACTIONS.length; i++) {
        if (managementAction.equals(MANAGEMENT_ACTIONS[i])) {
          return i;
        }
      }
    }
    return -1;
  }

  public void setManagementActionById(int managementActionId) {
    if (managementActionId >= 0 && managementActionId <= MANAGEMENT_ACTIONS.length) {
      managementAction = MANAGEMENT_ACTIONS[managementActionId];
    } else {
      managementAction = null;
    }
  }

  public int getWarehouseSizeId() {
    if (warehouseSize != null) {
      for (int i = 0; i < WAREHOUSE_SIZES.length; i++) {
        if (warehouseSize.equals(WAREHOUSE_SIZES[i])) {
          return i;
        }
      }
    }
    return -1;
  }

  public void setWarehouseSizeById(int warehouseSizeId) {
    if (warehouseSizeId >= 0 && warehouseSizeId < WAREHOUSE_SIZES.length) {
      warehouseSize = WAREHOUSE_SIZES[warehouseSizeId];
    } else {
      warehouseSize = null;
    }
  }

  public String getWarehouseType() {
    return warehouseType;
  }

  public void setWarehouseType(String warehouseType) {
    this.warehouseType = warehouseType;
  }

  public int getWarehouseTypeId() {
    if (warehouseType != null) {
      for (int i = 0; i < WAREHOUSE_TYPES.length; i++) {
        if (warehouseType.equals(WAREHOUSE_TYPES[i])) {
          return i;
        }
      }
    }
    return -1;
  }

  public void setWarehouseTypeById(int warehouseTypeId) {
    if (warehouseTypeId >= 0 && warehouseTypeId < WAREHOUSE_TYPES.length) {
      warehouseType = WAREHOUSE_TYPES[warehouseTypeId];
    } else {
      warehouseType = null;
    }
  }

  @Override
  public void clear() {
    super.clear();

    setManagementAction(null);
    setReplace(false);
    setFailIfExists(false);
    setWarehouseName(null);
    setWarehouseSize(null);
    setWarehouseType(null);
    setMaxClusterCount(null);
    setMinClusterCount(null);
    setAutoSuspend(null);
    setAutoResume(false);
    setInitiallySuspended(false);
    setResourceMonitor(null);
    setComment(null);
    setConnection(null);
    setFailIfNotExists(true);
  }

  public boolean validate() {
    boolean result = true;
    if (Utils.isEmpty(connection)) {
      logError(BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Validate.DatabaseIsEmpty"));
      result = false;
    } else if (Utils.isEmpty(managementAction)) {
      logError(BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Validate.ManagementAction"));
      result = false;
    } else if (Utils.isEmpty(resolve(warehouseName))) {
      logError(
          BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Validate.WarehouseNameEmpty"));
      result = false;
    } else if (!isValidIdentifier(resolve(warehouseName))) {
      logError(
          BaseMessages.getString(
              PKG,
              "SnowflakeWarehouseManager.Validate.WarehouseNameInvalid",
              resolve(warehouseName)));
      result = false;
    } else if (managementAction.equals(MANAGEMENT_ACTIONS[MANAGEMENT_ACTION_CREATE])) {
      if (!Utils.isEmpty(resolve(maxClusterCount))
          && Const.toInt(resolve(maxClusterCount), -1) <= 0) {

        logError(
            BaseMessages.getString(
                PKG,
                "SnowflakeWarehouseManager.Validate.MaxClusterCount",
                resolve(maxClusterCount)));
        return false;
      }

      if (!StringUtil.isEmpty(resolve(minClusterCount))
          && Const.toInt(resolve(minClusterCount), -1) < 0) {

        logError(
            BaseMessages.getString(
                PKG,
                "SnowflakeWarehouseManager.Validate.MinClusterCount",
                resolve(minClusterCount)));
        return false;
      }

      if (!StringUtil.isEmpty(resolve(autoSuspend)) && Const.toInt(resolve(autoSuspend), -1) < 0) {
        logError(
            BaseMessages.getString(
                PKG, "SnowflakeWarehouseManager.Validate.AutoSuspend", resolve(autoSuspend)));
        return false;
      }
    }
    return result;
  }

  /**
   * The warehouse name goes into the SQL as it is, so it must be one identifier: unquoted (a letter
   * or underscore followed by letters, digits, underscores or dollar signs) or double-quoted (with
   * a double quote in it written twice).
   *
   * @param name the resolved warehouse name
   * @return true when the name is a valid Snowflake identifier
   */
  static boolean isValidIdentifier(String name) {
    return name != null && VALID_IDENTIFIER.matcher(name).matches();
  }

  public Result execute(Result previousResult, int nr) throws HopException {
    final java.util.Map<String, Object> attributes = new java.util.LinkedHashMap<>();
    for (String action : MANAGEMENT_ACTIONS) {
      if (action.equals(managementAction)) {
        attributes.put("hop.database_component.management_action", action);
        break;
      }
    }
    attributes.put("hop.database_component.replace", replace);
    attributes.put("hop.database_component.fail_if_exists", failIfExists);
    attributes.put("hop.database_component.fail_if_not_exists", failIfNotExists);
    ExecutionAttributes.merge(this, attributes);

    Result result = previousResult;
    result.setResult(validate());
    if (!result.isResult()) {
      result.setNrErrors(1);
      return result;
    }
    DatabaseMeta databaseMeta = parentWorkflowMeta.findDatabase(connection, getVariables());
    try (Database db = new Database(this, this, databaseMeta)) {
      String sql = null;
      String successMessage = null;

      if (managementAction.equals(MANAGEMENT_ACTIONS[MANAGEMENT_ACTION_CREATE])) {
        sql = getCreateSQL();
        successMessage =
            BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Log.Create.Success");
      } else if (managementAction.equals(MANAGEMENT_ACTIONS[MANAGEMENT_ACTION_DROP])) {
        sql = getDropSQL();
        successMessage = BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Log.Drop.Success");
      } else if (managementAction.equals(MANAGEMENT_ACTIONS[MANAGEMENT_ACTION_RESUME])) {
        sql = getResumeSQL();
        successMessage =
            BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Log.Resume.Success");
      } else if (managementAction.equals(MANAGEMENT_ACTIONS[MANAGEMENT_ACTION_SUSPEND])) {
        sql = getSuspendSQL();
        successMessage =
            BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Log.Suspend.Success");
      } else if (managementAction.equals(MANAGEMENT_ACTIONS[MANAGEMENT_ACTION_ALTER])) {
        sql = getAlterSQL();
        successMessage = BaseMessages.getString(PKG, "SnowflakeWarehouseManager.Log.Alter.Success");
      }

      if (sql == null) {
        throw new HopException("Unable to generate action, could not find action type");
      }

      db.connect();
      logDebug("Executing SQL " + sql);
      db.execStatements(sql);
      logBasic(successMessage);
      result.setNrErrors(0);

    } catch (Exception ex) {
      logError("Error managing warehouse", ex);
      result.setResult(false);
      result.setNrErrors(1);
    }

    return result;
  }

  String getDropSQL() {
    StringBuilder sql = new StringBuilder();
    sql.append("DROP WAREHOUSE ");
    if (!failIfNotExists) {
      sql.append(CONST_IF_EXISTS);
    }
    sql.append(resolve(warehouseName)).append(CONST_COMMIT);
    return sql.toString();
  }

  String getResumeSQL() {
    StringBuilder sql = new StringBuilder();
    sql.append(CONST_ALTER_WAREHOUSE);
    if (!failIfNotExists) {
      sql.append(CONST_IF_EXISTS);
    }
    sql.append(resolve(warehouseName)).append(" RESUME;\ncommit;");
    return sql.toString();
  }

  String getSuspendSQL() {
    StringBuilder sql = new StringBuilder();
    sql.append(CONST_ALTER_WAREHOUSE);
    if (!failIfNotExists) {
      sql.append(CONST_IF_EXISTS);
    }
    sql.append(resolve(warehouseName)).append(" SUSPEND;\ncommit;");
    return sql.toString();
  }

  String getCreateSQL() {
    StringBuilder sql = new StringBuilder();
    sql.append("CREATE ");
    if (replace) {
      sql.append("OR REPLACE ");
    }
    sql.append("WAREHOUSE ");
    if (!failIfExists && !replace) {
      sql.append("IF NOT EXISTS ");
    }
    sql.append(resolve(warehouseName)).append(" WITH ");

    if (!StringUtil.isEmpty(resolve(warehouseSize))) {
      sql.append("WAREHOUSE_SIZE = '").append(resolve(warehouseSize)).append("' ");
    }

    if (!StringUtil.isEmpty(resolve(warehouseType))) {
      sql.append("WAREHOUSE_TYPE = ").append(resolve(warehouseType)).append(" ");
    }

    if (!StringUtil.isEmpty(resolve(maxClusterCount))) {
      sql.append("MAX_CLUSTER_COUNT = ").append(resolve(maxClusterCount)).append(" ");
    }

    if (!StringUtil.isEmpty(resolve(minClusterCount))) {
      sql.append("MIN_CLUSTER_COUNT = ").append(resolve(minClusterCount)).append(" ");
    }

    if (!StringUtil.isEmpty(resolve(autoSuspend))) {
      sql.append("AUTO_SUSPEND = ").append(Const.toInt(resolve(autoSuspend), 0) * 60).append(" ");
    }

    sql.append("AUTO_RESUME = ").append(autoResume).append(" ");
    sql.append("INITIALLY_SUSPENDED = ").append(initiallySuspended).append(" ");

    if (!StringUtil.isEmpty(resolve(resourceMonitor))) {
      sql.append("RESOURCE_MONITOR = '").append(resolve(resourceMonitor)).append("' ");
    }

    if (!StringUtil.isEmpty(resolve(comment))) {
      sql.append("COMMENT = \"").append(comment.replaceAll("\"", "\"\"")).append("\" ");
    }

    sql.append(CONST_COMMIT);
    return sql.toString();
  }

  String getAlterSQL() {
    StringBuilder sql = new StringBuilder();
    sql.append(CONST_ALTER_WAREHOUSE);
    if (!failIfNotExists) {
      sql.append(CONST_IF_EXISTS);
    }
    sql.append(resolve(warehouseName)).append(" SET ");

    if (!StringUtil.isEmpty(resolve(warehouseSize))) {
      sql.append("WAREHOUSE_SIZE = '").append(resolve(warehouseSize)).append("' ");
    }

    if (!StringUtil.isEmpty(resolve(warehouseType))) {
      sql.append("WAREHOUSE_TYPE = ").append(resolve(warehouseType)).append(" ");
    }

    if (!StringUtil.isEmpty(resolve(maxClusterCount))) {
      sql.append("MAX_CLUSTER_COUNT = ").append(resolve(maxClusterCount)).append(" ");
    }

    if (!StringUtil.isEmpty(resolve(minClusterCount))) {
      sql.append("MIN_CLUSTER_COUNT = ").append(resolve(minClusterCount)).append(" ");
    }

    if (!StringUtil.isEmpty(resolve(autoSuspend))) {
      sql.append("AUTO_SUSPEND = ").append(Const.toInt(resolve(autoSuspend), 0) * 60).append(" ");
    }

    sql.append("AUTO_RESUME = ").append(autoResume).append(" ");

    if (!StringUtil.isEmpty(resolve(resourceMonitor))) {
      sql.append("RESOURCE_MONITOR = '").append(resolve(resourceMonitor)).append("' ");
    }

    if (!StringUtil.isEmpty(resolve(comment))) {
      sql.append("COMMENT = \"").append(comment.replaceAll("\"", "\"\"")).append("\" ");
    }

    sql.append(CONST_COMMIT);
    return sql.toString();
  }

  public boolean evaluates() {
    return true;
  }

  @Override
  public boolean isUnconditional() {
    return true;
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      WorkflowMeta workflowMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    andValidator().validate(this, CONNECTION, remarks, putValidators(notBlankValidator()));
    andValidator().validate(this, WAREHOUSE_NAME, remarks, putValidators(notBlankValidator()));
    andValidator().validate(this, MANAGEMENT_ACTION, remarks, putValidators(notBlankValidator()));
  }
}
