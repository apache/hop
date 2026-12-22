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

package org.apache.hop.workflow.actions.deletefolders;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSelectInfo;
import org.apache.commons.vfs2.FileSelector;
import org.apache.commons.vfs2.FileType;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.Result;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.resource.ResourceEntry;
import org.apache.hop.resource.ResourceEntry.ResourceType;
import org.apache.hop.resource.ResourceReference;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.validator.AbstractFileValidator;
import org.apache.hop.workflow.action.validator.ActionValidatorUtils;
import org.apache.hop.workflow.action.validator.AndValidator;
import org.apache.hop.workflow.action.validator.FileExistsValidator;
import org.apache.hop.workflow.action.validator.ValidatorContext;

/** This defines a 'delete folders' action. */
@Action(
    id = "DELETE_FOLDERS",
    name = "i18n::ActionDeleteFolders.Name",
    description = "i18n::ActionDeleteFolders.Description",
    image = "DeleteFolders.svg",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.FileManagement",
    keywords = "i18n::ActionDeleteFolders.keyword",
    documentationUrl = "/workflow/actions/deletefolders.html")
@SuppressWarnings("java:S1104")
public class ActionDeleteFolders extends ActionBase {
  private static final Class<?> PKG = ActionDeleteFolders.class;

  @Getter
  public enum SuccessCondition implements IEnumHasCodeAndDescription {
    NO_ERRORS(
        "success_if_no_errors",
        BaseMessages.getString(PKG, "ActionDeleteFolders.SuccessWhenAllWorksFine.Label")),
    ERRORS_LESS(
        "success_if_errors_less",
        BaseMessages.getString(PKG, "ActionDeleteFolders.SuccessWhenErrorsLessThan.Label")),
    AT_LEAST_X_FOLDERS_DELETED(
        "success_when_at_least",
        BaseMessages.getString(PKG, "ActionDeleteFolders.SuccessWhenAtLeast.Label"));

    private final String code;
    private final String description;

    SuccessCondition(String code, String description) {
      this.code = code;
      this.description = description;
    }

    public static String[] getDescriptions() {
      return IEnumHasCodeAndDescription.getDescriptions(SuccessCondition.class);
    }

    public static SuccessCondition lookupDescription(String description) {
      return IEnumHasCodeAndDescription.lookupDescription(
          SuccessCondition.class, description, NO_ERRORS);
    }
  }

  @Getter
  @Setter
  @HopMetadataProperty(key = "arg_from_previous")
  private boolean argFromPrevious;

  @Getter
  @Setter
  @HopMetadataProperty(groupKey = "fields", key = "field")
  private List<FileItem> fileItems;

  @Getter
  @Setter
  @HopMetadataProperty(key = "limit_folders")
  private String limitFolders;

  @Getter
  @Setter
  @HopMetadataProperty(key = "success_condition", storeWithCode = true)
  private SuccessCondition successCondition;

  int nrErrors = 0;
  int nrSuccess = 0;
  boolean successConditionBroken = false;
  int nrLimitFolders = 0;

  public ActionDeleteFolders() {
    this("");
  }

  public ActionDeleteFolders(String name) {
    super(name, "");
    argFromPrevious = false;
    fileItems = List.of();
    successCondition = SuccessCondition.NO_ERRORS;
    limitFolders = "10";
  }

  @Override
  public Result execute(Result result, int nr) throws HopException {

    Map<String, Object> attributes = new LinkedHashMap<>();
    attributes.put("hop.files.arguments.from_previous", isArgFromPrevious());
    attributes.put(
        "hop.files.arguments.configured.count",
        (long) (getFileItems() == null ? 0 : getFileItems().size()));
    attributes.put(
        "hop.files.success.condition",
        getSuccessCondition() == null ? null : getSuccessCondition().getCode());
    ExecutionAttributes.merge(this, attributes);
    List<RowMetaAndData> rows = result.getRows();

    result.setNrErrors(1);
    result.setResult(false);

    nrErrors = 0;
    nrSuccess = 0;
    successConditionBroken = false;
    nrLimitFolders = Const.toInt(resolve(getLimitFolders()), 10);

    if (argFromPrevious && isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG,
              "ActionDeleteFolders.FoundPreviousRows",
              String.valueOf((rows != null ? rows.size() : 0))));
    }

    if (argFromPrevious && rows != null) {
      if (!processPreviousRows(rows, result)) {
        return result;
      }
    } else if (fileItems != null) {
      if (!processConfiguredFolders(result)) {
        return result;
      }
    }

    logExecutionSummary();
    result.setNrErrors(nrErrors);
    result.setNrLinesDeleted(nrSuccess);
    if (getSuccessStatus()) {
      result.setResult(true);
    }

    return result;
  }

  /**
   * @return false when the success condition broke mid-list and the action should stop immediately
   */
  private boolean processPreviousRows(List<RowMetaAndData> rows, Result result)
      throws HopException {
    for (int iteration = 0; iteration < rows.size() && !parentWorkflow.isStopped(); iteration++) {
      if (successConditionBroken) {
        return stopAfterBrokenCondition(result);
      }
      // Result rows are data. Leave ${...} unresolved, as the other file actions do.
      processFolderName(rows.get(iteration).getString(0, null));
    }
    return true;
  }

  /**
   * @return false when the success condition broke mid-list and the action should stop immediately
   */
  private boolean processConfiguredFolders(Result result) {
    for (FileItem item : fileItems) {
      if (parentWorkflow.isStopped()) {
        break;
      }
      if (successConditionBroken) {
        return stopAfterBrokenCondition(result);
      }
      processFolderName(resolve(item.getFileName()));
    }
    return true;
  }

  private void processFolderName(String folderName) {
    if (StringUtils.isBlank(folderName)) {
      logError(BaseMessages.getString(PKG, "ActionDeleteFolders.Error.EmptyLine"));
      return;
    }
    if (deleteFolder(folderName)) {
      nrSuccess++;
    } else {
      updateErrors();
    }
  }

  private boolean stopAfterBrokenCondition(Result result) {
    logError(
        BaseMessages.getString(
            PKG, "ActionDeleteFolders.Error.SuccessConditionBroken", "" + nrErrors));
    result.setNrErrors(nrErrors);
    result.setNrLinesDeleted(nrSuccess);
    return false;
  }

  private void logExecutionSummary() {
    if (!isDetailed()) {
      return;
    }
    logDetailed("=======================================");
    logDetailed(BaseMessages.getString(PKG, "ActionDeleteFolders.Log.Info.NrError", "" + nrErrors));
    logDetailed(
        BaseMessages.getString(
            PKG, "ActionDeleteFolders.Log.Info.NrDeletedFolders", "" + nrSuccess));
    logDetailed("=======================================");
  }

  private void updateErrors() {
    nrErrors++;
    if (checkIfSuccessConditionBroken()) {
      successConditionBroken = true;
    }
  }

  private boolean checkIfSuccessConditionBroken() {
    return (nrErrors > 0 && getSuccessCondition() == SuccessCondition.NO_ERRORS)
        || (nrErrors >= nrLimitFolders && getSuccessCondition() == SuccessCondition.ERRORS_LESS);
  }

  private boolean getSuccessStatus() {
    // ERRORS_LESS matches the UI label "less than" (strict <), same as Move files (#9175 / #9264).
    return (nrErrors == 0 && getSuccessCondition() == SuccessCondition.NO_ERRORS)
        || (nrSuccess >= nrLimitFolders
            && getSuccessCondition() == SuccessCondition.AT_LEAST_X_FOLDERS_DELETED)
        || (nrErrors < nrLimitFolders && getSuccessCondition() == SuccessCondition.ERRORS_LESS);
  }

  private boolean deleteFolder(String folderName) {
    try (FileObject folder = HopVfs.getFileObject(folderName, getVariables())) {
      if (!folder.exists()) {
        if (isBasic()) {
          logBasic(
              BaseMessages.getString(PKG, "ActionDeleteFolders.FolderAlreadyDeleted", folderName));
        }
        return true;
      }
      if (folder.getType() != FileType.FOLDER) {
        logError(
            BaseMessages.getString(PKG, "ActionDeleteFolders.Error.NotFolder", folder.toString()));
        return false;
      }
      return deleteExistingFolder(folder, folderName);
    } catch (Exception e) {
      logError(
          BaseMessages.getString(
              PKG, "ActionDeleteFolders.CouldNotDelete", folderName, e.getMessage()),
          e);
      return false;
    }
  }

  private boolean deleteExistingFolder(FileObject folder, String folderName) throws Exception {
    if (isDetailed()) {
      logDetailed(BaseMessages.getString(PKG, "ActionDeleteFolders.ProcessingFolder", folderName));
    }
    int count = folder.delete(new TextFileSelector());
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG, "ActionDeleteFolders.TotalDeleted", folderName, String.valueOf(count)));
    }
    return true;
  }

  @Override
  public boolean isEvaluation() {
    return true;
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      WorkflowMeta workflowMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    // Folder names come from the previous action result at runtime.
    if (argFromPrevious) {
      return;
    }

    if (Utils.isEmpty(fileItems)) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_WARNING,
              BaseMessages.getString(PKG, "ActionDeleteFolders.CheckResult.NoFolders"),
              this));
      return;
    }

    IVariables space = variables != null ? variables : getVariables();
    ValidatorContext ctx = new ValidatorContext();
    AbstractFileValidator.putVariableSpace(ctx, space);
    // A missing folder is a warning. Runtime treats it as already deleted, and hop lint fails
    // on ERROR by default.
    FileExistsValidator.putFailIfDoesNotExist(ctx, true);
    ActionValidatorUtils.putLevelOnFail(
        ctx.getMap(), FileExistsValidator.INSTANCE.getName(), ICheckResult.TYPE_RESULT_WARNING);
    AndValidator.putValidators(
        ctx, ActionValidatorUtils.notBlankValidator(), ActionValidatorUtils.fileExistsValidator());

    for (int i = 0; i < fileItems.size(); i++) {
      String propertyName = "fileItems[" + i + "].fileName";
      String folderName = Const.NVL(space.resolve(fileItems.get(i).getFileName()), "");
      if (skipsExistenceProbe(folderName)) {
        ActionValidatorUtils.notBlankValidator().validate(this, propertyName, remarks, ctx);
        continue;
      }
      int sizeBefore = remarks.size();
      if (!ActionValidatorUtils.andValidator().validate(this, propertyName, remarks, ctx)) {
        continue;
      }
      ICheckResult passed = remarks.size() > sizeBefore ? remarks.removeLast() : null;
      ICheckResult folderType = folderTypeRemark(space, folderName);
      if (folderType != null) {
        remarks.add(folderType);
      } else if (passed != null) {
        remarks.add(passed);
      }
    }
  }

  /**
   * Background lint calls this method while the workflow is edited. Opening sftp, s3, and similar
   * URLs would block that pass on the network, so only local paths are probed.
   */
  private static boolean skipsExistenceProbe(String folderName) {
    int separator = folderName.indexOf("://");
    if (separator <= 0) {
      return false;
    }
    return !"file".equalsIgnoreCase(folderName.substring(0, separator));
  }

  /** One remark for this row. {@code null} means the path is a folder and the OK remark stands. */
  private ICheckResult folderTypeRemark(IVariables space, String folderName) {
    FileObject folder = null;
    try {
      folder = HopVfs.getFileObject(folderName, space);
      if (!folder.exists()) {
        return new CheckResult(
            ICheckResult.TYPE_RESULT_WARNING,
            BaseMessages.getString(
                PKG, "ActionDeleteFolders.CheckResult.FolderDoesNotExist", folderName),
            this);
      }
      if (folder.getType() != FileType.FOLDER) {
        return new CheckResult(
            ICheckResult.TYPE_RESULT_ERROR,
            BaseMessages.getString(PKG, "ActionDeleteFolders.CheckResult.NotAFolder", folderName),
            this);
      }
      return null;
    } catch (Exception e) {
      String detail = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
      return new CheckResult(
          ICheckResult.TYPE_RESULT_ERROR,
          BaseMessages.getString(
              PKG, "ActionDeleteFolders.CheckResult.CouldNotValidate", folderName, detail),
          this);
    } finally {
      if (folder != null) {
        try {
          folder.close();
        } catch (Exception ignored) {
          // close() must not add a second remark for the same row.
        }
      }
    }
  }

  @Override
  public List<ResourceReference> getResourceDependencies(
      IVariables variables, WorkflowMeta workflowMeta) {
    List<ResourceReference> references = super.getResourceDependencies(variables, workflowMeta);

    ResourceReference reference = null;
    IVariables space = variables != null ? variables : getVariables();
    for (FileItem item : fileItems) {
      String filename = Const.NVL(space.resolve(item.getFileName()), "");
      if (reference == null) {
        reference = new ResourceReference(this);
        references.add(reference);
      }
      reference.getEntries().add(new ResourceEntry(filename, ResourceType.FILE));
    }
    return references;
  }

  private static class TextFileSelector implements FileSelector {
    @Override
    public boolean includeFile(FileSelectInfo info) {
      return true;
    }

    @Override
    public boolean traverseDescendents(FileSelectInfo info) {
      return true;
    }
  }
}
