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

package org.apache.hop.mail.pipeline.transforms.mailvalidator;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopXmlException;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiPlugin;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.gui.plugin.GuiWidgetGroupType;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mail.common.validation.MailAddressValidator;
import org.apache.hop.mail.common.validation.MailValidationLevel;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.w3c.dom.Node;

/**
 * Checks the email addresses in a field: the format, the domain in DNS, and optionally the mailbox
 * with an SMTP probe.
 *
 * <p>The XML keys are those of the Kettle step and of the external Hop plugin this transform
 * replaces, so their pipelines load unchanged.
 */
@Transform(
    id = "MailValidator",
    image = "MailValidator.svg",
    name = "i18n::MailValidator.Name",
    description = "i18n::MailValidator.Description",
    categoryDescription =
        "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Validation",
    keywords = "i18n::MailValidator.Keywords",
    documentationUrl = "/pipeline/transforms/mailvalidator.html")
@GuiPlugin
@Getter
@Setter
public class MailValidatorMeta extends BaseTransformMeta<MailValidator, MailValidatorData> {

  private static final Class<?> PKG = MailValidatorMeta.class;

  public static final String GUI_PLUGIN_ELEMENT_PARENT_ID = "MAIL_VALIDATOR_DIALOG_OPTIONS";

  public static final String WIDGET_EMAIL_FIELD = "MAIL_VALIDATOR_EMAIL_FIELD";
  public static final String WIDGET_VALIDATION_LEVEL = "MAIL_VALIDATOR_VALIDATION_LEVEL";
  public static final String WIDGET_RESULT_FIELD = "MAIL_VALIDATOR_RESULT_FIELD";
  public static final String WIDGET_STATUS_FIELD = "MAIL_VALIDATOR_STATUS_FIELD";
  public static final String WIDGET_ERRORS_FIELD = "MAIL_VALIDATOR_ERRORS_FIELD";
  public static final String WIDGET_RESULT_AS_STRING = "MAIL_VALIDATOR_RESULT_AS_STRING";
  public static final String WIDGET_VALID_MESSAGE = "MAIL_VALIDATOR_VALID_MESSAGE";
  public static final String WIDGET_NOT_VALID_MESSAGE = "MAIL_VALIDATOR_NOT_VALID_MESSAGE";
  public static final String WIDGET_UNKNOWN_IS_VALID = "MAIL_VALIDATOR_UNKNOWN_IS_VALID";
  public static final String WIDGET_SENDER = "MAIL_VALIDATOR_SENDER";
  public static final String WIDGET_HELO_NAME = "MAIL_VALIDATOR_HELO_NAME";
  public static final String WIDGET_TIMEOUT = "MAIL_VALIDATOR_TIMEOUT";
  public static final String WIDGET_SMTP_SERVER = "MAIL_VALIDATOR_SMTP_SERVER";
  public static final String WIDGET_SMTP_SERVER_FROM_FIELD =
      "MAIL_VALIDATOR_SMTP_SERVER_FROM_FIELD";
  public static final String WIDGET_SMTP_SERVER_FIELD = "MAIL_VALIDATOR_SMTP_SERVER_FIELD";

  private static final String TAB_GENERAL = "i18n::MailValidatorMeta.Tab.General";
  private static final String TAB_GENERAL_ORDER = "0100";
  private static final String TAB_RESULT = "i18n::MailValidatorMeta.Tab.Result";
  private static final String TAB_RESULT_ORDER = "0200";
  private static final String TAB_MAILBOX = "i18n::MailValidatorMeta.Tab.Mailbox";
  private static final String TAB_MAILBOX_ORDER = "0300";

  /** The length of the result and error message fields, as the Kettle step declared them. */
  private static final int STRING_FIELD_LENGTH = 100;

  @GuiWidgetElement(
      id = WIDGET_EMAIL_FIELD,
      variables = false,
      order = "0100",
      type = GuiElementType.COMBO,
      label = "i18n::MailValidatorMeta.EmailField.Label",
      toolTip = "i18n::MailValidatorMeta.EmailField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(
      key = "emailfield",
      injectionKey = "EMAIL_FIELD",
      injectionKeyDescription = "MailValidatorMeta.Injection.EMAIL_FIELD")
  private String emailField;

  /**
   * How far to check. Null when a pipeline written before this setting existed is being read; see
   * {@link #getEffectiveValidationLevel()}.
   */
  @GuiWidgetElement(
      id = WIDGET_VALIDATION_LEVEL,
      variables = false,
      order = "0200",
      type = GuiElementType.COMBO,
      label = "i18n::MailValidatorMeta.ValidationLevel.Label",
      toolTip = "i18n::MailValidatorMeta.ValidationLevel.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_GENERAL,
      groupOrder = TAB_GENERAL_ORDER)
  @HopMetadataProperty(
      key = "validation_level",
      storeWithCode = true,
      injectionKey = "VALIDATION_LEVEL",
      injectionKeyDescription = "MailValidatorMeta.Injection.VALIDATION_LEVEL")
  private MailValidationLevel validationLevel;

  /**
   * The mailbox check switch of the Kettle step and the external plugin. Still read, to derive the
   * level of their pipelines, and still written, so that they keep the same meaning in older
   * versions. The validation level is the setting shown in the dialog.
   */
  @HopMetadataProperty(key = "smtpCheck", isExcludedFromInjection = true)
  private boolean smtpCheck;

  @GuiWidgetElement(
      id = WIDGET_RESULT_FIELD,
      order = "0100",
      type = GuiElementType.TEXT,
      label = "i18n::MailValidatorMeta.ResultField.Label",
      toolTip = "i18n::MailValidatorMeta.ResultField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "resultfieldname",
      injectionKey = "RESULT_FIELD",
      injectionKeyDescription = "MailValidatorMeta.Injection.RESULT_FIELD")
  private String resultFieldName;

  @GuiWidgetElement(
      id = WIDGET_RESULT_AS_STRING,
      order = "0200",
      type = GuiElementType.CHECKBOX,
      label = "i18n::MailValidatorMeta.ResultAsString.Label",
      toolTip = "i18n::MailValidatorMeta.ResultAsString.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "ResultAsString",
      injectionKey = "RESULT_AS_STRING",
      injectionKeyDescription = "MailValidatorMeta.Injection.RESULT_AS_STRING")
  private boolean resultAsString;

  @GuiWidgetElement(
      id = WIDGET_VALID_MESSAGE,
      order = "0300",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::MailValidatorMeta.ValidMessage.Label",
      toolTip = "i18n::MailValidatorMeta.ValidMessage.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "emailValideMsg",
      injectionKey = "VALID_MESSAGE",
      injectionKeyDescription = "MailValidatorMeta.Injection.VALID_MESSAGE")
  private String emailValidMessage;

  @GuiWidgetElement(
      id = WIDGET_NOT_VALID_MESSAGE,
      order = "0400",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::MailValidatorMeta.NotValidMessage.Label",
      toolTip = "i18n::MailValidatorMeta.NotValidMessage.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "emailNotValideMsg",
      injectionKey = "NOT_VALID_MESSAGE",
      injectionKeyDescription = "MailValidatorMeta.Injection.NOT_VALID_MESSAGE")
  private String emailNotValidMessage;

  @GuiWidgetElement(
      id = WIDGET_UNKNOWN_IS_VALID,
      order = "0500",
      type = GuiElementType.CHECKBOX,
      label = "i18n::MailValidatorMeta.UnknownIsValid.Label",
      toolTip = "i18n::MailValidatorMeta.UnknownIsValid.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "unknown_is_valid",
      injectionKey = "UNKNOWN_IS_VALID",
      injectionKeyDescription = "MailValidatorMeta.Injection.UNKNOWN_IS_VALID")
  private boolean unknownIsValid;

  @GuiWidgetElement(
      id = WIDGET_STATUS_FIELD,
      order = "0600",
      type = GuiElementType.TEXT,
      label = "i18n::MailValidatorMeta.StatusField.Label",
      toolTip = "i18n::MailValidatorMeta.StatusField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "status_field",
      injectionKey = "STATUS_FIELD",
      injectionKeyDescription = "MailValidatorMeta.Injection.STATUS_FIELD")
  private String statusFieldName;

  @GuiWidgetElement(
      id = WIDGET_ERRORS_FIELD,
      order = "0700",
      type = GuiElementType.TEXT,
      label = "i18n::MailValidatorMeta.ErrorsField.Label",
      toolTip = "i18n::MailValidatorMeta.ErrorsField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_RESULT,
      groupOrder = TAB_RESULT_ORDER)
  @HopMetadataProperty(
      key = "errorsFieldName",
      injectionKey = "ERRORS_FIELD",
      injectionKeyDescription = "MailValidatorMeta.Injection.ERRORS_FIELD")
  private String errorsFieldName;

  @GuiWidgetElement(
      id = WIDGET_SENDER,
      order = "0100",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::MailValidatorMeta.Sender.Label",
      toolTip = "i18n::MailValidatorMeta.Sender.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAILBOX,
      groupOrder = TAB_MAILBOX_ORDER)
  @HopMetadataProperty(
      key = "emailSender",
      injectionKey = "SENDER",
      injectionKeyDescription = "MailValidatorMeta.Injection.SENDER")
  private String emailSender;

  @GuiWidgetElement(
      id = WIDGET_HELO_NAME,
      order = "0200",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::MailValidatorMeta.HeloName.Label",
      toolTip = "i18n::MailValidatorMeta.HeloName.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAILBOX,
      groupOrder = TAB_MAILBOX_ORDER)
  @HopMetadataProperty(
      key = "helo_name",
      injectionKey = "HELO_NAME",
      injectionKeyDescription = "MailValidatorMeta.Injection.HELO_NAME")
  private String heloName;

  @GuiWidgetElement(
      id = WIDGET_TIMEOUT,
      order = "0300",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::MailValidatorMeta.Timeout.Label",
      toolTip = "i18n::MailValidatorMeta.Timeout.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAILBOX,
      groupOrder = TAB_MAILBOX_ORDER)
  @HopMetadataProperty(
      key = "timeout",
      injectionKey = "TIMEOUT",
      injectionKeyDescription = "MailValidatorMeta.Injection.TIMEOUT")
  private String timeout;

  @GuiWidgetElement(
      id = WIDGET_SMTP_SERVER,
      order = "0400",
      type = GuiElementType.TEXT,
      variables = true,
      label = "i18n::MailValidatorMeta.SmtpServer.Label",
      toolTip = "i18n::MailValidatorMeta.SmtpServer.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAILBOX,
      groupOrder = TAB_MAILBOX_ORDER)
  @HopMetadataProperty(
      key = "defaultSMTP",
      injectionKey = "SMTP_SERVER",
      injectionKeyDescription = "MailValidatorMeta.Injection.SMTP_SERVER")
  private String smtpServer;

  @GuiWidgetElement(
      id = WIDGET_SMTP_SERVER_FROM_FIELD,
      order = "0500",
      type = GuiElementType.CHECKBOX,
      label = "i18n::MailValidatorMeta.SmtpServerFromField.Label",
      toolTip = "i18n::MailValidatorMeta.SmtpServerFromField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAILBOX,
      groupOrder = TAB_MAILBOX_ORDER)
  @HopMetadataProperty(
      key = "isdynamicDefaultSMTP",
      injectionKey = "SMTP_SERVER_FROM_FIELD",
      injectionKeyDescription = "MailValidatorMeta.Injection.SMTP_SERVER_FROM_FIELD")
  private boolean smtpServerFromField;

  @GuiWidgetElement(
      id = WIDGET_SMTP_SERVER_FIELD,
      variables = false,
      order = "0600",
      type = GuiElementType.COMBO,
      label = "i18n::MailValidatorMeta.SmtpServerField.Label",
      toolTip = "i18n::MailValidatorMeta.SmtpServerField.Tooltip",
      parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
      groupType = GuiWidgetGroupType.TABS,
      group = TAB_MAILBOX,
      groupOrder = TAB_MAILBOX_ORDER)
  @HopMetadataProperty(
      key = "defaultSMTPField",
      injectionKey = "SMTP_SERVER_FIELD",
      injectionKeyDescription = "MailValidatorMeta.Injection.SMTP_SERVER_FIELD")
  private String smtpServerField;

  @Override
  public void setDefault() {
    emailField = null;
    validationLevel = MailValidationLevel.DOMAIN;
    smtpCheck = false;
    resultFieldName = "result";
    resultAsString = false;
    emailValidMessage = "email address is valid";
    emailNotValidMessage = "email address is not valid";
    unknownIsValid = false;
    statusFieldName = "status";
    errorsFieldName = "error_message";
    emailSender = "";
    heloName = "";
    timeout = String.valueOf(MailAddressValidator.DEFAULT_TIMEOUT_MS);
    smtpServer = "";
    smtpServerFromField = false;
    smtpServerField = "";
  }

  @Override
  public void loadXml(Node transformNode, IHopMetadataProvider metadataProvider)
      throws HopXmlException {
    super.loadXml(transformNode, metadataProvider);
    if (validationLevel == null) {
      // Written by the Kettle step or the external plugin: syntax only, or the SMTP check.
      validationLevel = smtpCheck ? MailValidationLevel.MAILBOX : MailValidationLevel.SYNTAX;
    }
  }

  /**
   * @return the validation level, or for metadata without one, the level the mailbox check switch
   *     of the Kettle step stands for
   */
  public MailValidationLevel getEffectiveValidationLevel() {
    if (validationLevel != null) {
      return validationLevel;
    }
    return smtpCheck ? MailValidationLevel.MAILBOX : MailValidationLevel.SYNTAX;
  }

  /** Written for older versions, which only know the mailbox check switch. */
  public boolean isSmtpCheck() {
    return getEffectiveValidationLevel() == MailValidationLevel.MAILBOX;
  }

  @Override
  public void getFields(
      IRowMeta rowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {

    String resultName = variables.resolve(resultFieldName);
    IValueMeta result;
    if (resultAsString) {
      result = new ValueMetaString(resultName);
      result.setLength(STRING_FIELD_LENGTH, -1);
    } else {
      result = new ValueMetaBoolean(resultName);
    }
    result.setOrigin(name);
    rowMeta.addValueMeta(result);

    String errorsName = variables.resolve(errorsFieldName);
    if (!Utils.isEmpty(errorsName)) {
      IValueMeta errors = new ValueMetaString(errorsName);
      errors.setLength(STRING_FIELD_LENGTH, -1);
      errors.setOrigin(name);
      rowMeta.addValueMeta(errors);
    }

    String statusName = variables.resolve(statusFieldName);
    if (!Utils.isEmpty(statusName)) {
      IValueMeta status = new ValueMetaString(statusName);
      status.setOrigin(name);
      rowMeta.addValueMeta(status);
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

    addCheck(
        remarks,
        transformMeta,
        !Utils.isEmpty(resultFieldName),
        "MailValidatorMeta.CheckResult.ResultFieldOk",
        "MailValidatorMeta.CheckResult.ResultFieldMissing");

    if (resultAsString) {
      addCheck(
          remarks,
          transformMeta,
          !Utils.isEmpty(emailValidMessage),
          "MailValidatorMeta.CheckResult.ValidMessageOk",
          "MailValidatorMeta.CheckResult.ValidMessageMissing");
      addCheck(
          remarks,
          transformMeta,
          !Utils.isEmpty(emailNotValidMessage),
          "MailValidatorMeta.CheckResult.NotValidMessageOk",
          "MailValidatorMeta.CheckResult.NotValidMessageMissing");
    }

    addCheck(
        remarks,
        transformMeta,
        !Utils.isEmpty(emailField),
        "MailValidatorMeta.CheckResult.EmailFieldOk",
        "MailValidatorMeta.CheckResult.EmailFieldMissing");

    if (getEffectiveValidationLevel() == MailValidationLevel.MAILBOX && smtpServerFromField) {
      addCheck(
          remarks,
          transformMeta,
          !Utils.isEmpty(smtpServerField),
          "MailValidatorMeta.CheckResult.SmtpServerFieldOk",
          "MailValidatorMeta.CheckResult.SmtpServerFieldMissing");
    }

    if (input.length > 0) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "MailValidatorMeta.CheckResult.ReceivingInput"),
              transformMeta));
    } else {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "MailValidatorMeta.CheckResult.NoInputReceived"),
              transformMeta));
    }
  }

  private static void addCheck(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      boolean ok,
      String okKey,
      String errorKey) {
    remarks.add(
        new CheckResult(
            ok ? ICheckResult.TYPE_RESULT_OK : ICheckResult.TYPE_RESULT_ERROR,
            BaseMessages.getString(PKG, ok ? okKey : errorKey),
            transformMeta));
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }
}
