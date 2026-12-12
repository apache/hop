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

import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.mail.common.validation.MailAddressValidator;
import org.apache.hop.mail.common.validation.MailValidationLevel;
import org.apache.hop.mail.common.validation.MailValidationResult;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Validates the email address in a field of each row. */
public class MailValidator extends BaseTransform<MailValidatorMeta, MailValidatorData> {

  private static final Class<?> PKG = MailValidatorMeta.class;

  public MailValidator(
      TransformMeta transformMeta,
      MailValidatorMeta meta,
      MailValidatorData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  @Override
  public boolean init() {
    if (!super.init()) {
      return false;
    }
    if (Utils.isEmpty(resolve(meta.getResultFieldName()))) {
      logError(BaseMessages.getString(PKG, "MailValidator.Error.ResultFieldMissing"));
      return false;
    }
    if (Utils.isEmpty(meta.getEmailField())) {
      logError(BaseMessages.getString(PKG, "MailValidator.Error.EmailFieldMissing"));
      return false;
    }
    if (meta.isResultAsString()) {
      data.validMessage = resolve(meta.getEmailValidMessage());
      data.notValidMessage = resolve(meta.getEmailNotValidMessage());
      if (Utils.isEmpty(data.validMessage)) {
        logError(BaseMessages.getString(PKG, "MailValidator.Error.ValidMessageMissing"));
        return false;
      }
      if (Utils.isEmpty(data.notValidMessage)) {
        logError(BaseMessages.getString(PKG, "MailValidator.Error.NotValidMessageMissing"));
        return false;
      }
    }

    MailValidationLevel level = meta.getEffectiveValidationLevel();
    if (level == MailValidationLevel.MAILBOX && meta.isSmtpServerFromField()) {
      if (Utils.isEmpty(smtpServerFieldName())) {
        logError(BaseMessages.getString(PKG, "MailValidator.Error.SmtpServerFieldMissing"));
        return false;
      }
    } else if (level == MailValidationLevel.MAILBOX) {
      data.smtpServer = resolve(meta.getSmtpServer());
    }

    try {
      data.validator =
          new MailAddressValidator(
              getLogChannel(),
              level,
              resolve(meta.getEmailSender()),
              resolve(meta.getHeloName()),
              Const.toInt(resolve(meta.getTimeout()), 0));
    } catch (IllegalArgumentException e) {
      logError(e.getMessage());
      return false;
    }
    return true;
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] row = getRow();
    if (row == null) {
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      data.inputFieldCount = getInputRowMeta().size();
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
      data.writeErrors = !Utils.isEmpty(resolve(meta.getErrorsFieldName()));
      data.writeStatus = !Utils.isEmpty(resolve(meta.getStatusFieldName()));

      data.emailFieldIndex = fieldIndex(meta.getEmailField());
      if (meta.getEffectiveValidationLevel() == MailValidationLevel.MAILBOX
          && meta.isSmtpServerFromField()) {
        data.smtpServerFieldIndex = fieldIndex(smtpServerFieldName());
      }
    }

    try {
      String address = getInputRowMeta().getString(row, data.emailFieldIndex);
      String smtpServer =
          data.smtpServerFieldIndex >= 0
              ? getInputRowMeta().getString(row, data.smtpServerFieldIndex)
              : data.smtpServer;

      MailValidationResult result = data.validator.validate(address, smtpServer);
      boolean valid = result.isValid(meta.isUnknownIsValid());

      Object[] outputRow = RowDataUtil.resizeArray(row, data.outputRowMeta.size());
      int index = data.inputFieldCount;
      if (meta.isResultAsString()) {
        outputRow[index++] = valid ? data.validMessage : data.notValidMessage;
      } else {
        outputRow[index++] = valid;
      }
      if (data.writeErrors) {
        outputRow[index++] = result.message();
      }
      if (data.writeStatus) {
        outputRow[index] = result.status().name();
      }

      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(
                PKG,
                "MailValidator.Log.Result",
                address,
                result.status().name(),
                result.message()));
      }
      putRow(data.outputRowMeta, outputRow);
    } catch (HopException e) {
      if (!getTransformMeta().isDoingErrorHandling()) {
        throw e;
      }
      putError(getInputRowMeta(), row, 1, e.toString(), meta.getEmailField(), "MailValidator001");
    }
    return true;
  }

  @Override
  public void dispose() {
    if (data.validator != null) {
      data.validator.close();
      data.validator = null;
    }
    super.dispose();
  }

  /**
   * The field holding the mail server. The Kettle step read the field name from the server setting,
   * so an older transform that only filled in that one still works.
   */
  private String smtpServerFieldName() {
    String fieldName = resolve(meta.getSmtpServerField());
    return Utils.isEmpty(fieldName) ? resolve(meta.getSmtpServer()) : fieldName;
  }

  private int fieldIndex(String fieldName) throws HopException {
    int index = getInputRowMeta().indexOfValue(fieldName);
    if (index < 0) {
      throw new HopException(
          BaseMessages.getString(PKG, "MailValidator.Error.FieldNotFound", fieldName));
    }
    return index;
  }
}
