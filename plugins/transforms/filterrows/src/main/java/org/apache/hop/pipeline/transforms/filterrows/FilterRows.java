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

package org.apache.hop.pipeline.transforms.filterrows;

import java.util.List;
import java.util.Map;
import org.apache.hop.core.Condition;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineHopMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;

/** Filters input rows base on conditions. */
public class FilterRows extends BaseTransform<FilterRowsMeta, FilterRowsData> {

  private static final Class<?> PKG = FilterRowsMeta.class;

  public FilterRows(
      TransformMeta transformMeta,
      FilterRowsMeta meta,
      FilterRowsData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private boolean keepRow(IRowMeta rowMeta, Object[] row) throws HopException {
    try {
      // Each transform copy owns its condition and evaluates it on its pipeline worker.
      return data.condition.evaluate(rowMeta, row);
    } catch (Exception e) {
      String message =
          BaseMessages.getString(
              PKG, "FilterRows.Exception.UnexpectedErrorFoundInEvaluationFuction");
      logError(message);
      logError(
          BaseMessages.getString(PKG, "FilterRows.Log.ErrorOccurredForRow")
              + rowMeta.getString(row));
      logError(Const.getStackTracker(e));
      throw new HopException(message, e);
    }
  }

  @Override
  public boolean processRow() throws HopException {
    Object[] r = getRow(); // Get next usable row from input rowset(s)!
    if (r == null) {
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;

      data.outputRowMeta = getInputRowMeta().clone();
      // getFields() clears sortedDescending on the condition fields, or the comparisons would be
      // inverted. Do that on a private copy: getInputRowMeta() is shared with the hop.
      data.conditionRowMeta = getInputRowMeta().clone();
      meta.getFields(data.conditionRowMeta, getTransformName(), null, null, this, metadataProvider);

      // if filter refers to non-existing fields, throw exception
      checkNonExistingFields();
      // The runtime condition and its metadata snapshot are private to this transform copy.
      data.condition.prepareFieldPositions(data.conditionRowMeta);

      // Cache the position of the IRowSet for the output.
      //
      if (data.chosesTargetTransforms) {
        List<IStream> targetStreams = meta.getTransformIOMeta().getTargetStreams();
        if (!Utils.isEmpty(targetStreams.get(0).getTransformName())) {
          TransformMeta to = targetStreams.get(0).getTransformMeta();
          PipelineHopMeta hop = getPipelineMeta().findPipelineHop(getTransformMeta(), to);
          if (hop != null && hop.isEnabled()) {
            data.trueRowSet = findOutputRowSet(getTransformName(), getCopy(), to.getName(), 0);
            if (data.trueRowSet == null) {
              throw new HopException(
                  BaseMessages.getString(
                      PKG,
                      "FilterRows.Log.TargetTransformInvalid",
                      targetStreams.get(0).getTransformName()));
            }
          }
        } else {
          data.trueRowSet = null;
        }

        if (!Utils.isEmpty(targetStreams.get(1).getTransformName())) {
          TransformMeta to = targetStreams.get(1).getTransformMeta();
          PipelineHopMeta hop = getPipelineMeta().findPipelineHop(getTransformMeta(), to);
          if (hop != null && hop.isEnabled()) {
            data.falseRowSet = findOutputRowSet(getTransformName(), getCopy(), to.getName(), 0);
            if (data.falseRowSet == null) {
              throw new HopException(
                  BaseMessages.getString(
                      PKG,
                      "FilterRows.Log.TargetTransformInvalid",
                      targetStreams.get(1).getTransformName()));
            }
          }
        } else {
          data.falseRowSet = null;
        }
      }
    }

    boolean keep = keepRow(data.conditionRowMeta, r); // Keep this row?
    if (!data.chosesTargetTransforms) {
      if (keep) {
        putRow(data.outputRowMeta, r); // copy row to output rowset(s)
      }
    } else {
      if (keep) {
        if (data.trueRowSet != null) {
          if (isRowLevel()) {
            logRowlevel(
                "Sending row to true  :"
                    + data.trueTransformName
                    + " : "
                    + getInputRowMeta().getString(r));
          }
          putRowTo(data.outputRowMeta, r, data.trueRowSet);
        }
      } else {
        if (data.falseRowSet != null) {
          if (isRowLevel()) {
            logRowlevel(
                "Sending row to false :"
                    + data.falseTransformName
                    + " : "
                    + getInputRowMeta().getString(r));
          }
          putRowTo(data.outputRowMeta, r, data.falseRowSet);
        }
      }
    }

    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "FilterRows.Log.LineNumber") + getLinesRead());
    }

    return true;
  }

  @Override
  public boolean init() {
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.transform.filter.true_target_configured",
                !Utils.isEmpty(meta.getTrueTransformName()),
                "hop.transform.filter.false_target_configured",
                !Utils.isEmpty(meta.getFalseTransformName())));

    if (super.init()) {
      data.condition = meta.getCondition().clone();
      resolveVariables(data.condition);
      data.condition.clearFieldPositions();

      List<IStream> targetStreams = meta.getTransformIOMeta().getTargetStreams();
      data.trueTransformName = targetStreams.get(0).getTransformName();
      data.falseTransformName = targetStreams.get(1).getTransformName();

      data.chosesTargetTransforms =
          targetStreams.get(0).getTransformMeta() != null
              || targetStreams.get(1).getTransformMeta() != null;
      return targetExists("true", meta.getTrueTransformName())
          && targetExists("false", meta.getFalseTransformName());
    }
    return false;
  }

  /**
   * A target that isn't in the pipeline, such as a deleted transform, would silently lose the rows
   * that go to it. A target that isn't set, or that has a disabled hop, drops them on purpose.
   */
  private boolean targetExists(String outcome, String targetName) {
    if (Utils.isEmpty(targetName) || getPipelineMeta().findTransform(targetName) != null) {
      return true;
    }
    logError(
        BaseMessages.getString(PKG, "FilterRows.Log.TargetTransformMissing", outcome, targetName));
    return false;
  }

  void resolveVariables(Condition condition) {
    if (condition.isAtomic()) {
      Condition.CValue rightValue = condition.getRightValue();
      if (rightValue != null && rightValue.getText() != null) {
        rightValue.setText(resolve(rightValue.getText()));
      }
    } else {
      for (int i = 0; i < condition.nrConditions(); i++) {
        resolveVariables(condition.getCondition(i));
      }
    }
  }

  protected void checkNonExistingFields() throws HopException {
    List<String> orphanFields = meta.getOrphanFields(meta.getCondition(), getInputRowMeta());
    if (!Utils.isEmpty(orphanFields)) {
      String fields = "";
      boolean first = true;
      for (String field : orphanFields) {
        if (!first) {
          fields += ", ";
        }
        fields += "'" + field + "'";
        first = false;
      }
      String errorMsg =
          BaseMessages.getString(
              PKG, "FilterRows.CheckResult.FieldsNotFoundFromPreviousTransform", fields);
      throw new HopException(errorMsg);
    }
  }
}
