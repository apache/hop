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
package org.apache.hop.pipeline.transforms.javafilter;

import java.util.List;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.ITransformIOMeta;
import org.apache.hop.pipeline.transform.TransformIOMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transform.stream.IStream;
import org.apache.hop.pipeline.transform.stream.IStream.StreamType;
import org.apache.hop.pipeline.transform.stream.Stream;
import org.apache.hop.pipeline.transform.stream.StreamIcon;

/** Contains the meta-data for the java filter transform: calculates conditions using Janino */
@Transform(
    id = "JavaFilter",
    image = "javafilter.svg",
    name = "i18n::JavaFilter.Name",
    description = "i18n::JavaFilter.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Flow",
    keywords = "i18n::JavaFilterMeta.keyword",
    documentationUrl = "/pipeline/transforms/javafilter.html")
public class JavaFilterMeta extends BaseTransformMeta<JavaFilter, JavaFilterData> {
  private static final Class<?> PKG = JavaFilterMeta.class;

  /** The formula calculations to be performed */
  @HopMetadataProperty(
      key = "condition",
      injectionKeyDescription = "JavaFilterMeta.Injection.Condition")
  private String condition;

  @HopMetadataProperty(
      key = "send_true_to",
      injectionKeyDescription = "JavaFilterMeta.Injection.TrueTransform")
  private String trueTransform;

  @HopMetadataProperty(
      key = "send_false_to",
      injectionKeyDescription = "JavaFilterMeta.Injection.FalseTransform")
  private String falseTransform;

  public String getTrueTransform() {
    return trueTransform;
  }

  public void setTrueTransform(String trueTransform) {
    this.trueTransform = trueTransform;
  }

  public String getFalseTransform() {
    return falseTransform;
  }

  public void setFalseTransform(String falseTransform) {
    this.falseTransform = falseTransform;
  }

  public JavaFilterMeta() {
    super(); // allocate BaseTransformMeta
  }

  public String getCondition() {
    return condition;
  }

  public void setCondition(String condition) {
    this.condition = condition;
  }

  /**
   * A new transform starts with a condition that compiles and runs on any stream, in the shape of
   * the if-else it stands for. The dialog and the documentation say what to replace it with.
   */
  public static final String DEFAULT_CONDITION = "true ? true : false";

  @Override
  public void setDefault() {
    condition = DEFAULT_CONDITION;
  }

  @Override
  public void convertIOMetaToTransformNames() {
    trueTransform = getTargetName(0);
    falseTransform = getTargetName(1);
  }

  /**
   * The name of a target: 0 for the rows that match, 1 for the others. A target that isn't in the
   * pipeline keeps the name it has in the metadata, so that it can be reported.
   *
   * @return the name, empty when there is no target
   */
  String getTargetName(int index) {
    IStream stream = getTransformIOMeta().getTargetStreams().get(index);
    return Const.NVL(
        stream.getTransformName(), Const.NVL(index == 0 ? trueTransform : falseTransform, ""));
  }

  /**
   * The hop to a target is removed, or the target itself: rows can't go there anymore. Without this
   * the name of a deleted transform stays in the metadata.
   */
  @Override
  public boolean cleanAfterHopFromRemove(TransformMeta toTransform) {
    if (toTransform == null) {
      return false;
    }
    // A target can be renamed: the targets are looked up by these names next
    convertIOMetaToTransformNames();
    List<IStream> streams = getTransformIOMeta().getTargetStreams();
    boolean changed = false;
    if (toTransform.getName().equalsIgnoreCase(trueTransform)) {
      trueTransform = "";
      streams.get(0).setTransformMeta(null);
      changed = true;
    }
    if (toTransform.getName().equalsIgnoreCase(falseTransform)) {
      falseTransform = "";
      streams.get(1).setTransformMeta(null);
      changed = true;
    }
    return changed;
  }

  @Override
  public void searchInfoAndTargetTransforms(List<TransformMeta> transforms) {
    List<IStream> streams = getTransformIOMeta().getTargetStreams();
    streams.get(0).setTransformMeta(TransformMeta.findTransform(transforms, trueTransform));
    streams.get(1).setTransformMeta(TransformMeta.findTransform(transforms, falseTransform));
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

    String trueTarget = getTargetName(0);
    String falseTarget = getTargetName(1);

    if (!Utils.isEmpty(trueTarget) && !Utils.isEmpty(falseTarget)) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.BothTrueAndFalseTransformSpecified"),
              transformMeta);
      remarks.add(cr);
    } else if (Utils.isEmpty(trueTarget) && Utils.isEmpty(falseTarget)) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.NeitherTrueAndFalseTransformSpecified"),
              transformMeta);
      remarks.add(cr);
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.PlsSpecifyBothTrueAndFalseTransform"),
              transformMeta);
      remarks.add(cr);
    }

    if (!Utils.isEmpty(trueTarget)) {
      int trueTargetIdx = Const.indexOfString(trueTarget, output);
      if (trueTargetIdx < 0) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(
                    PKG, "JavaFilterMeta.CheckResult.TargetTransformInvalid", "true", trueTarget),
                transformMeta);
        remarks.add(cr);
      }
    }

    if (!Utils.isEmpty(falseTarget)) {
      int falseTargetIdx = Const.indexOfString(falseTarget, output);
      if (falseTargetIdx < 0) {
        cr =
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(
                    PKG, "JavaFilterMeta.CheckResult.TargetTransformInvalid", "false", falseTarget),
                transformMeta);
        remarks.add(cr);
      }
    }

    if (Utils.isEmpty(condition)) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "JavaFilterMeta.CheckResult.NoConditionSpecified"),
              transformMeta);
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "JavaFilterMeta.CheckResult.ConditionSpecified"),
              transformMeta);
    }
    remarks.add(cr);

    // Look up fields in the input stream <prev>
    if (prev != null && !prev.isEmpty()) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.TransformReceivingFields", prev.size() + ""),
              transformMeta);
      remarks.add(cr);

      // What fields are used in the condition?
      // TODO: verify condition, parse it
      //
    } else {
      errorMessage =
          BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.CouldNotReadFieldsFromPreviousTransform")
              + Const.CR;
      cr = new CheckResult(ICheckResult.TYPE_RESULT_ERROR, errorMessage, transformMeta);
      remarks.add(cr);
    }

    // See if we have input streams leading to this transform!
    if (input.length > 0) {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.TransformReceivingInfoFromOtherTransforms"),
              transformMeta);
      remarks.add(cr);
    } else {
      cr =
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG, "JavaFilterMeta.CheckResult.NoInputReceivedFromOtherTransforms"),
              transformMeta);
      remarks.add(cr);
    }
  }

  /** Returns the Input/Output metadata for this transform. */
  @Override
  public ITransformIOMeta getTransformIOMeta() {
    ITransformIOMeta ioMeta = super.getTransformIOMeta(false);
    if (ioMeta == null) {

      ioMeta = new TransformIOMeta(true, true, false, false, false, false);

      ioMeta.addStream(
          new Stream(
              StreamType.TARGET,
              null,
              BaseMessages.getString(PKG, "JavaFilterMeta.InfoStream.True.Description"),
              StreamIcon.TRUE,
              null));
      ioMeta.addStream(
          new Stream(
              StreamType.TARGET,
              null,
              BaseMessages.getString(PKG, "JavaFilterMeta.InfoStream.False.Description"),
              StreamIcon.FALSE,
              null));
      setTransformIOMeta(ioMeta);
    }

    return ioMeta;
  }

  @Override
  public void resetTransformIoMeta() {
    // ignore reset
  }

  @Override
  public boolean excludeFromCopyDistributeVerification() {
    return true;
  }
}
