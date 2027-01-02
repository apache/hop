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

package org.apache.hop.pipeline.transforms.formula;

import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.StringUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.api.IDeclaresTransformLogic;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.InlineChainingCost;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.formula.config.FormulaConfig;
import org.apache.hop.pipeline.transforms.formula.fast.FastFormulaCompiler;

@Transform(
    id = "Formula",
    image = "formula.svg",
    name = "i18n::Formula.name",
    description = "i18n::Formula.description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Scripting",
    keywords = "i18n::Formula.keywords",
    documentationUrl = "/pipeline/transforms/formula.html")
@Getter
@Setter
public class FormulaMeta extends BaseTransformMeta<Formula, FormulaData>
    implements IDeclaresTransformLogic {

  @Override
  public boolean supportsInlineChaining() {
    return true;
  }

  private static final int LIGHT_INLINE_WORK_LIMIT = 4;
  private static final int MODERATE_INLINE_WORK_LIMIT = 10;

  @Override
  public InlineChainingCost estimateInlineChainingCost(final IVariables variables) {
    if (formulas == null) {
      return InlineChainingCost.HEAVY;
    }
    if (formulas.isEmpty()) {
      return InlineChainingCost.LIGHT;
    }
    if (!FormulaConfig.isFastPathEnabled()
        || (variables != null
            && !Const.toBoolean(
                variables.getVariable(FastFormulaCompiler.FAST_PATH_VARIABLE, "Y")))) {
      return InlineChainingCost.HEAVY;
    }
    int work = 0;
    for (final var formula : formulas) {
      if (formula == null || formula.getFormula() == null) {
        return InlineChainingCost.HEAVY;
      }
      final var expression =
          variables == null ? formula.getFormula() : variables.resolve(formula.getFormula());
      if (Utils.isEmpty(expression) || StringUtil.containsVariableToken(expression)) {
        return InlineChainingCost.HEAVY;
      }
      final int expressionWork = FastFormulaCompiler.estimateInlineWork(expression);
      if (expressionWork < 0) {
        return InlineChainingCost.HEAVY;
      }
      // Each result also incurs per-row conversion and storage overhead.
      work += 1 + expressionWork;
      if (work > MODERATE_INLINE_WORK_LIMIT) {
        return InlineChainingCost.HEAVY;
      }
    }
    return work <= LIGHT_INLINE_WORK_LIMIT ? InlineChainingCost.LIGHT : InlineChainingCost.MODERATE;
  }

  /** The formula calculations to be performed */
  @HopMetadataProperty(
      groupKey = "formulas",
      key = "formula",
      injectionGroupDescription = "FormulaMeta.Injection.Formulas",
      injectionKeyDescription = "FormulaMeta.Injection.Formula")
  private List<FormulaMetaFunction> formulas;

  public FormulaMeta() {
    super();
    formulas = new ArrayList<>();
  }

  public FormulaMeta(FormulaMeta m) {
    this();
    for (FormulaMetaFunction formula : m.formulas) {
      this.formulas.add(new FormulaMetaFunction(formula));
    }
  }

  @Override
  public boolean supportsErrorHandling() {
    // Rows for which a formula can not be calculated can be diverted instead of stopping the
    // pipeline.
    return true;
  }

  @Override
  public void getFields(
      IRowMeta row,
      String name,
      IRowMeta[] info,
      TransformMeta nextStep,
      IVariables space,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    for (FormulaMetaFunction formula : formulas) {
      if (Utils.isEmpty(formula.getReplaceField())) {
        // Not replacing a field.
        if (!Utils.isEmpty(formula.getFieldName())) {
          // It's a new field!

          try {
            IValueMeta v =
                ValueMetaFactory.createValueMeta(formula.getFieldName(), formula.getValueType());
            v.setLength(formula.getValueLength(), formula.getValuePrecision());
            v.setOrigin(name);
            row.addValueMeta(v);
          } catch (Exception e) {
            throw new HopTransformException(e);
          }
        }
      } else {
        // Replacing a field
        int index = row.indexOfValue(formula.getReplaceField());
        if (index < 0) {
          throw new HopTransformException(
              "Unknown field specified to replace with a formula result: ["
                  + formula.getReplaceField()
                  + "]");
        }
        // Change the data type etc.
        //
        IValueMeta v = row.getValueMeta(index).clone();
        v.setLength(formula.getValueLength(), formula.getValuePrecision());
        v.setOrigin(name);
        row.setValueMeta(index, v); // replace it
      }
    }
  }

  /** Each formula, with the field it calculates or replaces. */
  @Override
  public List<FieldLogic> transformLogic(IVariables variables) {
    List<FieldLogic> logic = new ArrayList<>();
    for (FormulaMetaFunction formula : formulas) {
      String field =
          Utils.isEmpty(formula.getReplaceField())
              ? formula.getFieldName()
              : formula.getReplaceField();
      if (!Utils.isEmpty(field) && !Utils.isEmpty(formula.getFormula())) {
        logic.add(new FieldLogic(field, "formula", formula.getFormula()));
      }
    }
    return logic;
  }
}
