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

package org.apache.hop.templates.engine;

import com.google.gson.GsonBuilder;
import com.google.gson.JsonParser;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.DescribedVariable;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.templates.metadata.AppliedTemplate;
import org.apache.hop.templates.metadata.AppliedTemplateFile;
import org.apache.hop.templates.metadata.AppliedTemplateVariable;
import org.apache.hop.templates.model.TemplateDescriptor;
import org.apache.hop.templates.model.VariableScope;

/**
 * Carries out a {@link TemplatePlan}: files first, then variables, requirements and the record of
 * the added template. When anything fails, the target undoes everything and the error is thrown.
 */
public class TemplateApplier {

  public AppliedTemplate apply(TemplatePlan plan, ITemplateTarget target) throws HopException {
    if (!plan.isApplicable()) {
      throw new HopException(
          "The template cannot be added: " + String.join("; ", plan.getErrors()));
    }
    try {
      AppliedTemplate record = applyChanges(plan, target);
      target.commit();
      return record;
    } catch (Exception e) {
      target.rollback();
      throw e instanceof HopException he
          ? he
          : new HopException("Unable to add the template; nothing was changed", e);
    }
  }

  private AppliedTemplate applyChanges(TemplatePlan plan, ITemplateTarget target)
      throws HopException {
    TemplatePackage templatePackage = plan.getTemplatePackage();
    TemplateDescriptor descriptor = templatePackage.getDescriptor();
    AppliedTemplate record = new AppliedTemplate(descriptor.getId());

    for (PlannedFile file : plan.getFiles()) {
      if (!file.getAction().writes()) {
        continue;
      }
      try (InputStream in = HopVfs.getInputStream(templatePackage.resolve(file.getSource()))) {
        target.writeFile(file.getTarget(), in);
      } catch (HopException e) {
        throw e;
      } catch (Exception e) {
        throw new HopException("Unable to copy " + file.getSource(), e);
      }
      record.getFiles().add(new AppliedTemplateFile(file.getTarget(), file.getSha256()));
    }
    target.filesWritten();

    List<DescribedVariable> projectVariables = new ArrayList<>();
    List<DescribedVariable> environmentVariables = new ArrayList<>();
    for (PlannedVariable variable : plan.getVariables()) {
      if (variable.getAction() == PlannedVariable.Action.NOT_SET) {
        continue;
      }
      record
          .getVariables()
          .add(new AppliedTemplateVariable(variable.getName(), variable.getScope().yamlValue()));
      if (variable.getAction() != PlannedVariable.Action.SET) {
        continue;
      }
      DescribedVariable value =
          new DescribedVariable(variable.getName(), variable.getValue(), variable.getDescription());
      if (variable.getScope() == VariableScope.PROJECT) {
        projectVariables.add(value);
      } else {
        environmentVariables.add(value);
      }
    }
    target.setProjectVariables(projectVariables);
    if (plan.getEnvironment() != null) {
      target.setEnvironmentVariables(plan.getEnvironment(), environmentVariables);
    }
    if (plan.getRequirements() != null) {
      target.setRequirements(plan.getRequirements());
    }

    record.setTitle(descriptor.getTitle());
    record.setVersion(descriptor.getVersion());
    record.setType(descriptor.getType().getCode());
    record.setFolder(plan.getFolder());
    record.setCatalogId(plan.getOptions().getCatalogId());
    record.setCatalogUrl(plan.getOptions().getCatalogUrl());
    record.setEulaVersion(plan.getOptions().getEulaVersion());
    record.setAppliedOn(Instant.now().truncatedTo(ChronoUnit.SECONDS).toString());
    String path =
        target.getMetadataFolder()
            + "/"
            + TemplatePlanner.RECORD_FOLDER
            + "/"
            + descriptor.getId()
            + ".json";
    target.writeFile(path, new ByteArrayInputStream(toJson(record)));
    return record;
  }

  /** The record in the same format Hop's metadata serializer writes. */
  static byte[] toJson(AppliedTemplate record) throws HopException {
    JsonMetadataParser<AppliedTemplate> parser =
        new JsonMetadataParser<>(AppliedTemplate.class, new MemoryMetadataProvider());
    String json = parser.getJsonObject(record).toJSONString();
    String pretty =
        new GsonBuilder().setPrettyPrinting().create().toJson(JsonParser.parseString(json));
    return pretty.getBytes(StandardCharsets.UTF_8);
  }
}
