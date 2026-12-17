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

import com.fasterxml.jackson.core.JsonParser;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import lombok.Getter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.metadata.serializer.json.JsonMetadataParser;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.templates.metadata.AppliedTemplate;
import org.apache.hop.templates.metadata.AppliedTemplateFile;

/** A template added to a project, and which of its files changed since. */
@Getter
public class TemplateStatus {

  private final String id;
  private final String version;
  private final String catalogId;
  private final String appliedOn;

  /** Files whose content differs from what the template added. */
  private final List<String> changedFiles = new ArrayList<>();

  /** Files the template added that are gone. */
  private final List<String> missingFiles = new ArrayList<>();

  private TemplateStatus(AppliedTemplate record) {
    this.id = record.getName();
    this.version = record.getVersion();
    this.catalogId = record.getCatalogId();
    this.appliedOn = record.getAppliedOn();
  }

  /** The templates added to a target, in the order of their ids. */
  public static List<TemplateStatus> of(ITemplateTarget target) throws HopException {
    String folder = target.getMetadataFolder() + "/" + TemplatePlanner.RECORD_FOLDER;
    List<TemplateStatus> statuses = new ArrayList<>();
    for (String name : target.listFiles(folder)) {
      if (!name.endsWith(".json")) {
        continue;
      }
      AppliedTemplate record;
      try (InputStream in = target.readFile(folder + "/" + name)) {
        if (in == null) {
          continue;
        }
        record = read(in);
      } catch (HopException e) {
        throw e;
      } catch (Exception e) {
        throw new HopException("Unable to read " + folder + "/" + name, e);
      }
      if (record.getName() == null) {
        record.setName(name.substring(0, name.length() - ".json".length()));
      }
      TemplateStatus status = new TemplateStatus(record);
      for (AppliedTemplateFile file : record.getFiles()) {
        String sha256 = target.sha256(file.getPath());
        if (sha256 == null) {
          status.missingFiles.add(file.getPath());
        } else if (!sha256.equals(file.getSha256())) {
          status.changedFiles.add(file.getPath());
        }
      }
      statuses.add(status);
    }
    return statuses;
  }

  /** Read a record written by {@link TemplateApplier}. */
  public static AppliedTemplate read(InputStream in) throws HopException {
    try (JsonParser jsonParser = HopJson.newFactory().createParser(in)) {
      jsonParser.nextToken();
      return new JsonMetadataParser<>(AppliedTemplate.class, new MemoryMetadataProvider())
          .loadJsonObject(AppliedTemplate.class, jsonParser);
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to read the record of an added template", e);
    }
  }
}
