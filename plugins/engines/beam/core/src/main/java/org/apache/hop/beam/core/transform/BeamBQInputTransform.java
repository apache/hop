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

package org.apache.hop.beam.core.transform;

import com.google.api.services.bigquery.model.TableReference;
import com.google.api.services.bigquery.model.TableRow;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryOptions;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PBegin;
import org.apache.beam.sdk.values.PCollection;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.beam.core.BeamHop;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.coder.HopRowCoder;
import org.apache.hop.beam.core.fn.BQTableRowToHopFn;
import org.apache.hop.core.exception.HopRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class BeamBQInputTransform extends PTransform<PBegin, PCollection<HopRow>> {

  // These non-transient privates get serialized to spread across nodes
  //
  private String transformName;
  private String projectId;
  private String datasetId;
  private String tableId;
  private String query;
  private String queryLocation;
  private boolean skippingQueryValidation;
  private String rowMetaJson;
  private List<String> columnNames;

  // Log and count errors.
  private static final Logger LOG = LoggerFactory.getLogger(BeamBQInputTransform.class);
  private static final Counter numErrors = Metrics.counter("main", "BeamBQInputError");

  public BeamBQInputTransform() {}

  public BeamBQInputTransform(
      @Nullable String name,
      String transformName,
      String projectId,
      String datasetId,
      String tableId,
      String query,
      String queryLocation,
      boolean skippingQueryValidation,
      String rowMetaJson,
      List<String> columnNames) {
    super(name);
    this.transformName = transformName;
    this.projectId = projectId;
    this.datasetId = datasetId;
    this.tableId = tableId;
    this.query = query;
    this.queryLocation = queryLocation;
    this.skippingQueryValidation = skippingQueryValidation;
    this.rowMetaJson = rowMetaJson;
    this.columnNames = new ArrayList<>(columnNames);
  }

  @Override
  public PCollection<HopRow> expand(PBegin input) {
    try {
      // Only initialize once on this node/vm
      //
      BeamHop.init();

      TableReference tableReference = new TableReference();
      if (StringUtils.isNotEmpty(projectId)) {
        tableReference.setProjectId(projectId);
      }
      tableReference.setDatasetId(datasetId);
      tableReference.setTableId(tableId);

      // readTableRows() and not read(parseFn): see BQTableRowToHopFn
      //
      BigQueryIO.TypedRead<TableRow> bqTypedRead;

      if (StringUtils.isEmpty(query)) {
        // Standard SQL applies to a query only: Beam refuses it on a table read
        bqTypedRead = BigQueryIO.readTableRows().from(tableReference);
      } else {
        bqTypedRead = BigQueryIO.readTableRows().fromQuery(query).usingStandardSql();
        applyQueryProject(input.getPipeline().getOptions(), projectId, transformName);

        // #2416: let the caller point at a specific BigQuery dataset location and skip validation
        // for a query that is not registered when the job is submitted.
        if (StringUtils.isNotEmpty(queryLocation)) {
          bqTypedRead = bqTypedRead.withQueryLocation(queryLocation);
        }
        if (skippingQueryValidation) {
          bqTypedRead = bqTypedRead.withoutValidation();
        }
      }

      return input
          .apply(transformName + " (read)", bqTypedRead)
          .apply(
              transformName + " (to Hop)",
              ParDo.of(new BQTableRowToHopFn(transformName, rowMetaJson, columnNames)))
          .setCoder(new HopRowCoder());

    } catch (Exception e) {
      numErrors.inc();
      LOG.error("Error in beam input transform", e);
      throw new HopRuntimeException("Error in beam input transform", e);
    }
  }

  /**
   * Beam runs a query (its dry run, the query job and the temporary dataset) in the pipeline's
   * BigQuery project, {@link BigQueryOptions#getBigQueryProject()}, or else its Google Cloud
   * project. A read has no project of its own. When neither is known, the query runs in the Project
   * ID of this transform: without it the query fails with "Required parameter projectId must be
   * specified". A project the run configuration or the environment provides is kept.
   *
   * @return the project the query runs in, null if none is known
   */
  @SuppressWarnings("java:S2583") // the option is null when it is not set
  static String applyQueryProject(PipelineOptions options, String projectId, String transformName) {
    BigQueryOptions bqOptions = options.as(BigQueryOptions.class);
    String queryProject = bqOptions.getBigQueryProject();
    if (queryProject == null) {
      queryProject = bqOptions.getProject();
    }
    if (StringUtils.isEmpty(projectId)) {
      return queryProject;
    }
    if (StringUtils.isEmpty(queryProject)) {
      bqOptions.setBigQueryProject(projectId);
      LOG.info(
          "BigQuery input '{}' runs its query in project '{}', its Project ID",
          transformName,
          projectId);
      return projectId;
    }
    if (!queryProject.equals(projectId)) {
      LOG.warn(
          "BigQuery input '{}' runs its query in project '{}' of the pipeline, not in its Project"
              + " ID '{}'",
          transformName,
          queryProject,
          projectId);
    }
    return queryProject;
  }
}
