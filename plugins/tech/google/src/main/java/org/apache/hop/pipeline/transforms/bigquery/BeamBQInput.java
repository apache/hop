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

package org.apache.hop.pipeline.transforms.bigquery;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.TableResult;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * Local-engine implementation of the BigQuery Input transform: runs the query, or a query over the
 * table, as a BigQuery job in the transform's Project ID and passes the result rows on.
 */
public class BeamBQInput extends BaseTransform<BeamBQInputMeta, BeamBQInputData> {

  public BeamBQInput(
      TransformMeta transformMeta,
      BeamBQInputMeta meta,
      BeamBQInputData data,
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
    data.bigquery = BQClient.create(resolve(meta.getProjectId()));
    return true;
  }

  @Override
  public boolean processRow() throws HopException {

    if (meta.getFields().isEmpty()) {
      throw new HopException(
          "BigQuery input '" + getTransformName() + "' has no return fields: use Get fields");
    }

    // Calculate output fields...
    //
    data.outputRowMeta = new RowMeta();
    meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

    // Pre-calculate field types...
    //
    int[] fieldTypes = new int[meta.getFields().size()];
    for (int i = 0; i < fieldTypes.length; i++) {
      BQField field = meta.getFields().get(i);
      fieldTypes[i] = ValueMetaFactory.getIdForValueMeta(field.getHopType());
      if (fieldTypes[i] == IValueMeta.TYPE_NONE) {
        throw new HopException("Unable to find Hop data type for return field: " + field);
      }
    }

    String query = buildQuery();
    QueryJobConfiguration queryConfig =
        QueryJobConfiguration.newBuilder(query).setUseLegacySql(false).build();
    JobId.Builder jobId = JobId.newBuilder().setJob(UUID.randomUUID().toString());
    String location = resolve(meta.getQueryLocation());
    if (StringUtils.isNotEmpty(meta.getQuery()) && StringUtils.isNotEmpty(location)) {
      jobId.setLocation(location);
    }
    data.jobId = jobId.build();
    if (isDetailed()) {
      logDetailed("Running BigQuery job " + data.jobId.getJob() + ": " + query);
    }

    try {
      data.queryJob =
          data.bigquery.create(JobInfo.newBuilder(queryConfig).setJobId(data.jobId).build());
      data.queryJob = data.queryJob.waitFor();
      checkJob(data.queryJob);

      TableResult result = data.queryJob.getQueryResults();
      FieldList schema = result.getSchema().getFields();
      Field[] bqFields = new Field[fieldTypes.length];
      for (int i = 0; i < bqFields.length; i++) {
        bqFields[i] = findField(schema, meta.getFields().get(i).getName());
      }

      for (FieldValueList row : result.iterateAll()) {
        incrementLinesInput();

        Object[] outputRow = RowDataUtil.allocateRowData(data.outputRowMeta.size());
        for (int i = 0; i < bqFields.length; i++) {
          Field bqField = bqFields[i];
          outputRow[i] =
              BQValues.toHop(
                  fieldTypes[i],
                  toJsonValue(row.get(bqField.getName()), bqField),
                  bqField.getName());
        }
        putRow(data.outputRowMeta, outputRow);

        if (isStopped()) {
          break;
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("BigQuery job was interrupted", e);
    }

    setOutputDone();
    return false;
  }

  /** The query of the transform, or a query over its table that selects the return fields. */
  private String buildQuery() throws HopException {
    if (StringUtils.isNotEmpty(meta.getQuery())) {
      return resolve(meta.getQuery());
    }
    String dataset = resolve(meta.getDatasetId());
    String table = resolve(meta.getTableId());
    if (StringUtils.isEmpty(dataset) || StringUtils.isEmpty(table)) {
      throw new HopException(
          "BigQuery input '" + getTransformName() + "' needs a query, or a data set and a table");
    }
    StringJoiner columns = new StringJoiner(", ");
    for (BQField field : meta.getFields()) {
      columns.add(BQValues.quote(field.getName()));
    }
    return "SELECT "
        + columns
        + " FROM "
        + BQValues.tableName(resolve(meta.getProjectId()), dataset, table);
  }

  private static void checkJob(Job job) throws HopException {
    if (job == null) {
      throw new HopException("BigQuery job no longer exists");
    }
    if (job.getStatus().getError() != null) {
      throw new HopException("Error in BigQuery job: " + job.getStatus().getError());
    }
  }

  private Field findField(FieldList schema, String name) throws HopException {
    for (Field field : schema) {
      if (field.getName().equalsIgnoreCase(name)) {
        return field;
      }
    }
    List<String> names = new ArrayList<>();
    schema.forEach(field -> names.add(field.getName()));
    throw new HopException(
        "BigQuery input '"
            + getTransformName()
            + "': the result has no column '"
            + name
            + "'. Its columns are "
            + names);
  }

  /**
   * A value of the BigQuery client in the shape of the BigQuery JSON API, the shape {@link
   * BQValues} takes. A TIMESTAMP becomes an {@link Instant}: the client knows its precision.
   */
  static Object toJsonValue(FieldValue value, Field field) {
    if (value == null || value.isNull()) {
      return null;
    }
    switch (value.getAttribute()) {
      case REPEATED:
        {
          Field element = field.toBuilder().setMode(Field.Mode.NULLABLE).build();
          List<Object> list = new ArrayList<>();
          for (FieldValue item : value.getRepeatedValue()) {
            list.add(nested(toJsonValue(item, element)));
          }
          return list;
        }
      case RECORD:
        {
          FieldValueList record = value.getRecordValue();
          FieldList subFields = field.getSubFields();
          Map<String, Object> map = new LinkedHashMap<>();
          for (int i = 0; i < record.size(); i++) {
            Field subField = subFields.get(i);
            map.put(subField.getName(), nested(toJsonValue(record.get(i), subField)));
          }
          return map;
        }
      case PRIMITIVE:
        if (LegacySQLTypeName.TIMESTAMP.equals(field.getType())) {
          long micros = value.getTimestampValue();
          return Instant.ofEpochSecond(
              Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
        }
        if (LegacySQLTypeName.BYTES.equals(field.getType())) {
          return value.getBytesValue();
        }
        return value.getStringValue();
      default:
        return value.getValue().toString();
    }
  }

  /** A value inside a RECORD or REPEATED column, as it appears in the JSON text of the column. */
  private static Object nested(Object value) {
    return value instanceof Instant instant ? BQValues.formatTimestamp(instant) : value;
  }
}
