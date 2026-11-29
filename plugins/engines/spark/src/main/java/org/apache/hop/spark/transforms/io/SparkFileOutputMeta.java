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

package org.apache.hop.spark.transforms.io;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.spark.util.SparkConst;

@Transform(
    id = SparkConst.SPARK_FILE_OUTPUT_PLUGIN_ID,
    name = "i18n::SparkFileOutput.Name",
    description = "i18n::SparkFileOutput.Description",
    image = "spark-file-output.svg",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.BigData",
    keywords = "i18n::SparkFileOutput.Keyword",
    documentationUrl = "/pipeline/transforms/spark-file-output.html",
    supportedEngines = {SparkConst.PLUGIN_ID})
@Getter
@Setter
public class SparkFileOutputMeta extends BaseTransformMeta<SparkFileOutput, SparkFileOutputData>
    implements IDeclaresLineage {

  public static final String MODE_OVERWRITE = "Overwrite";
  public static final String MODE_APPEND = "Append";
  public static final String MODE_IGNORE = "Ignore";
  public static final String MODE_ERROR = "ErrorIfExists";

  @HopMetadataProperty(key = "file_path")
  private String filePath;

  /** csv, parquet, json, orc, text */
  @HopMetadataProperty(key = "file_format")
  private String fileFormat = SparkFileInputMeta.FORMAT_CSV;

  @HopMetadataProperty(key = "save_mode")
  private String saveMode = MODE_OVERWRITE;

  @HopMetadataProperty(key = "header")
  private boolean header = true;

  @HopMetadataProperty(key = "separator")
  private String separator = ",";

  @HopMetadataProperty(key = "quote")
  private String quote = "\"";

  @HopMetadataProperty(key = "partition_by")
  private String partitionByColumns;

  @HopMetadataProperty(key = "coalesce")
  private String coalescePartitions;

  /** Extra Spark write options as key=value lines */
  @HopMetadataProperty(key = "extra_options")
  private String extraOptions;

  public SparkFileOutputMeta() {
    super();
  }

  @Override
  public String getDialogClassName() {
    return SparkFileOutputDialog.class.getName();
  }

  @Override
  public void getFields(
      IRowMeta inputRowMeta,
      String name,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    // Pass-through: output fields match input
  }

  @Override
  public List<IDeclaresLineage.Declaration> declaredLineage(
      IVariables variables, IRowMeta inputRowMeta) {
    // Spark writes a folder of part files: the folder is the dataset, as Spark's own lineage names
    // it
    String path = variables.resolve(filePath);
    if (Utils.isEmpty(path)) {
      return List.of();
    }
    return List.of(new IDeclaresLineage.DeclaredFile(FileIoOperation.WRITE, path, null));
  }
}
