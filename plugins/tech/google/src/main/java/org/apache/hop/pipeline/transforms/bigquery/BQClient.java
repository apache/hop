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

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import org.apache.commons.lang3.StringUtils;

/** Creates the BigQuery client of a transform or dialog. */
public final class BQClient {

  private BQClient() {}

  /**
   * A BigQuery client with the application default credentials. It runs jobs in the given project,
   * or in the default project of the environment when there is none.
   */
  public static BigQuery create(String projectId) {
    return StringUtils.isNotEmpty(projectId)
        ? BigQueryOptions.newBuilder().setProjectId(projectId).build().getService()
        : BigQueryOptions.getDefaultInstance().getService();
  }
}
