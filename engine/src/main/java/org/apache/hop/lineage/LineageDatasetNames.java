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

package org.apache.hop.lineage;

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;

/**
 * The names of datasets that are neither tables on a relational connection nor files, as the
 * OpenLineage naming spec gives them: a namespace whose scheme is the platform, and a name within
 * it. The sinks turn them into the datasets of that platform, so a transform that reads or writes
 * one lands on the dataset the platform's own integrations describe.
 */
public final class LineageDatasetNames {

  /** The namespace of BigQuery tables. */
  public static final String BIGQUERY = "bigquery";

  /** The namespace of Pub/Sub topics and subscriptions. */
  public static final String PUBSUB = "pubsub";

  private static final Pattern PUBSUB_PATH =
      Pattern.compile("^/?projects/([^/]+)/(topics|subscriptions)/([^/]+)$");

  private LineageDatasetNames() {}

  /**
   * {@code kafka://<host>:<port>} for the first of the bootstrap servers, or null without one.
   * Kafka's default port is assumed when the server has none.
   */
  public static String kafkaNamespace(String bootstrapServers) {
    if (StringUtils.isBlank(bootstrapServers)) {
      return null;
    }
    String server = bootstrapServers.split(",")[0].trim();
    int scheme = server.indexOf("://");
    if (scheme >= 0) {
      // A listener such as SASL_SSL://broker:9093
      server = server.substring(scheme + 3);
    }
    server = StringUtils.removeEnd(server, "/");
    if (server.isEmpty()) {
      return null;
    }
    if (!server.contains(":")) {
      server = server + ":9092";
    }
    return "kafka://" + server;
  }

  /**
   * {@code <project>.<dataset>.<table>}, in the {@link #BIGQUERY} namespace; null when a part is
   * missing: a table without its project can't be told from the same table in another project.
   */
  public static String bigQueryTable(String project, String dataset, String table) {
    if (StringUtils.isAnyBlank(project, dataset, table)) {
      return null;
    }
    return project.trim() + "." + dataset.trim() + "." + table.trim();
  }

  /**
   * {@code topic:<project>:<topic>} or {@code subscription:<project>:<subscription>}, in the {@link
   * #PUBSUB} namespace, for a {@code projects/<project>/topics/<topic>} or {@code
   * projects/<project>/subscriptions/<subscription>} path; null for anything else.
   */
  public static String pubSubName(String path) {
    if (StringUtils.isBlank(path)) {
      return null;
    }
    Matcher matcher = PUBSUB_PATH.matcher(path.trim());
    if (!matcher.matches()) {
      return null;
    }
    String kind = "topics".equals(matcher.group(2)) ? "topic" : "subscription";
    return kind + ":" + matcher.group(1) + ":" + matcher.group(3);
  }

  /**
   * {@code snowflake://<server>:<port>}, as the tables on a Snowflake connection with that server
   * and port are named; the Snowflake port, 443, when there is none. Null without a server.
   */
  public static String snowflakeNamespace(String serverName, String port) {
    return LineageRelationalIdentity.buildNamespace("SNOWFLAKE", serverName, port, 443);
  }
}
