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

package org.apache.hop.azure.fabric;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.azure.fabric.FabricApi.Batch;
import org.apache.hop.core.cluster.ISparkClusterSubmitter;
import org.apache.hop.core.cluster.SparkDriverStatus;
import org.apache.hop.core.exception.HopException;

/**
 * Runs a native Spark pipeline as a Livy batch job on the Spark of a Fabric lakehouse, for the
 * native Spark engine's Fabric cluster type. The fat jar in the lakehouse files is the batch's
 * file, and the Spark properties are its conf. The batch id is the driver id: the engine follows it
 * and Stop deletes the batch, which stops it.
 */
public class FabricRunSubmitter implements ISparkClusterSubmitter {

  /** Properties for spark-submit itself: Fabric sets them for the batch. */
  static final Set<String> SUBMIT_PROPERTIES =
      Set.of("spark.master", "spark.submit.deployMode", "spark.driver.supervise");

  /**
   * Fabric puts its own httpclient5 (without httpcore5) on the class path of the executors, where
   * the fat jar is a user jar: Hop's VFS then loads Fabric's client, which misses its core classes,
   * and the plugin registry fails to start. The classes of the fat jar have to win.
   */
  static final String USER_CLASS_PATH_FIRST = "spark.executor.userClassPathFirst";

  /** Livy states after which the batch does nothing any more. */
  static final Set<String> FINAL_STATES = Set.of("success", "dead", "killed", "error");

  private final FabricApi api;
  private final String description;

  /**
   * @param description where runs go, for the log: the lakehouse and the workspace
   */
  public FabricRunSubmitter(FabricApi api, String description) {
    this.api = api;
    this.description = description;
  }

  @Override
  public String submit(
      String appResource,
      String mainClass,
      List<String> appArgs,
      Map<String, String> sparkProperties,
      Map<String, String> environmentVariables)
      throws HopException {
    Map<String, String> conf = conf(appResource, sparkProperties, environmentVariables);
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("name", StringUtils.defaultIfEmpty(conf.get("spark.app.name"), "Apache Hop"));
    body.put("file", appResource);
    body.put("className", mainClass);
    body.put("args", appArgs == null ? List.of() : appArgs);
    body.put("conf", conf);
    return api.submitBatch(body);
  }

  /**
   * The conf of the batch: the Spark properties of the run without the ones for spark-submit itself
   * and without the fat jar in spark.jars, and the environment variables for the driver and the
   * executors. The executors load the classes of the fat jar first, unless the run says otherwise.
   */
  static Map<String, String> conf(
      String appResource,
      Map<String, String> sparkProperties,
      Map<String, String> environmentVariables) {
    Map<String, String> conf = new LinkedHashMap<>();
    if (sparkProperties != null) {
      sparkProperties.forEach(
          (key, value) -> {
            if (SUBMIT_PROPERTIES.contains(key) || value == null) {
              return;
            }
            String kept = "spark.jars".equals(key) ? without(value, appResource) : value;
            if (!kept.isEmpty()) {
              conf.put(key, kept);
            }
          });
    }
    if (environmentVariables != null) {
      environmentVariables.forEach(
          (name, value) -> {
            conf.putIfAbsent("spark.yarn.appMasterEnv." + name, value);
            conf.putIfAbsent("spark.executorEnv." + name, value);
          });
    }
    // A Spark setting of the run configuration still decides
    conf.putIfAbsent(USER_CLASS_PATH_FIRST, "true");
    return conf;
  }

  /** A comma-separated list of jars without the application jar: the batch file is that one. */
  static String without(String jars, String appResource) {
    return Arrays.stream(jars.split(","))
        .map(String::trim)
        .filter(jar -> !jar.isEmpty() && !jar.equals(appResource))
        .collect(Collectors.joining(","));
  }

  @Override
  public SparkDriverStatus status(String id) throws HopException {
    Batch batch = api.getBatch(id);
    String state = StringUtils.defaultString(batch.state()).toLowerCase(Locale.ROOT);
    List<String> log = batch.log();
    return new SparkDriverStatus(
        state,
        batch.appId(),
        log.isEmpty() ? null : log.get(log.size() - 1),
        FINAL_STATES.contains(state),
        "success".equals(state));
  }

  @Override
  public String kill(String id) throws HopException {
    api.deleteBatch(id);
    return "Fabric Livy batch " + id + " is being stopped";
  }

  @Override
  public String describe() {
    return description;
  }

  @Override
  public void close() {
    api.close();
  }
}
