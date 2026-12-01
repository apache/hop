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

import java.util.List;
import java.util.Map;
import org.apache.hop.core.exception.HopException;

/** The Fabric calls a native Spark run makes: the Livy batches of one lakehouse. */
public interface FabricApi extends AutoCloseable {

  /**
   * A Livy batch job.
   *
   * @param id the id of the batch
   * @param state the Livy state, for example {@code running} or {@code success}
   * @param appId the id of the Spark application, null until it started
   * @param log the last lines of its log Fabric returns, empty when none
   */
  record Batch(String id, String state, String appId, List<String> log) {}

  /**
   * @param body the Livy batch request: {@code name}, {@code file}, {@code className}, {@code
   *     args}, {@code conf}
   * @return the id of the batch
   */
  String submitBatch(Map<String, Object> body) throws HopException;

  Batch getBatch(String id) throws HopException;

  void deleteBatch(String id) throws HopException;

  /**
   * @return the display names of the workspaces the connection can see, for a test
   */
  List<String> workspaces() throws HopException;

  @Override
  void close();
}
