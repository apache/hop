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

import java.nio.file.Path;
import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.fatjar.IStagingStore.StagedFile;

/** Files of one Fabric workspace in OneLake, by their path in the workspace. */
interface OneLakeFiles {

  /**
   * @return the size of the file, or -1 when it is not there
   */
  long size(String path) throws HopException;

  void upload(Path localFile, String path) throws HopException;

  /**
   * @return the files directly in the folder, empty when the folder does not exist
   */
  List<StagedFile> list(String folder) throws HopException;

  void delete(String path) throws HopException;

  void writeText(String path, String text) throws HopException;

  /**
   * @return the text of the file, or null when it is not there
   */
  String readText(String path) throws HopException;
}
