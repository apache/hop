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

package org.apache.hop.templates;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.engine.TemplatePackage;

/** Writes template folders for the tests. */
public final class TemplateFixtures {

  /** A pipeline that uses ${SOURCE_FOLDER} and a JavaScript transform. */
  public static final String PIPELINE =
      """
      <pipeline>
        <info><name>load</name></info>
        <transform>
          <name>Script it</name>
          <type>ScriptValueMod</type>
          <filename>${SOURCE_FOLDER}/in.csv</filename>
        </transform>
      </pipeline>
      """;

  /** A metadata item that uses ${DB_PASSWORD}. */
  public static final String CONNECTION =
      """
      {
        "name": "warehouse",
        "password": "${DB_PASSWORD}"
      }
      """;

  private TemplateFixtures() {}

  /** An items template: a pipeline, a connection and two variables. */
  public static String itemsDescriptor(String id, String version) {
    return """
        schemaVersion: "1.0"
        kind: hop-template
        id: %s
        version: "%s"
        type: items
        title: Load files
        licence: Apache-2.0
        variables:
          - name: SOURCE_FOLDER
            description: Where the files are
            default: /data/in
          - name: DB_PASSWORD
            description: The warehouse password
            secret: true
        """
        .formatted(id, version);
  }

  public static Path writeItemsTemplate(Path folder, String id, String version) throws Exception {
    return write(
        folder,
        Map.of(
            "template.yaml", itemsDescriptor(id, version),
            "load.hpl", PIPELINE,
            "metadata/rdbms/warehouse.json", CONNECTION));
  }

  public static Path write(Path folder, Map<String, String> files) throws Exception {
    for (Map.Entry<String, String> file : files.entrySet()) {
      Path path = folder.resolve(file.getKey());
      Files.createDirectories(path.getParent());
      Files.writeString(path, file.getValue(), StandardCharsets.UTF_8);
    }
    return folder;
  }

  public static TemplatePackage read(Path folder) throws HopException {
    return TemplatePackage.fromFolder(HopVfs.getFileObject(folder.toString()));
  }
}
