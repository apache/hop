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
package org.apache.hop.pipeline.transforms.languagemodelchat;

import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/** How the file named by the file field is sent to the model, after the prompt. */
public enum FileUsage implements IEnumHasCodeAndDescription {
  /** By its MIME type: an image as an image, a PDF as a PDF document, anything else as text. */
  AUTO,
  /** As text, decoded with the file encoding. */
  TEXT,
  /** As an image, for models that read images. */
  IMAGE,
  /** As a PDF document, for models that read PDF files. */
  PDF;

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(FileUsage.class, "FileUsage." + name());
  }
}
