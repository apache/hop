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

package org.apache.hop.templates.engine;

import java.util.Locale;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/** What to do with a template file when the project has another file by that name. */
public enum ConflictPolicy implements IEnumHasCodeAndDescription {
  SKIP,
  OVERWRITE,
  /** Add the file under a new name. Metadata items are skipped instead, for now. */
  RENAME;

  private static final Class<?> PKG = ConflictPolicy.class;

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(PKG, "ConflictPolicy." + name());
  }

  public static ConflictPolicy fromValue(String value) {
    return value == null ? SKIP : valueOf(value.trim().toUpperCase(Locale.ROOT));
  }
}
