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

import org.apache.hop.lineage.metadata.FakeLineageSink;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.lineage.plugin.LineageSinkPlugin;

/** A fake sink that takes definitions only, and keeps the last one started. */
@LineageSinkPlugin(id = "fake-definitions-sink", name = "Fake definitions sink")
public class FakeDefinitionsSink extends FakeLineageSink {

  static volatile FakeDefinitionsSink last;

  private boolean definitionsOnly;

  public FakeDefinitionsSink() {
    last = this;
  }

  @Override
  public boolean publishDefinitionsOnly() {
    definitionsOnly = true;
    return true;
  }

  boolean isDefinitionsOnly() {
    return definitionsOnly;
  }

  /** A configured sink called {@code name} with this URL. */
  static LineageSink definitionsSink(String name, String url) {
    LineageSink sink = FakeLineageSink.named(name, url);
    ((FakeLineageSink.Configuration) sink.getSink()).setPluginId("fake-definitions-sink");
    ((FakeLineageSink.Configuration) sink.getSink()).setPluginName("Fake definitions sink");
    return sink;
  }
}
