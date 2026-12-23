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

package org.apache.hop.pipeline.transforms.update;

import org.apache.hop.core.injection.BaseMetadataInjectionTestJunit5;
import org.apache.hop.junit.rules.RestoreHopEngineEnvironmentExtension;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Every option of the Update transform can be set by metadata injection. */
class UpdateMetaInjectionTest extends BaseMetadataInjectionTestJunit5<UpdateMeta> {
  @RegisterExtension
  static RestoreHopEngineEnvironmentExtension env = new RestoreHopEngineEnvironmentExtension();

  @BeforeEach
  void setup() throws Exception {
    setup(new UpdateMeta());
  }

  @Test
  void injectsEveryOption() throws Exception {
    check("CONNECTIONNAME", () -> meta.getConnection());
    check("COMMIT_SIZE", () -> meta.getCommitSizeVar());
    check("BATCH_UPDATE", () -> meta.isUseBatchUpdate());
    check("ROWS_PER_STATEMENT", () -> meta.getRowsPerStatement());
    check("SKIP_LOOKUP", () -> meta.isSkipLookup());
    check("SKIP_LOOKUP_VARIABLE", () -> meta.getSkipLookupVariable());
    check("COMPARE_IN_DATABASE", () -> meta.isCompareInDatabase());
    check("IGNORE_LOOKUP_FAILURE", () -> meta.isErrorIgnored());
    check("FLAG_FIELD", () -> meta.getIgnoreFlagField());
    check("SCHEMA_NAME", () -> meta.getLookupField().getSchemaName());
    check("TABLE_NAME", () -> meta.getLookupField().getTableName());
    check("KEY_STREAM", () -> meta.getLookupField().getLookupKeys().get(0).getKeyStream());
    check("KEY_LOOKUP", () -> meta.getLookupField().getLookupKeys().get(0).getKeyLookup());
    check("KEY_CONDITION", () -> meta.getLookupField().getLookupKeys().get(0).getKeyCondition());
    check("KEY_STREAM2", () -> meta.getLookupField().getLookupKeys().get(0).getKeyStream2());
    check("UPDATE_LOOKUP", () -> meta.getLookupField().getUpdateFields().get(0).getUpdateLookup());
    check("UPDATE_STREAM", () -> meta.getLookupField().getUpdateFields().get(0).getUpdateStream());
  }
}
