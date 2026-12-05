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

package org.apache.hop.relate;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import ai.relatedb.Database;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;

/** Opens Relate stores for the tests, which run against the embedded engine itself. */
final class RelateTestSupport {

  private static Boolean nativeAvailable;
  private static final AtomicInteger connectionNames = new AtomicInteger();

  private RelateTestSupport() {}

  /**
   * Skip the test when the native library of Relate doesn't load here: Relate ships it for Linux,
   * macOS and Windows on x64 and arm64 only.
   */
  static synchronized void assumeRelate() throws HopException {
    HopClientEnvironment.init();
    if (nativeAvailable == null) {
      try (Database database = Database.open(RelateGraphDatabase.IN_MEMORY)) {
        nativeAvailable = true;
      } catch (RuntimeException | LinkageError e) {
        nativeAvailable = false;
      }
    }
    assumeTrue(nativeAvailable, "The Relate native library is not available on this platform");
  }

  static IVariables variables() {
    return Variables.getADefaultVariableSpace();
  }

  /** A connection name which no other test uses, so every test gets its own in-memory store. */
  static String uniqueName() {
    return "relate-test-" + connectionNames.incrementAndGet();
  }

  /** A connection to a new in-memory store. */
  static IGraphConnection connectInMemory() throws HopException {
    return new RelateGraphDatabase().connect(null, variables(), uniqueName());
  }

  static long count(IGraphConnection connection, String statement) throws HopException {
    return ((Number) connection.execute(statement, Map.of()).get(0).values().iterator().next())
        .longValue();
  }
}
