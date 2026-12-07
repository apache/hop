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

package org.apache.hop.core.logging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Unit test for {@link LoggingObject} */
class LoggingObjectTest {

  @Test
  void testEquals() {
    ILoggingObject parent =
        new LoggingObject(new SimpleLoggingObject("parent", LoggingObjectType.WORKFLOW, null));

    LoggingObject loggingObject1 = new LoggingObject("test");
    loggingObject1.setFilename("fileName");
    loggingObject1.setParent(parent);
    loggingObject1.setObjectName("job1");

    LoggingObject loggingObject2 = new LoggingObject("test");
    loggingObject2.setFilename("fileName");
    loggingObject2.setParent(parent);
    loggingObject2.setObjectName("job2");

    assertNotEquals(loggingObject1, loggingObject2);
  }

  @Test
  void equalObjectsHaveEqualHashCodes() {
    ILoggingObject parent =
        new LoggingObject(new SimpleLoggingObject("parent", LoggingObjectType.WORKFLOW, null));

    // Equal by file name and parent, although the log levels and registration differ.
    LoggingObject first = new LoggingObject("test");
    first.setFilename("fileName");
    first.setParent(parent);
    first.setObjectName("job1");
    first.setLogLevel(LogLevel.BASIC);

    LoggingObject second = new LoggingObject("test");
    second.setFilename("fileName");
    second.setParent(parent);
    second.setObjectName("job1");
    second.setLogLevel(LogLevel.DEBUG);

    assertEquals(first, second);
    assertEquals(first.hashCode(), second.hashCode());
    Set<LoggingObject> set = new HashSet<>(List.of(first, second));
    assertEquals(1, set.size());
  }
}
