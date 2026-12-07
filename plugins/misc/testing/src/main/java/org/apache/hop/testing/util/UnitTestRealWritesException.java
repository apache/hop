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

package org.apache.hop.testing.util;

import java.util.List;
import org.apache.hop.core.exception.HopException;

/**
 * A strict unit test refused to run because transforms of its pipeline would write for real. The
 * transforms come with it, for a report of the test.
 */
public class UnitTestRealWritesException extends HopException {
  private static final long serialVersionUID = 1L;

  private final transient List<UnitTestRealWrites.RealWrite> realWrites;

  public UnitTestRealWritesException(
      String message, List<UnitTestRealWrites.RealWrite> realWrites) {
    super(message);
    this.realWrites = List.copyOf(realWrites);
  }

  /** The transforms that would have written for real. */
  public List<UnitTestRealWrites.RealWrite> getRealWrites() {
    return realWrites;
  }

  /** The transforms of a refusal somewhere in the causes of an exception, or an empty list. */
  public static List<UnitTestRealWrites.RealWrite> realWritesIn(Throwable throwable) {
    for (Throwable cause = throwable; cause != null; cause = cause.getCause()) {
      if (cause instanceof UnitTestRealWritesException refusal) {
        return refusal.getRealWrites();
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return List.of();
  }
}
