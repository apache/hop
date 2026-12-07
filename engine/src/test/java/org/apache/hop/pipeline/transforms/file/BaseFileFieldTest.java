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

package org.apache.hop.pipeline.transforms.file;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class BaseFileFieldTest {

  @Test
  void fieldsSortByPositionAtTheExtremes() {
    BaseFileField unset = new BaseFileField("unset", -1, -1);
    BaseFileField far = new BaseFileField("far", Integer.MAX_VALUE, 1);
    BaseFileField lowest = new BaseFileField("lowest", Integer.MIN_VALUE, 1);

    // Subtracting the positions overflows for these pairs and gives the wrong sign.
    assertTrue(far.compareTo(unset) > 0);
    assertTrue(unset.compareTo(far) < 0);
    assertTrue(lowest.compareTo(far) < 0);
    assertTrue(far.compare(lowest) > 0);
    assertEquals(0, far.compareTo(new BaseFileField("other", Integer.MAX_VALUE, 5)));

    List<BaseFileField> fields = new ArrayList<>(List.of(far, unset, lowest));
    Collections.sort(fields);
    assertEquals(List.of(lowest, unset, far), fields);
  }
}
