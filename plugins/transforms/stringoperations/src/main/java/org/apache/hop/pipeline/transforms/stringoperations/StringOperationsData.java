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

package org.apache.hop.pipeline.transforms.stringoperations;

import java.util.function.IntPredicate;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransformData;

/** Apply certain operations too string. */
@SuppressWarnings("java:S1104")
public class StringOperationsData extends BaseTransformData implements ITransformData {

  public int[] inStreamNrs; // string infields

  /** Pad character per operation, variables resolved */
  public String[] padChars;

  /** Pad length per operation, variables resolved; -1 when not set */
  public int[] padLens;

  /**
   * The characters the trim removes per operation, variables resolved; null for the whitespace
   * every Hop trim removes.
   */
  public IntPredicate[] trimRemoves;

  public IRowMeta outputRowMeta;

  /** Default constructor. */
  public StringOperationsData() {
    super();
  }
}
