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

package org.apache.hop.pipeline.transforms.concatfields;

import java.util.List;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransformData;

/*
 * ConcatFieldsData
 *
 */
@SuppressWarnings("java:S1104")
public class ConcatFieldsData extends BaseTransformData implements ITransformData {
  public List<Integer> inputFieldIndexes;
  public List<Integer> outputFieldIndexes;
  public IRowMeta outputRowMeta;

  public int posTargetField;
  public int[] remainingFieldsInputOutputMapping;
  public String stringSeparator;
  public String stringEnclosure;
  public String[] stringNullValue;

  public String[] trimType;

  /** Per concatenated field: the value written for null, worked out on the first row */
  public String[] fieldNullStrings;

  /** Per concatenated field: the trim type id to apply, worked out on the first row */
  public int[] fieldTrimTypes;

  /** Private conversion metadata, in concatenation order. */
  public IValueMeta[] fieldValueMetas;

  public int targetFieldLength; // for fast data dump (StringBuilder size)

  public ConcatFieldsData() {
    super(); // allocate TextFileOutputData
  }
}
