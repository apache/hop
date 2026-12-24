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
package org.apache.hop.pipeline.transforms.vcardoutput;

import java.io.OutputStream;
import java.nio.charset.Charset;
import java.util.Date;
import java.util.HashSet;
import java.util.Set;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.pipeline.transform.BaseTransformData;
import org.apache.hop.pipeline.transform.ITransformData;

public class VCardOutputData extends BaseTransformData implements ITransformData {
  public int fileNameFieldIndex;
  public IRowMeta outputRowMeta;

  /** Position of the vCard text in the output row, -1 when it is not written to a field. */
  public int outputFieldIndex = -1;

  /** The character set of the files, resolved once. */
  public Charset charset;

  /** The file name when it does not come from a field, resolved once per run. */
  public String staticFileName;

  /** The start of the run: in a Beam context every bundle's file name carries this moment. */
  public Date startDate;

  /** The file that is open now and its name. One file is open at a time. */
  public OutputStream outputStream;

  public String currentFileName;

  /** Every file this run has written to: a file that comes back is added to, not emptied. */
  public final Set<String> writtenFiles = new HashSet<>();
}
