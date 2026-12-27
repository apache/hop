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

package org.apache.hop.core;

import java.util.concurrent.TimeUnit;
import org.apache.hop.core.row.IRowMeta;

/** Internal logical binding for a chained edge; it does not store or transport rows. */
public final class InlineRowSet extends BaseRowSet {
  @Override
  public Object[] getRow() {
    throw new IllegalStateException("Inline rows require a transform call: " + this);
  }

  @Override
  public Object[] getRowImmediate() {
    return getRow();
  }

  @Override
  public Object[] getRowWait(long timeout, TimeUnit unit) {
    return getRow();
  }

  @Override
  public boolean putRow(IRowMeta meta, Object[] row) {
    throw new IllegalStateException("Inline rows require a transform call: " + this);
  }

  @Override
  public boolean putRowWait(IRowMeta meta, Object[] row, long timeout, TimeUnit unit) {
    return putRow(meta, row);
  }

  @Override
  public int size() {
    return 0;
  }

  @Override
  public void clear() {
    rowMeta = null;
    done.set(false);
  }
}
