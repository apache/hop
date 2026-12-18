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

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.hop.core.row.IRowMeta;

/**
 * A hop of a single-threaded pipeline that another thread writes to, such as a Multi mapping on a
 * Spark partition: it passes its child's rows on from the child pipeline's threads, while the
 * executor thread reads them. Like {@link QueueRowSet} it never blocks and has no size limit, but a
 * row can be added and taken at the same time.
 */
public class ConcurrentQueueRowSet extends BaseRowSet implements IRowSet {

  private final LinkedBlockingQueue<Object[]> buffer = new LinkedBlockingQueue<>();

  /** A row set for the same hop as the given one. */
  public ConcurrentQueueRowSet(IRowSet hop) {
    setThreadNameFromToCopy(
        hop.getOriginTransformName(),
        hop.getOriginTransformCopy(),
        hop.getDestinationTransformName(),
        hop.getDestinationTransformCopy());
  }

  @Override
  public Object[] getRow() {
    return buffer.poll();
  }

  @Override
  public Object[] getRowImmediate() {
    return getRow();
  }

  @Override
  public Object[] getRowWait(long timeout, TimeUnit tu) {
    return getRow();
  }

  @Override
  public boolean putRow(IRowMeta rowMeta, Object[] rowData) {
    // Set before the row is queued: the queue makes it visible to the thread that takes the row
    this.rowMeta = rowMeta;
    buffer.add(rowData);
    return true;
  }

  @Override
  public boolean putRowWait(IRowMeta rowMeta, Object[] rowData, long time, TimeUnit tu) {
    return putRow(rowMeta, rowData);
  }

  @Override
  public int size() {
    return buffer.size();
  }

  @Override
  public void clear() {
    buffer.clear();
    done.set(false);
  }
}
