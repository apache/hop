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

package org.apache.hop.beam.core.transform;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.junit.jupiter.api.Test;

class BeamRowHandlerTest {

  /**
   * A transform whose rows go to Beam through a row listener has no output row set. It counts the
   * rows it writes all the same, as on the local engine: Text file input numbers its rows with that
   * count, and numbered every row 1.
   */
  @Test
  void rowsAreCountedWithoutAnOutputRowSet() throws Exception {
    BaseTransform transform = mock(BaseTransform.class);
    when(transform.getInputRowSets()).thenReturn(List.of());
    when(transform.getOutputRowSets()).thenReturn(List.of());
    BeamRowHandler rowHandler = new BeamRowHandler(transform);
    IRowMeta rowMeta = new RowMeta();

    rowHandler.putRow(rowMeta, new Object[0]);
    rowHandler.putRow(rowMeta, new Object[0]);

    verify(transform, times(2)).incrementLinesWritten();
  }

  @Test
  void rowsAreCountedOnceWithAnOutputRowSet() throws Exception {
    BaseTransform transform = mock(BaseTransform.class);
    IRowSet outputRowSet = mock(IRowSet.class);
    when(transform.getInputRowSets()).thenReturn(List.of());
    when(transform.getOutputRowSets()).thenReturn(List.of(outputRowSet));
    BeamRowHandler rowHandler = new BeamRowHandler(transform);
    IRowMeta rowMeta = new RowMeta();
    Object[] row = new Object[0];

    rowHandler.putRow(rowMeta, row);

    verify(outputRowSet).putRow(rowMeta, row);
    verify(transform, times(1)).incrementLinesWritten();
  }
}
