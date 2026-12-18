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

package org.apache.hop.core.edit;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;
import org.apache.hop.core.gui.Point;

/**
 * Keeps the undo records of a batch while it is applied, and hands them to an {@link
 * IEditUndoListener} once the whole batch has applied. The first record starts a new undo step and
 * the others are chained to it, so one undo takes the whole batch back. A batch that fails hands
 * over nothing.
 */
public final class EditUndoRecorder {

  private final List<BiConsumer<IEditUndoListener, Boolean>> records = new ArrayList<>();

  /** Transforms, actions, hops or notes were added at these positions. */
  public void added(Object[] objects, int[] positions) {
    records.add((listener, nextAlso) -> listener.added(objects, positions, nextAlso));
  }

  /** Transforms, actions, hops or notes were removed from these positions. */
  public void deleted(Object[] objects, int[] positions) {
    records.add((listener, nextAlso) -> listener.deleted(objects, positions, nextAlso));
  }

  /** Transforms, actions or hops changed: {@code before} holds copies of how they were. */
  public void changed(Object[] before, Object[] after, int[] positions) {
    records.add((listener, nextAlso) -> listener.changed(before, after, positions, nextAlso));
  }

  /** Transforms or actions moved on the canvas. */
  public void moved(Object[] objects, int[] positions, Point[] previous, Point[] current) {
    records.add(
        (listener, nextAlso) -> listener.moved(objects, positions, previous, current, nextAlso));
  }

  /** The number of records kept. */
  public int size() {
    return records.size();
  }

  /**
   * Hand the records over in the order they were made: the first with {@code nextAlso} false, the
   * others with true.
   */
  public void replay(IEditUndoListener listener) {
    if (listener == null) {
      return;
    }
    for (int i = 0; i < records.size(); i++) {
      records.get(i).accept(listener, i > 0);
    }
  }
}
