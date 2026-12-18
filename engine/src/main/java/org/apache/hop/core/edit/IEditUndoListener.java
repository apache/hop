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

import org.apache.hop.core.gui.Point;

/**
 * Hears every change a batch of edits makes, so an editor can record it for undo.
 *
 * <p>The calls match the undo records Hop GUI keeps for a pipeline or workflow. {@code nextAlso}
 * chains a record to the one after it: all records of a batch but the last are chained, so undo
 * takes the whole batch back in one step.
 */
public interface IEditUndoListener {

  /** Records nothing: for edits made outside an editor, such as on a file or a copy. */
  IEditUndoListener NONE =
      new IEditUndoListener() {
        @Override
        public void added(Object[] objects, int[] positions, boolean nextAlso) {
          // Nothing to record
        }

        @Override
        public void deleted(Object[] objects, int[] positions, boolean nextAlso) {
          // Nothing to record
        }

        @Override
        public void changed(Object[] before, Object[] after, int[] positions, boolean nextAlso) {
          // Nothing to record
        }

        @Override
        public void moved(
            Object[] objects,
            int[] positions,
            Point[] previous,
            Point[] current,
            boolean nextAlso) {
          // Nothing to record
        }
      };

  /** Transforms, actions, hops or notes were added at these positions. */
  void added(Object[] objects, int[] positions, boolean nextAlso);

  /** Transforms, actions, hops or notes were removed from these positions. */
  void deleted(Object[] objects, int[] positions, boolean nextAlso);

  /** Transforms, actions or hops changed: {@code before} holds copies of how they were. */
  void changed(Object[] before, Object[] after, int[] positions, boolean nextAlso);

  /** Transforms or actions moved on the canvas. */
  void moved(
      Object[] objects, int[] positions, Point[] previous, Point[] current, boolean nextAlso);

  /**
   * A batch failed and the pipeline or workflow was put back as it was before it. Records made for
   * the batch so far describe changes that are gone.
   */
  default void restored() {
    // Nothing recorded by default
  }
}
