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
 * says that a record belongs with the one before it. The editors hand over the records of a batch
 * only once the whole batch has applied (see {@link EditUndoRecorder}): the first record starts a
 * new undo step and the others are chained to it, so one undo takes the whole batch back.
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

  /**
   * Transforms, actions or hops changed: {@code before} holds copies of how they were. Without any,
   * the pipeline or workflow itself changed, such as its parameters.
   */
  void changed(Object[] before, Object[] after, int[] positions, boolean nextAlso);

  /** Transforms or actions moved on the canvas. */
  void moved(
      Object[] objects, int[] positions, Point[] previous, Point[] current, boolean nextAlso);

  /**
   * A batch failed and the pipeline or workflow was put back as it was before it. No records were
   * handed over for the batch, but the objects of the pipeline or workflow were replaced.
   */
  default void restored() {
    // Nothing recorded by default
  }
}
