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

package org.apache.hop.ai.engine;

import org.apache.hop.core.edit.IEditUndoListener;
import org.apache.hop.core.gui.IUndo;
import org.apache.hop.core.gui.Point;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.hopgui.file.IHopFileTypeHandler;
import org.apache.hop.ui.hopgui.file.shared.ISnapshotUndoSupport;

/** Keeps the graph's undo history right when a batch of proposals is rolled back. */
public final class AiProposalUndo {

  private AiProposalUndo() {}

  /**
   * Records the changes of a batch in the graph's undo history, and starts that history again from
   * the restored state when the batch is rolled back.
   */
  public static IEditUndoListener listener(HopGui hopGui, IUndo meta) {
    if (hopGui == null || meta == null) {
      return IEditUndoListener.NONE;
    }
    return new IEditUndoListener() {
      @Override
      public void added(Object[] objects, int[] indexes, boolean chain) {
        hopGui.undoDelegate.addUndoNew(meta, objects, indexes, chain);
      }

      @Override
      public void deleted(Object[] objects, int[] indexes, boolean chain) {
        hopGui.undoDelegate.addUndoDelete(meta, objects, indexes, chain);
      }

      @Override
      public void changed(Object[] before, Object[] after, int[] indexes, boolean chain) {
        hopGui.undoDelegate.addUndoChange(meta, before, after, indexes, chain);
      }

      @Override
      public void moved(
          Object[] objects, int[] indexes, Point[] previous, Point[] current, boolean chain) {
        hopGui.undoDelegate.addUndoPosition(meta, objects, indexes, previous, current, chain);
      }

      @Override
      public void restored() {
        forgetPartialChange(hopGui, meta);
      }
    };
  }

  /**
   * After the pipeline or workflow was put back as it was before a failed batch, the graph's undo
   * history must start from that state again, not from the half-applied one. The editors record
   * nothing for a failed batch, so only the state the next change starts from is taken again.
   */
  public static void forgetPartialChange(HopGui hopGui, IUndo meta) {
    if (hopGui == null || meta == null) {
      return;
    }
    IHopFileTypeHandler handler = hopGui.getActiveFileTypeHandler();
    if (handler instanceof ISnapshotUndoSupport support && support.isUndoMeta(meta)) {
      support.recordAfterChange(true);
    }
    // The graph still draws the transforms or actions of before the restore.
    if (handler != null && handler.getSubject() == meta) {
      handler.redraw();
      handler.updateGui();
    }
  }
}
