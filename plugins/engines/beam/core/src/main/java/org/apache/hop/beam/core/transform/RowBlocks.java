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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serial;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.GroupByKey;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopRuntimeException;

/**
 * Brings the rows of a bounded collection together: all of them in one element, for {@link
 * TransformWholeStreamFn}, or the rows with the same key values in one of a fixed number of groups,
 * for {@link TransformRowGroupsFn}. The rows travel in blocks of encoded rows: the runner groups
 * and, where it can, spills blocks instead of rows, and the reader decodes them one row at a time
 * (see {@link #rows}). So the rows never need to be in memory together, which they were as one
 * list.
 *
 * <p>For the whole stream there is one element without rows as well, without blocks that hold rows:
 * a transform that writes its result when its input ends needs to run then too. After a Beam window
 * there is one element per window that has rows, or per group of a window.
 */
public class RowBlocks
    extends PTransform<PCollection<HopRow>, PCollection<KV<Integer, Iterable<byte[]>>>> {
  @Serial private static final long serialVersionUID = 1L;

  /** A block of the whole stream is passed on once it is this large. A larger row is a block. */
  static final int BLOCK_BYTES = 64 * 1024;

  /** As {@link #BLOCK_BYTES} for the rows in groups: a worker fills a block per group. */
  static final int GROUP_BLOCK_BYTES = 8 * 1024;

  /**
   * The windows a worker fills blocks for at the same time. With the rows in groups it fills this
   * many blocks, or one per group when that is more. A row of another window is a block of its own:
   * session windows start as a window per row, which would keep every row in memory.
   */
  static final int MAX_OPEN_WINDOWS = 100;

  private final int groups;
  private final int[] keyIndexes;

  /** Every row in one element. */
  public RowBlocks() {
    this(1, new int[0]);
  }

  private RowBlocks(int groups, int[] keyIndexes) {
    this.groups = groups;
    this.keyIndexes = keyIndexes;
  }

  /**
   * The rows in groups: rows with equal values in the key fields are in the same group. Values are
   * equal as Java objects, null included, as Unique rows (HashSet) compares them.
   *
   * @param groups the largest number of groups
   * @param keyIndexes where the key fields are in a row
   */
  public static RowBlocks inGroups(int groups, int[] keyIndexes) {
    return new RowBlocks(groups, keyIndexes.clone());
  }

  @Override
  public PCollection<KV<Integer, Iterable<byte[]>>> expand(PCollection<HopRow> input) {
    KvCoder<Integer, byte[]> coder = KvCoder.of(VarIntCoder.of(), ByteArrayCoder.of());
    PCollection<KV<Integer, byte[]>> blocks =
        input
            .apply("blocks", ParDo.of(new BlocksFn(input.getCoder(), groups, keyIndexes)))
            .setCoder(coder);
    if (groups > 1) {
      return blocks.apply("groups", GroupByKey.create());
    }
    if (input.getWindowingStrategy().getWindowFn() instanceof GlobalWindows) {
      // A block without rows, so that there is a group when the input has no rows
      PCollection<KV<Integer, byte[]>> emptyBlock =
          input
              .getPipeline()
              .apply("empty block", Create.of(KV.of(0, new byte[0])).withCoder(coder))
              .setWindowingStrategyInternal(input.getWindowingStrategy());
      blocks =
          PCollectionList.of(blocks).and(emptyBlock).apply("all blocks", Flatten.pCollections());
    }
    return blocks.apply("one group", GroupByKey.create());
  }

  /** The rows of the blocks, each decoded when it is asked for. */
  static Iterable<HopRow> rows(Iterable<byte[]> blocks, Coder<HopRow> coder) {
    return () -> new RowIterator(blocks.iterator(), coder);
  }

  static class BlocksFn extends DoFn<HopRow, KV<Integer, byte[]>> {
    @Serial private static final long serialVersionUID = 1L;

    private final Coder<HopRow> coder;
    private final int groups;
    private final int[] keyIndexes;

    /** The blocks a worker is filling. */
    private transient Map<BlockKey, ByteArrayOutputStream> openBlocks;

    private record BlockKey(BoundedWindow window, int group) {}

    BlocksFn(Coder<HopRow> coder, int groups, int[] keyIndexes) {
      this.coder = coder;
      this.groups = groups;
      this.keyIndexes = keyIndexes;
    }

    @StartBundle
    public void startBundle() {
      openBlocks = new HashMap<>();
    }

    @ProcessElement
    public void processElement(ProcessContext context, BoundedWindow window) throws IOException {
      BlockKey key = new BlockKey(window, group(context.element().getRow()));
      ByteArrayOutputStream block = openBlocks.get(key);
      if (block == null) {
        block = new ByteArrayOutputStream();
        if (openBlocks.size() < Math.max(groups, MAX_OPEN_WINDOWS)) {
          openBlocks.put(key, block);
        }
      }
      coder.encode(context.element(), block);
      if (block.size() >= (groups == 1 ? BLOCK_BYTES : GROUP_BLOCK_BYTES)
          || !openBlocks.containsKey(key)) {
        openBlocks.remove(key);
        context.outputWithTimestamp(KV.of(key.group(), block.toByteArray()), window.maxTimestamp());
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) {
      openBlocks.forEach(
          (key, block) ->
              context.output(
                  KV.of(key.group(), block.toByteArray()),
                  key.window().maxTimestamp(),
                  key.window()));
      openBlocks = null;
    }

    /** The group of a row: equal key values have an equal hash code. */
    int group(Object[] row) {
      if (groups == 1) {
        return 0;
      }
      Object[] key = new Object[keyIndexes.length];
      for (int i = 0; i < key.length; i++) {
        key[i] = row[keyIndexes[i]];
      }
      int hash = Arrays.deepHashCode(key);
      return Math.floorMod(hash ^ (hash >>> 16), groups);
    }
  }

  private static class RowIterator implements Iterator<HopRow> {
    private final Iterator<byte[]> blocks;
    private final Coder<HopRow> coder;
    private ByteArrayInputStream block = new ByteArrayInputStream(new byte[0]);

    RowIterator(Iterator<byte[]> blocks, Coder<HopRow> coder) {
      this.blocks = blocks;
      this.coder = coder;
    }

    @Override
    public boolean hasNext() {
      while (block.available() == 0 && blocks.hasNext()) {
        block = new ByteArrayInputStream(blocks.next());
      }
      return block.available() > 0;
    }

    @Override
    public HopRow next() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      try {
        return coder.decode(block);
      } catch (IOException e) {
        throw new HopRuntimeException("Error reading a row from a block of rows", e);
      }
    }
  }
}
