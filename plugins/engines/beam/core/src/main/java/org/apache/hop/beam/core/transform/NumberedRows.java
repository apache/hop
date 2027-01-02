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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.Serial;
import java.io.Serializable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.beam.sdk.coders.AtomicCoder;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Reshuffle;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.View;
import org.apache.beam.sdk.transforms.windowing.GlobalWindow;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.pipeline.Pipeline;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * Numbers the rows of a bounded collection while they stay spread over the workers: every row gets
 * an index of its own, from 0 up to the number of rows, and {@link RowFn} decides what to do with
 * it. For the transforms that count the whole stream, which would otherwise have to run on one
 * worker.
 *
 * <p>It takes two steps. First every bundle puts its rows in blocks and counts them: its rows are a
 * run. Only the number of rows of each run goes to one place, where the runs are put one after the
 * other. The blocks then know where their rows start, and are numbered next to each other.
 *
 * <p>No row is passed on before all rows are counted. The blocks are shuffled in between: both
 * steps have to see the same runs, and a runner that does a part of its work again, as Spark does,
 * then reads them again instead of making others.
 *
 * <p>Beam gives the rows in no particular order, so which row gets which index is not fixed, other
 * than that the rows of a bundle keep their order.
 */
public class NumberedRows extends PTransform<PCollection<HopRow>, PCollection<HopRow>> {
  @Serial private static final long serialVersionUID = 1L;

  /** What to do with a numbered row. Every worker has a copy of it. */
  public interface RowFn extends Serializable {

    /**
     * Called once, before the first row.
     *
     * @param settings the rows with the settings, empty when they don't come from rows
     */
    default void start(List<HopRow> settings) throws HopException {}

    /**
     * @param row the row, which may be changed
     * @param index the index of the row, 0 for the first
     * @param count the number of rows; with a limit, of the rows that were kept
     * @return the row to pass on, or null to leave it out
     */
    HopRow apply(HopRow row, long index, long count);
  }

  private final String transformName;
  private final RowFn rowFn;
  private final long limit;
  private final PCollectionView<List<HopRow>> settings;

  /**
   * @param transformName the transform to count the rows it reads and writes for
   * @param rowFn what to do with a row and its index
   * @param limit no row with this index or a higher one is needed: a bundle then keeps no more rows
   *     than this. {@link Long#MAX_VALUE} for every row
   * @param settings the rows {@link RowFn#start} gets, or null
   */
  public NumberedRows(
      String transformName, RowFn rowFn, long limit, PCollectionView<List<HopRow>> settings) {
    this.transformName = transformName;
    this.rowFn = rowFn;
    this.limit = limit;
    this.settings = settings;
  }

  @Override
  public PCollection<HopRow> expand(PCollection<HopRow> input) {
    PCollection<Block> blocks =
        input
            .apply("blocks", ParDo.of(new BlocksFn(transformName, input.getCoder(), limit)))
            .setCoder(new BlockCoder())
            .apply("spread", Reshuffle.viaRandomKey());
    PCollectionView<Iterable<KV<String, Long>>> runs =
        blocks
            .apply("count", ParDo.of(new CountFn()))
            .apply("runs", Sum.longsPerKey())
            .apply("all runs", View.asIterable());
    ParDo.SingleOutput<Block, HopRow> numberFn =
        ParDo.of(new NumberFn(transformName, rowFn, input.getCoder(), runs, settings))
            .withSideInputs(runs);
    if (settings != null) {
      numberFn = numberFn.withSideInputs(settings);
    }
    return blocks.apply("number", numberFn).setCoder(input.getCoder());
  }

  /**
   * Rows that were next to each other in one bundle.
   *
   * @param run the bundle
   * @param offset how many rows of the bundle come before these
   * @param count the number of rows
   * @param rows the encoded rows
   */
  record Block(String run, long offset, int count, byte[] rows) {}

  static class BlockCoder extends AtomicCoder<Block> {
    @Serial private static final long serialVersionUID = 1L;

    @Override
    public void encode(Block block, OutputStream out) throws IOException {
      StringUtf8Coder.of().encode(block.run(), out);
      VarLongCoder.of().encode(block.offset(), out);
      VarIntCoder.of().encode(block.count(), out);
      ByteArrayCoder.of().encode(block.rows(), out);
    }

    @Override
    public Block decode(InputStream in) throws IOException {
      return new Block(
          StringUtf8Coder.of().decode(in),
          VarLongCoder.of().decode(in),
          VarIntCoder.of().decode(in),
          ByteArrayCoder.of().decode(in));
    }
  }

  /**
   * Puts the rows of a bundle in blocks. The rows of a block have the same timestamp: it is that of
   * the block, so that the rows keep it.
   */
  static class BlocksFn extends DoFn<HopRow, Block> {
    @Serial private static final long serialVersionUID = 1L;

    private final Coder<HopRow> rowCoder;
    private final long limit;
    private final Counter readCounter;

    private transient String run;
    private transient long offset;
    private transient int count;
    private transient ByteArrayOutputStream rows;
    private transient Instant timestamp;

    BlocksFn(String transformName, Coder<HopRow> rowCoder, long limit) {
      this.rowCoder = rowCoder;
      this.limit = limit;
      this.readCounter = Metrics.counter(Pipeline.METRIC_NAME_READ, transformName);
    }

    @StartBundle
    public void startBundle() {
      // Another name when the bundle is done again: its rows can be in another order then
      run = UUID.randomUUID().toString();
      offset = 0;
      count = 0;
      rows = new ByteArrayOutputStream();
    }

    @ProcessElement
    public void processElement(ProcessContext context) throws IOException {
      readCounter.inc();
      if (offset + count >= limit) {
        return;
      }
      if (count > 0 && !context.timestamp().equals(timestamp)) {
        context.outputWithTimestamp(takeBlock(), timestamp);
      }
      timestamp = context.timestamp();
      rowCoder.encode(context.element(), rows);
      count++;
      if (rows.size() >= RowBlocks.BLOCK_BYTES) {
        context.output(takeBlock());
      }
    }

    @FinishBundle
    public void finishBundle(FinishBundleContext context) {
      if (count > 0) {
        context.output(takeBlock(), timestamp, GlobalWindow.INSTANCE);
      }
      rows = null;
    }

    private Block takeBlock() {
      Block block = new Block(run, offset, count, rows.toByteArray());
      offset += count;
      count = 0;
      rows.reset();
      return block;
    }

    /** A block is passed on with the timestamp of its rows, which can be before the next row's. */
    @Override
    @SuppressWarnings("deprecation")
    public Duration getAllowedTimestampSkew() {
      return Duration.millis(Long.MAX_VALUE);
    }
  }

  /** The number of rows of a block, for its run. */
  static class CountFn extends DoFn<Block, KV<String, Long>> {
    @Serial private static final long serialVersionUID = 1L;

    @ProcessElement
    public void processElement(ProcessContext context) {
      context.output(KV.of(context.element().run(), (long) context.element().count()));
    }
  }

  /** Numbers the rows of a block. */
  static class NumberFn extends DoFn<Block, HopRow> {
    @Serial private static final long serialVersionUID = 1L;

    private final String transformName;
    private final RowFn rowFn;
    private final Coder<HopRow> rowCoder;
    private final PCollectionView<Iterable<KV<String, Long>>> runs;
    private final PCollectionView<List<HopRow>> settings;
    private final Counter initCounter;
    private final Counter writtenCounter;

    /** The index of the first row of every run. */
    private transient Map<String, Long> starts;

    private transient long total;

    NumberFn(
        String transformName,
        RowFn rowFn,
        Coder<HopRow> rowCoder,
        PCollectionView<Iterable<KV<String, Long>>> runs,
        PCollectionView<List<HopRow>> settings) {
      this.transformName = transformName;
      this.rowFn = rowFn;
      this.rowCoder = rowCoder;
      this.runs = runs;
      this.settings = settings;
      this.initCounter = Metrics.counter(Pipeline.METRIC_NAME_INIT, transformName);
      this.writtenCounter = Metrics.counter(Pipeline.METRIC_NAME_WRITTEN, transformName);
    }

    @ProcessElement
    public void processElement(ProcessContext context) throws HopException {
      if (starts == null) {
        rowFn.start(settings == null ? List.of() : context.sideInput(settings));
        readRuns(context.sideInput(runs));
        initCounter.inc();
      }
      Block block = context.element();
      Long start = starts.get(block.run());
      if (start == null) {
        // Never number on: the values would be given out twice
        throw new HopRuntimeException(
            "Transform '"
                + transformName
                + "' got rows that were not there when it counted its rows: a part of the pipeline"
                + " before it ran again. Run the pipeline again.");
      }
      long index = start + block.offset();
      for (HopRow row : RowBlocks.rows(List.of(block.rows()), rowCoder)) {
        HopRow result = rowFn.apply(row, index++, total);
        if (result != null) {
          context.output(result);
          writtenCounter.inc();
        }
      }
    }

    /** Puts the runs one after the other, in the same order on every worker. */
    private void readRuns(Iterable<KV<String, Long>> counts) {
      TreeMap<String, Long> ordered = new TreeMap<>();
      counts.forEach(run -> ordered.put(run.getKey(), run.getValue()));
      Map<String, Long> firstRows = new HashMap<>();
      total = 0;
      for (Map.Entry<String, Long> run : ordered.entrySet()) {
        firstRows.put(run.getKey(), total);
        total += run.getValue();
      }
      starts = firstRows;
    }
  }
}
