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

package org.apache.hop.beam.pipeline.handler;

import java.io.Serial;
import java.util.List;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionView;
import org.apache.beam.sdk.values.WindowingStrategy;
import org.apache.hop.beam.core.HopRow;
import org.apache.hop.beam.core.transform.NumberedRows;
import org.apache.hop.beam.util.BeamConst;
import org.apache.hop.core.Const;
import org.apache.hop.core.Counter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.JsonRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.LineRanges;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.w3c.dom.Node;

/**
 * The transforms that need the whole stream, but whose work can be spread over the workers, so that
 * no worker has to handle every row:
 *
 * <ul>
 *   <li>Add sequence with a counter, Sample rows, Identify last row and a Blocking transform that
 *       passes all rows. They need to know which row of the stream a row is, or that the last one
 *       arrived: see {@link NumberedRows}.
 *   <li>Reservoir sampling: a sample of the samples of the bundles.
 *   <li>Detect empty stream and a Blocking transform that passes the last row need one of the rows:
 *       see {@link #needsOneRow}. The Hop transform itself still runs on one worker.
 * </ul>
 *
 * <p>Settings are read from the transform XML: the meta class of an installed transform comes from
 * its own plugin class loader, so the Beam plugin cannot cast it. A transform with settings that
 * can't be used is not spread: it then runs on one worker, and gives its own error.
 */
final class BeamSpreadTransforms {

  static final String SAMPLE_ROWS_PLUGIN_ID = "SampleRows";
  static final String DETECT_LAST_ROW_PLUGIN_ID = "DetectLastRow";
  static final String BLOCKING_TRANSFORM_PLUGIN_ID = "BlockingTransform";
  static final String RESERVOIR_SAMPLING_PLUGIN_ID = "ReservoirSampling";
  static final String DETECT_EMPTY_STREAM_PLUGIN_ID = "DetectEmptyStream";

  private BeamSpreadTransforms() {
    // Only static methods
  }

  /**
   * The output of a transform that needs the whole stream, made by all the workers.
   *
   * @param transformMeta the transform
   * @param variables to resolve its settings
   * @param input its rows, of a bounded stream
   * @param rowMeta the layout of its rows
   * @param infoTransforms the transforms that give it settings
   * @param infoRowMetaJsons the layouts of the rows with settings
   * @param infoViews the rows with settings
   * @return the output, or null when the transform has to run on one worker
   */
  static PCollection<HopRow> spread(
      TransformMeta transformMeta,
      IVariables variables,
      PCollection<HopRow> input,
      IRowMeta rowMeta,
      List<String> infoTransforms,
      List<String> infoRowMetaJsons,
      List<PCollectionView<List<HopRow>>> infoViews)
      throws HopException {
    WindowingStrategy<?, ?> windowing = input.getWindowingStrategy();
    if (!(windowing.getWindowFn() instanceof GlobalWindows)
        || !(windowing.getTrigger() instanceof DefaultTrigger)) {
      // Every window is a whole stream
      return null;
    }
    String name = transformMeta.getName();
    Node node = transformNode(transformMeta);
    PCollectionView<List<HopRow>> settings = null;
    long limit = Long.MAX_VALUE;
    NumberedRows.RowFn rowFn;
    switch (transformMeta.getTransformPluginId()) {
      case BeamConst.STRING_ADD_SEQUENCE_PLUGIN_ID -> {
        if (!isOn(node, "use_counter") || isOn(node, "use_database")) {
          return null;
        }
        String settingsTransform = XmlHandler.getTagValue(node, "configuration_transform");
        if (Utils.isEmpty(settingsTransform)) {
          rowFn = sequence(node, variables, rowMeta);
        } else {
          int info = infoTransforms.indexOf(settingsTransform);
          if (info < 0) {
            return null;
          }
          settings = infoViews.get(info);
          rowFn =
              new SequenceFromRowFn(
                  name,
                  settingsTransform,
                  infoRowMetaJsons.get(info),
                  setting(node, variables, "start_field"),
                  setting(node, variables, "end_field"),
                  setting(node, variables, "increment_field"),
                  rowMeta.size());
        }
      }
      case SAMPLE_ROWS_PLUGIN_ID -> {
        LineRanges lines = lines(node, variables);
        boolean addsLineNumber = !Utils.isEmpty(XmlHandler.getTagValue(node, "linenumfield"));
        if (lines == null
            || addsLineNumber && Utils.isEmpty(setting(node, variables, "linenumfield"))) {
          return null;
        }
        limit = lines.last();
        int size = rowMeta.size();
        rowFn =
            (row, index, count) -> {
              long line = index + 1;
              if (!lines.contains(line)) {
                return null;
              }
              return addsLineNumber ? withValue(row, size, line) : row;
            };
      }
      case DETECT_LAST_ROW_PLUGIN_ID -> {
        if (Utils.isEmpty(XmlHandler.getTagValue(node, "resultfieldname"))) {
          return null;
        }
        int size = rowMeta.size();
        rowFn = (row, index, count) -> withValue(row, size, index == count - 1);
      }
      case BLOCKING_TRANSFORM_PLUGIN_ID -> {
        if (!isOn(node, "pass_all_rows")) {
          return null;
        }
        // No row is numbered before the last one arrived
        rowFn = (row, index, count) -> row;
      }
      case RESERVOIR_SAMPLING_PLUGIN_ID -> {
        return sample(name, XmlHandler.getSubNode(node, "reservoir_sampling"), variables, input);
      }
      default -> {
        return null;
      }
    }
    return rowFn == null ? null : input.apply(name, new NumberedRows(name, rowFn, limit, settings));
  }

  /**
   * Whether the transform gives the same result with only one of its rows, or a few: Detect empty
   * stream, and a Blocking transform that passes the last row it gets. Beam gives the rows in no
   * particular order, so any row can be the last one.
   */
  static boolean needsOneRow(TransformMeta transformMeta) throws HopException {
    return switch (transformMeta.getTransformPluginId()) {
      case DETECT_EMPTY_STREAM_PLUGIN_ID -> true;
      case BLOCKING_TRANSFORM_PLUGIN_ID -> !isOn(transformNode(transformMeta), "pass_all_rows");
      default -> false;
    };
  }

  private static Node transformNode(TransformMeta transformMeta) throws HopException {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlString(transformMeta.getXml()), TransformMeta.XML_TAG);
  }

  private static boolean isOn(Node node, String tag) {
    return "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, tag));
  }

  private static String setting(Node node, IVariables variables, String tag) {
    return variables.resolve(XmlHandler.getTagValue(node, tag));
  }

  /** The row with a value after its fields. */
  private static HopRow withValue(HopRow row, int size, Object value) {
    Object[] values = RowDataUtil.createResizedCopy(row.getRow(), size + 1);
    values[size] = value;
    return new HopRow(values, size + 1);
  }

  /** The sequence of an Add sequence with typed settings, null when one of them is no number. */
  private static NumberedRows.RowFn sequence(Node node, IVariables variables, IRowMeta rowMeta) {
    try {
      long start = Long.parseLong(setting(node, variables, "start_at"));
      long increment = Long.parseLong(setting(node, variables, "increment_by"));
      long maximum = Long.parseLong(setting(node, variables, "max_value"));
      long cycle = Counter.cycleLength(start, increment, maximum);
      int size = rowMeta.size();
      return (row, index, count) ->
          withValue(row, size, Counter.valueAt(start, increment, cycle, index));
    } catch (NumberFormatException e) {
      return null;
    }
  }

  private static LineRanges lines(Node node, IVariables variables) {
    try {
      return LineRanges.parse(setting(node, variables, "linesrange"));
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /** The sequence of an Add sequence that gets its settings from the one row of a transform. */
  static class SequenceFromRowFn implements NumberedRows.RowFn {
    @Serial private static final long serialVersionUID = 1L;

    private final String transformName;
    private final String settingsTransform;
    private final String settingsRowMetaJson;
    private final String startField;
    private final String endField;
    private final String incrementField;
    private final int size;

    private transient long start;
    private transient long increment;
    private transient long cycle;

    SequenceFromRowFn(
        String transformName,
        String settingsTransform,
        String settingsRowMetaJson,
        String startField,
        String endField,
        String incrementField,
        int size) {
      this.transformName = transformName;
      this.settingsTransform = settingsTransform;
      this.settingsRowMetaJson = settingsRowMetaJson;
      this.startField = startField;
      this.endField = endField;
      this.incrementField = incrementField;
      this.size = size;
    }

    @Override
    public void start(List<HopRow> settings) throws HopException {
      if (settings.size() != 1) {
        throw new HopException(
            "Add sequence '"
                + transformName
                + "' needs exactly one row from configuration transform '"
                + settingsTransform
                + "', it got "
                + (settings.isEmpty() ? "none" : "more than one"));
      }
      IRowMeta rowMeta = JsonRowMeta.fromJson(settingsRowMetaJson);
      Object[] row = settings.get(0).getRow();
      start = value(rowMeta, row, startField);
      increment = value(rowMeta, row, incrementField);
      cycle = Counter.cycleLength(start, increment, value(rowMeta, row, endField));
    }

    private long value(IRowMeta rowMeta, Object[] row, String field) throws HopException {
      String problem;
      int index = Utils.isEmpty(Const.trim(field)) ? -1 : rowMeta.indexOfValue(Const.trim(field));
      if (index < 0) {
        problem = " is not in the row";
      } else {
        try {
          Long value = rowMeta.getInteger(row, index);
          if (value != null) {
            return value;
          }
          problem = " is null in the row";
        } catch (HopValueException e) {
          throw new HopException(
              "Add sequence '"
                  + transformName
                  + "': field '"
                  + field
                  + "' of configuration transform '"
                  + settingsTransform
                  + "' is not a number",
              e);
        }
      }
      throw new HopException(
          "Add sequence '"
              + transformName
              + "': field '"
              + field
              + "'"
              + problem
              + " of configuration transform '"
              + settingsTransform
              + "'");
    }

    @Override
    public HopRow apply(HopRow row, long index, long count) {
      return withValue(row, size, Counter.valueAt(start, increment, cycle, index));
    }
  }

  /**
   * Reservoir sampling: every bundle samples its rows, and the samples are sampled until there is
   * one. Every row has the same chance to be in it. The seed is not used: Beam gives the rows in
   * another order every time, so the same seed never promised the same sample.
   */
  private static PCollection<HopRow> sample(
      String name, Node node, IVariables variables, PCollection<HopRow> input) {
    if (node == null) {
      return null;
    }
    int sampleSize;
    try {
      String size = setting(node, variables, "sample_size");
      String expanded = Const.expandIntegerString(size);
      sampleSize = Integer.parseInt(expanded != null ? expanded : size);
      Integer.parseInt(setting(node, variables, "seed"));
    } catch (NumberFormatException e) {
      return null;
    }
    if (sampleSize < 0) {
      return null;
    }
    PCollection<HopRow> rows =
        input
            .apply(name + " (read)", ParDo.of(new CountRowsFn(name, Pipeline.METRIC_NAME_READ)))
            .setCoder(input.getCoder());
    if (sampleSize > 0) {
      rows =
          rows.apply(name + " (sample)", Sample.fixedSizeGlobally(sampleSize))
              .apply(name + " (rows)", ParDo.of(new RowsFn()))
              .setCoder(input.getCoder());
    }
    // A sample size of 0 passes on every row
    return rows.apply(name, ParDo.of(new CountRowsFn(name, Pipeline.METRIC_NAME_WRITTEN)))
        .setCoder(input.getCoder());
  }

  /** Counts the rows that pass. */
  static class CountRowsFn extends DoFn<HopRow, HopRow> {
    @Serial private static final long serialVersionUID = 1L;

    private final org.apache.beam.sdk.metrics.Counter counter;

    CountRowsFn(String transformName, String metric) {
      this.counter = Metrics.counter(metric, transformName);
    }

    @ProcessElement
    public void processElement(ProcessContext context) {
      counter.inc();
      context.output(context.element());
    }
  }

  /** The rows of a sample. */
  static class RowsFn extends DoFn<Iterable<HopRow>, HopRow> {
    @Serial private static final long serialVersionUID = 1L;

    @ProcessElement
    public void processElement(ProcessContext context) {
      context.element().forEach(context::output);
    }
  }
}
