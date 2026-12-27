/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.pipeline.transforms.addsequence;

import java.util.Map;
import org.apache.hop.core.Const;
import org.apache.hop.core.Counter;
import org.apache.hop.core.Counters;
import org.apache.hop.core.IRowSet;
import org.apache.hop.core.database.Database;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

/** Adds a sequential number to a stream of rows. */
public class AddSequence extends BaseTransform<AddSequenceMeta, AddSequenceData> {

  private static final Class<?> PKG = AddSequence.class;
  public static final String CONST_ADD_SEQUENCE_LOG_COULD_NOT_PARSE_COUNTER_VALUE =
      "AddSequence.Log.CouldNotParseCounterValue";

  public AddSequence(
      TransformMeta transformMeta,
      AddSequenceMeta meta,
      AddSequenceData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  public synchronized Object[] addSequence(IRowMeta inputRowMeta, Object[] inputRowData)
      throws HopException {
    Object next;

    if (meta.isCounterUsed()) {
      next = data.counter.getAndNext();
      if (isDetailed()) {
        logDetailed("count name: {0}, next: {1}", data.getLookup(), next);
      }
    } else if (meta.isDatabaseUsed()) {
      try {
        next =
            data.getDb()
                .getNextSequenceValue(
                    data.realSchemaName, data.realSequenceName, meta.getValueName());
      } catch (HopDatabaseException dbe) {
        throw new HopTransformException(
            BaseMessages.getString(
                PKG, "AddSequence.Exception.ErrorReadingSequence", data.realSequenceName),
            dbe);
      }
    } else {
      // This should never happen, but if it does, don't continue!!!
      throw new HopTransformException(
          BaseMessages.getString(PKG, "AddSequence.Exception.NoSpecifiedMethod"));
    }

    if (next != null) {
      Object[] outputRowData = inputRowData;
      if (inputRowData.length < inputRowMeta.size() + 1) {
        outputRowData = RowDataUtil.resizeArray(inputRowData, inputRowMeta.size() + 1);
      }
      outputRowData[inputRowMeta.size()] = next;
      return outputRowData;
    } else {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "AddSequence.Exception.CouldNotFindNextValueForSequence")
              + meta.getValueName());
    }
  }

  @Override
  public boolean processRow() throws HopException {
    // Read the info row before the main input so its rowset is removed and cannot be mixed in.
    if (first && meta.isConfigurationFromTransform()) {
      try {
        readConfigurationRow();
      } catch (HopException e) {
        logError(BaseMessages.getString(PKG, "AddSequence.Log.ErrorInTransform") + e.getMessage());
        setErrors(1);
        stopAll();
        setOutputDone();
        return false;
      }
    }

    // Get row from input rowset & set row busy!
    Object[] r = getRow();
    if (r == null) {
      // no more input to be expected...
      setOutputDone();
      return false;
    }

    if (first) {
      first = false;
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);
    }

    if (isRowLevel()) {
      logRowlevel(
          BaseMessages.getString(PKG, "AddSequence.Log.ReadRow")
              + getLinesRead()
              + " : "
              + getInputRowMeta().getString(r));
    }

    final Object[] outputRowData;
    try {
      outputRowData = addSequence(getInputRowMeta(), r);
      // Log with the output metadata before an inline consumer can mutate the row.
      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(PKG, "AddSequence.Log.WriteRow")
                + (getLinesWritten() + 1)
                + " : "
                + data.outputRowMeta.getString(outputRowData));
      }
    } catch (HopException e) {
      logError(BaseMessages.getString(PKG, "AddSequence.Log.ErrorInTransform") + e.getMessage());
      setErrors(1);
      stopAll();
      setOutputDone(); // signal end to receiver(s)
      return false;
    }

    // addSequence has released both the transform monitor and the counter lock. Let transport
    // failures propagate rather than reporting an inline consumer failure as a sequence failure.
    putRow(data.outputRowMeta, outputRowData);
    if (checkFeedback(getLinesRead()) && isBasic()) {
      logBasic(BaseMessages.getString(PKG, "AddSequence.Log.LineNumber") + getLinesRead());
    }
    return true;
  }

  @Override
  public boolean init() {
    ExecutionAttributes.mergeExportable(
        this,
        Map.of(
            "hop.transform.sequence.is_database",
            meta.isDatabaseUsed(),
            "hop.transform.sequence.is_counter",
            meta.isCounterUsed()));
    ExecutionAttributes.merge(
        this,
        Map.of(
            "hop.transform.sequence.configuration_from_transform",
            meta.isConfigurationFromTransform()));

    if (super.init()) {
      data.realSchemaName = resolve(meta.getSchemaName());
      data.realSequenceName = resolve(meta.getSequenceName());
      if (meta.isDatabaseUsed()) {

        if (Utils.isEmpty(meta.getConnection())) {
          logError(
              BaseMessages.getString(
                  PKG, "AddSequence.Init.ConnectionMissing", getTransformName()));
          return false;
        }

        DatabaseMeta databaseMeta = getPipelineMeta().findDatabase(meta.getConnection(), variables);
        Database db = new Database(this, this, databaseMeta);
        data.setDb(db);
        try {
          data.getDb().connect();
          if (isDetailed()) {
            logDetailed(BaseMessages.getString(PKG, "AddSequence.Log.ConnectedDB"));
          }
          return true;
        } catch (HopDatabaseException dbe) {
          logError(
              BaseMessages.getString(PKG, "AddSequence.Log.CouldNotConnectToDB")
                  + dbe.getMessage());
        }
      } else if (meta.isCounterUsed()) {
        if (meta.isConfigurationFromTransform()) {
          // The counter is created from the info row on the first processRow call.
          if (Utils.isEmpty(Const.trim(resolve(meta.getStartField())))
              || Utils.isEmpty(Const.trim(resolve(meta.getEndField())))
              || Utils.isEmpty(Const.trim(resolve(meta.getIncrementField())))) {
            logError(BaseMessages.getString(PKG, "AddSequence.Log.ConfigurationFieldsMissing"));
            return false;
          }
          return true;
        }

        // Do the environment translations of the counter values.
        boolean doAbort = false;
        try {
          data.start = Long.parseLong(resolve(meta.getStartAt()));
        } catch (NumberFormatException ex) {
          logError(
              BaseMessages.getString(
                  PKG,
                  CONST_ADD_SEQUENCE_LOG_COULD_NOT_PARSE_COUNTER_VALUE,
                  "start",
                  meta.getStartAt(),
                  resolve(meta.getStartAt()),
                  ex.getMessage()));
          doAbort = true;
        }

        try {
          data.increment = Long.parseLong(resolve(meta.getIncrementBy()));
        } catch (NumberFormatException ex) {
          logError(
              BaseMessages.getString(
                  PKG,
                  CONST_ADD_SEQUENCE_LOG_COULD_NOT_PARSE_COUNTER_VALUE,
                  "increment",
                  meta.getIncrementBy(),
                  resolve(meta.getIncrementBy()),
                  ex.getMessage()));
          doAbort = true;
        }

        try {
          data.maximum = Long.parseLong(resolve(meta.getMaxValue()));
        } catch (NumberFormatException ex) {
          logError(
              BaseMessages.getString(
                  PKG,
                  CONST_ADD_SEQUENCE_LOG_COULD_NOT_PARSE_COUNTER_VALUE,
                  "increment",
                  meta.getMaxValue(),
                  resolve(meta.getMaxValue()),
                  ex.getMessage()));
          doAbort = true;
        }

        if (doAbort) {
          return false;
        }

        createCounter(data.start, data.increment, data.maximum);
        return true;
      } else {
        logError(
            BaseMessages.getString(PKG, "AddSequence.Log.PipelineCountersHashtableNotAllocated"));
      }
    } else {
      logError(BaseMessages.getString(PKG, "AddSequence.Log.NeedToSelectSequence"));
    }

    return false;
  }

  @Override
  public void dispose() {

    if (meta.isCounterUsed()) {
      if (data.getLookup() != null) {
        Counters.getInstance().removeCounter(data.getLookup());
      }
      data.counter = null;
    }

    if (meta.isDatabaseUsed() && data.getDb() != null) {
      data.getDb().disconnect();
    }

    super.dispose();
  }

  @Override
  public void cleanup() {
    super.cleanup();
  }

  /**
   * Read the single configuration row and create the counter from its start, end, and increment
   * fields. Zero rows or more than one row is an error.
   */
  private void readConfigurationRow() throws HopException {
    String sourceName = meta.getConfigurationTransform();
    IRowSet rowSet = findInputRowSet(sourceName);
    if (rowSet == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "AddSequence.Exception.ConfigurationTransformNotFound", sourceName));
    }

    Object[] row = getRowFrom(rowSet);
    if (row == null) {
      // Distributed over several copies of this transform, the single row only reaches one of them.
      String key =
          getTransformMeta().getCopies(this) > 1
              ? "AddSequence.Exception.ConfigurationRowMissingInCopy"
              : "AddSequence.Exception.ConfigurationRowMissing";
      throw new HopTransformException(
          BaseMessages.getString(PKG, key, sourceName, Integer.toString(getCopy())));
    }
    Object[] extra = getRowFrom(rowSet);
    if (extra != null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "AddSequence.Exception.ConfigurationRowNotSingle", sourceName));
    }

    IRowMeta rowMeta = rowSet.getRowMeta();
    if (rowMeta == null) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG, "AddSequence.Exception.ConfigurationRowHasNoFields", sourceName));
    }

    long start = readConfigurationValue(rowMeta, row, resolve(meta.getStartField()));
    long end = readConfigurationValue(rowMeta, row, resolve(meta.getEndField()));
    long increment = readConfigurationValue(rowMeta, row, resolve(meta.getIncrementField()));
    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG, "AddSequence.Log.ReadConfiguration", sourceName, start, end, increment));
    }
    createCounter(start, increment, end);
  }

  private long readConfigurationValue(IRowMeta rowMeta, Object[] row, String fieldName)
      throws HopException {
    String name = Const.trim(fieldName);
    int index = Utils.isEmpty(name) ? -1 : rowMeta.indexOfValue(name);
    if (index < 0) {
      throw new HopTransformException(
          BaseMessages.getString(PKG, "AddSequence.Exception.ConfigurationFieldNotFound", name));
    }
    try {
      Long value = rowMeta.getValueMeta(index).getInteger(row[index]);
      if (value == null) {
        throw new HopTransformException(
            BaseMessages.getString(PKG, "AddSequence.Exception.ConfigurationFieldIsNull", name));
      }
      return value;
    } catch (HopTransformException e) {
      throw e;
    } catch (HopValueException e) {
      throw new HopTransformException(
          BaseMessages.getString(
              PKG,
              "AddSequence.Exception.ConfigurationFieldNotNumeric",
              name,
              String.valueOf(row[index]),
              e.getMessage()),
          e);
    }
  }

  /**
   * One counter is shared by every copy of this transform. Synchronize on the pipeline so the first
   * copy creates it and the others reuse it.
   */
  private void createCounter(long start, long increment, long maximum) {
    data.start = start;
    data.increment = increment;
    data.maximum = maximum;

    String realCounterName = resolve(meta.getCounterName());
    if (!Utils.isEmpty(realCounterName)) {
      data.setLookup(lookupCounterName(realCounterName));
    } else {
      data.setLookup(lookupCounterName(meta.getValueName()));
    }

    synchronized (getPipeline()) {
      if (isDetailed()) {
        logDetailed("init counter name: {0}", data.getLookup());
      }
      data.counter =
          Counters.getInstance()
              .getOrUpdateCounter(
                  data.getLookup(), new Counter(data.start, data.increment, data.maximum));
    }
  }

  /**
   * Build a unique identifier for this pipeline run.
   *
   * @param counterName counter name
   * @return unique key
   */
  private String lookupCounterName(String counterName) {
    // unique per run
    String scope = getPipeline().getContainerId();
    if (Utils.isEmpty(scope)) {
      // fallback: unique per run as well
      scope = getPipeline().getLogChannelId();
    }
    return "@@sequence:" + scope + ":" + counterName;
  }
}
