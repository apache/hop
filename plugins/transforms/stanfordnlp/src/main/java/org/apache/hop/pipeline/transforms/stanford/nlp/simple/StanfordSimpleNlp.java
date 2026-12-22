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

package org.apache.hop.pipeline.transforms.stanford.nlp.simple;

import static java.lang.System.arraycopy;
import static java.util.concurrent.ForkJoinPool.commonPool;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.join;
import static org.apache.commons.lang3.StringUtils.trim;
import static org.apache.hop.core.util.Utils.isEmpty;
import static org.apache.hop.pipeline.transforms.stanford.nlp.simple.ParsedSentence.Builder.parsedSentenceBuilder;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;

public class StanfordSimpleNlp extends BaseTransform<StanfordSimpleNlpMeta, StanfordSimpleNlpData> {
  private static final String CONST_STANFORD_SIMPLE_NLP_EXCEPTION_COULDNOT_FIND_FIELD =
      "StanfordSimpleNlp.Exception.CouldnotFindField";
  public static final int OVER_ALLOCATE_SIZE = 10;
  private static final Class<?> PKG = StanfordSimpleNlp.class; // For Translator
  private final int cores = Runtime.getRuntime().availableProcessors();
  private final ExecutorService executor = commonPool();

  /**
   * Whether the pipeline drives its transforms from one thread, as a Beam or Spark worker does. Its
   * row sets are not made for other threads, so the parallel jobs do not write rows themselves:
   * they queue them for the transform's own thread.
   */
  private boolean singleThreaded;

  /** Marks the threads that run the parallel jobs. */
  private static final ThreadLocal<Boolean> IN_WORKER = ThreadLocal.withInitial(() -> false);

  /** A row or an error row that a parallel job wrote in a single-threaded pipeline. */
  @FunctionalInterface
  private interface IPendingOutput {
    void write() throws HopTransformException;
  }

  /** The rows that parallel jobs wrote in a single-threaded pipeline, waiting for the transform. */
  private final Queue<IPendingOutput> pendingOutput = new ConcurrentLinkedQueue<>();

  /** How long draining waits for accepted asynchronous work before abandoning it. */
  private static final long DRAIN_TIMEOUT_MILLIS = 30_000L;

  // Guarded by lock, including reservation before submission.
  private int jobs;
  private Throwable failure;
  // Guards against surfacing the same asynchronous failure twice (finish/checkFailure and dispose).
  private boolean failureReported;
  private final int maxJobs = cores * 100;
  private final Object lock = new Object();
  private ParsedSentence.Builder sentenceBuilder;

  public StanfordSimpleNlp(
      TransformMeta transformMeta,
      StanfordSimpleNlpMeta meta,
      StanfordSimpleNlpData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private void awaitJobs() {
    awaitJobs(DRAIN_TIMEOUT_MILLIS);
  }

  private void awaitJobs(final long timeoutMillis) {
    boolean interrupted = false;
    final long deadline = System.currentTimeMillis() + timeoutMillis;
    try {
      synchronized (lock) {
        long remaining = timeoutMillis;
        while (jobs > 0 && remaining > 0) {
          try {
            lock.wait(remaining);
          } catch (InterruptedException e) {
            // Accepted work should finish before output is closed or resources are disposed, but an
            // interrupted waiter must not hold up the transform or the pipeline.
            interrupted = true;
          }
          remaining = deadline - System.currentTimeMillis();
        }
        if (jobs > 0) {
          // A worker is stuck and no provider timeout applies. Do not block disposal forever: log
          // and
          // abandon the remaining jobs.
          logBasic(
              "Abandoning "
                  + jobs
                  + " asynchronous job(s) that did not finish within "
                  + timeoutMillis
                  + " ms");
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Wait for every accepted job to complete on the normal end-of-input path. Unlike {@link
   * #awaitJobs(long)} there is no timeout: rows that are merely slow must not be lost because the
   * output is closed while workers still run. A stop (see {@link #stopRunning()}) breaks the wait.
   */
  private void awaitJobsUncapped() {
    boolean interrupted = false;
    try {
      synchronized (lock) {
        while (jobs > 0 && !isStopped()) {
          try {
            lock.wait(1_000L);
          } catch (InterruptedException e) {
            // Accepted work should finish before output is closed, but an interrupted waiter must
            // not hold up the transform or the pipeline.
            interrupted = true;
          }
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void checkFailure() throws HopException {
    synchronized (lock) {
      if (failure != null) {
        failureReported = true;
        throw new HopException("Asynchronous processing failed", failure);
      }
    }
  }

  private void finish() throws HopException {
    awaitJobsUncapped();
    writePendingOutput();
    checkFailure();
    setOutputDone();
  }

  /**
   * Waits for the rows of the parallel jobs when a batch of rows is complete, such as at the end of
   * a Beam bundle: they belong to that batch, and the next batch may never come.
   */
  @Override
  public void batchComplete() throws HopException {
    awaitJobsUncapped();
    writePendingOutput();
    checkFailure();
  }

  /** Writes the rows that parallel jobs queued in a single-threaded pipeline, on this thread. */
  private void writePendingOutput() throws HopTransformException {
    for (IPendingOutput output = pendingOutput.poll();
        output != null;
        output = pendingOutput.poll()) {
      output.write();
    }
  }

  @Override
  public void putRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    if (singleThreaded && IN_WORKER.get()) {
      pendingOutput.add(() -> super.putRow(rowMeta, row));
      return;
    }
    // The parallel jobs of a multi-threaded pipeline write one at a time
    synchronized (this) {
      super.putRow(rowMeta, row);
    }
  }

  @Override
  public void putError(
      IRowMeta rowMeta,
      Object[] row,
      long nrErrors,
      String errorDescriptions,
      String fieldNames,
      String errorCodes)
      throws HopTransformException {
    if (singleThreaded && IN_WORKER.get()) {
      pendingOutput.add(
          () -> super.putError(rowMeta, row, nrErrors, errorDescriptions, fieldNames, errorCodes));
      return;
    }
    super.putError(rowMeta, row, nrErrors, errorDescriptions, fieldNames, errorCodes);
  }

  @Override
  public void dispose() {
    // The common pool is shared. Drain our work, but never shut the pool down.
    awaitJobs();
    final boolean shouldLog;
    synchronized (lock) {
      // Only log a failure we have not already surfaced through the run loop, so it is not logged
      // twice; the error accounting below still applies in either case.
      shouldLog = failure != null && !failureReported;
      if (shouldLog) {
        failureReported = true;
      }
    }
    if (failure != null) {
      if (shouldLog) {
        logError("Asynchronous processing failed", failure);
      }
      setErrors(1);
      stopAll();
    }
    super.dispose();
  }

  @Override
  public boolean processRow() throws HopException {
    singleThreaded =
        getPipeline() != null
            && getPipeline().getPipelineType() == PipelineMeta.PipelineType.SingleThreaded;
    writePendingOutput();
    checkFailure();
    Object[] r = getRow(); // Get row from input rowset & set row busy!
    if (r == null) { // no more input to be expected...
      finish();
      return false;
    }

    if (first) {
      first = false;

      // get the RowMeta
      data.previousRowMeta = getInputRowMeta().clone();
      data.NrPrevFields = data.previousRowMeta.size();
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      if (isEmpty(meta.getCorpusField())) {
        throw new HopException(
            BaseMessages.getString(PKG, "StanfordSimpleNlp.Error.CorpusFieldMissing"));
      }
      // cache the position of the field
      cacheIndexPositions();

      sentenceBuilder = parsedSentenceBuilder().includePartOfSpeech(meta.isIncludePartOfSpeech());
    } // End If first

    try {
      process(r);
      if (isRowLevel()) {
        logRowlevel(
            BaseMessages.getString(
                PKG,
                "StanfordSimpleNlp.LineNumber",
                getLinesRead() + " : " + getInputRowMeta().getString(r)));
      }
    } catch (Exception e) {
      // An infrastructure/worker failure must not be attributed to the current input row.
      checkFailure();
      handleRowError(r, e);
    }

    return true;
  }

  private void process(Object[] inputRow) throws HopException {
    String corpus = trim((String) inputRow[data.indexOfCorpusField]);
    if (isBlank(corpus)) {
      return;
    }
    if (meta.isParallelism()) {
      processAsync(corpus, inputRow);
    } else {
      processSync(corpus, inputRow);
    }
  }

  private void handleRowError(Object[] row, Exception e) throws HopException {
    if (!getTransformMeta().isDoingErrorHandling()) {
      throw new HopException("Error processing row", e);
    }
    // Error output has the same serialization requirement as normal output.
    synchronized (this) {
      putError(
          getInputRowMeta(), row, 1, e.toString(), meta.getCorpusField(), "StanfordSimpleNlp001");
    }
  }

  private void processAsync(String text, Object[] inputRow) throws HopException {
    synchronized (lock) {
      while (jobs >= maxJobs && failure == null) {
        try {
          lock.wait();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new HopException("Interrupted waiting for async processing", e);
        }
      }
      checkFailure();
      jobs++;
    }

    try {
      executor.submit(
          () -> {
            IN_WORKER.set(true);
            try {
              try {
                processSync(text, inputRow);
              } catch (Exception e) {
                handleRowError(inputRow, e);
              }
            } catch (Throwable e) {
              synchronized (lock) {
                if (failure == null) {
                  failure = e;
                }
              }
            } finally {
              IN_WORKER.remove();
              synchronized (lock) {
                jobs--;
                lock.notifyAll();
              }
            }
          });
    } catch (RuntimeException | Error e) {
      synchronized (lock) {
        jobs--;
        if (failure == null) {
          failure = e;
        }
        lock.notifyAll();
      }
      checkFailure();
    }
  }

  private void processSync(String corpus, Object[] inputRow) {
    List<ParsedSentence> sentences = sentenceBuilder.buildSentences(inputRow, corpus);
    for (ParsedSentence sentence : sentences) {
      try {
        processSentence(sentence);
      } catch (HopTransformException e) {
        throw new HopRuntimeException(e);
      }
    }
  }

  private void cacheIndexPositions() throws HopException {
    if (data.indexOfCorpusField < 0) {
      data.indexOfCorpusField = data.previousRowMeta.indexOfValue(meta.getCorpusField());
      if (data.indexOfCorpusField < 0) {
        // The field is unreachable !
        throw new HopException(
            BaseMessages.getString(
                PKG,
                CONST_STANFORD_SIMPLE_NLP_EXCEPTION_COULDNOT_FIND_FIELD,
                meta.getCorpusField()));
      }
    }

    for (String field : data.sentenceFields) {
      field = meta.getOutputFieldNamePrefix() + field;
      if (data.indexOfMap.getOrDefault(field, -1) < 0) {
        data.indexOfMap.put(field, data.outputRowMeta.indexOfValue(field));
        if (data.indexOfMap.getOrDefault(field, -1) < 0) {
          // The field is unreachable!
          throw new HopException(
              BaseMessages.getString(
                  PKG, CONST_STANFORD_SIMPLE_NLP_EXCEPTION_COULDNOT_FIND_FIELD, field));
        }
      }
    }

    if (meta.isIncludePartOfSpeech()) {
      for (String field : data.posFields) {
        field = meta.getOutputFieldNamePrefix() + field;
        if (data.indexOfMap.getOrDefault(field, -1) < 0) {
          data.indexOfMap.put(field, data.outputRowMeta.indexOfValue(field));
          if (data.indexOfMap.getOrDefault(field, -1) < 0) {
            // The field is unreachable!
            throw new HopException(
                BaseMessages.getString(
                    PKG, CONST_STANFORD_SIMPLE_NLP_EXCEPTION_COULDNOT_FIND_FIELD, field));
          }
        }
      }

      for (PennTreebankPartOfSpeech e : PennTreebankPartOfSpeech.values()) {
        String field = meta.getOutputFieldNamePrefix() + "penn_treebank_pos_" + e.name();
        if (data.indexOfMap.getOrDefault(field, -1) < 0) {
          data.indexOfMap.put(field, data.outputRowMeta.indexOfValue(field));
          if (data.indexOfMap.getOrDefault(field, -1) < 0) {
            // The field is unreachable!
            throw new HopException(
                BaseMessages.getString(
                    PKG, CONST_STANFORD_SIMPLE_NLP_EXCEPTION_COULDNOT_FIND_FIELD, field));
          }
        }
      }
    }
  }

  private void processSentence(ParsedSentence sentence) throws HopTransformException {

    Object[] outputRow =
        new Object[sentence.getInputRow().length + data.indexOfMap.size() + OVER_ALLOCATE_SIZE];
    arraycopy(sentence.getInputRow(), 0, outputRow, 0, sentence.getInputRow().length);

    outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "text")] =
        sentence.getSentenceText();
    outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "index")] = sentence.getIndex();
    outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "index_start")] =
        sentence.getIndexBegin();
    outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "index_end")] =
        sentence.getIndexEnd();
    outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "character_count")] =
        sentence.getCharacterCount();
    outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "word_count")] =
        sentence.getWordCount();

    if (meta.isIncludePartOfSpeech()) {
      outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "pos_tagged")] =
          join(sentence.getSentencePosTags(), ",");
      outputRow[data.indexOfMap.get(meta.getOutputFieldNamePrefix() + "pos_tags")] =
          sentence.getSentenceTextPosTagged();
      // Count occurrences of the annotations.
      for (PennTreebankPartOfSpeech tag : PennTreebankPartOfSpeech.values()) {
        String field = meta.getOutputFieldNamePrefix() + "penn_treebank_pos_" + tag.name();
        outputRow[data.indexOfMap.get(field)] =
            (long) sentence.getSentencePosBag().getCount(tag.name());
      }
    }

    putRow(data.outputRowMeta, outputRow);
  }
}
