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

package org.apache.hop.pipeline.transforms.languagemodelchat;

import static java.lang.System.arraycopy;
import static java.time.Duration.between;
import static java.time.Instant.now;
import static java.util.concurrent.Executors.newWorkStealingPool;
import static java.util.concurrent.ForkJoinPool.commonPool;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.commons.lang3.StringUtils.trim;
import static org.apache.hop.core.util.Utils.isEmpty;
import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ui.i18nUtil.i18n;

import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.Content;
import dev.langchain4j.data.message.TextContent;
import dev.langchain4j.model.chat.response.ChatResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.execution.context.ExecutionContexts;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.FilePartReader;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.LanguageModel;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.LanguageModelFacade;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.ModelNotFound;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate;

public class LanguageModelChat extends BaseTransform<LanguageModelChatMeta, LanguageModelChatData> {
  public static final int OVER_ALLOCATE_SIZE = 10;
  private static final Class<?> PKG = LanguageModelChat.class; // For Translator
  public static final String CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD =
      "LanguageModelChat.Exception.CouldnotFindField";
  public static final String CONST_MODEL_TYPE = "model_type";

  private final Map<LanguageModel, LanguageModelFacade> facadeMap = new ConcurrentHashMap<>();
  private LanguageModelChatMeta modelMeta;

  @SuppressWarnings("java:S3077") // thread-safe type, volatile only publishes it
  private volatile ExecutorService executor;

  private volatile boolean ownsExecutor;
  private final int cores = Runtime.getRuntime().availableProcessors();
  private final AtomicInteger jobs = new AtomicInteger(0);
  private final int maxJobs = cores * 100;

  /** How long draining waits for accepted asynchronous work before abandoning it. */
  private static final long DRAIN_TIMEOUT_MILLIS = 30_000L;

  private final Object lock = new Object();

  /**
   * Whether the pipeline drives its transforms from one thread, as a Beam or Spark worker does. Its
   * row sets are not made for other threads, so the workers do not write rows themselves: they
   * queue them for the transform's own thread.
   */
  private boolean singleThreaded;

  /** Marks the threads that call the model. */
  private static final ThreadLocal<Boolean> IN_WORKER = ThreadLocal.withInitial(() -> false);

  /** A row or an error row that a worker wrote in a single-threaded pipeline. */
  @FunctionalInterface
  private interface IPendingOutput {
    void write() throws HopTransformException;
  }

  /** The rows that workers wrote in a single-threaded pipeline, waiting for the transform. */
  private final Queue<IPendingOutput> pendingOutput = new ConcurrentLinkedQueue<>();

  public LanguageModelChat(
      TransformMeta transformMeta,
      LanguageModelChatMeta meta,
      LanguageModelChatData data,
      int copyNr,
      PipelineMeta pipelineMeta,
      Pipeline pipeline) {
    super(transformMeta, meta, data, copyNr, pipelineMeta, pipeline);
  }

  private void finish() throws HopTransformException {
    awaitJobsUncapped();
    writePendingOutput();
    shutdownOwnedExecutor();

    setOutputDone();
  }

  private void awaitJobs() {
    awaitJobs(DRAIN_TIMEOUT_MILLIS);
  }

  private void awaitJobs(long timeoutMillis) {
    boolean interrupted = false;
    final long deadline = System.currentTimeMillis() + timeoutMillis;
    try {
      synchronized (lock) {
        long remaining = timeoutMillis;
        while (jobs.get() > 0 && remaining > 0) {
          try {
            lock.wait(remaining);
          } catch (InterruptedException e) {
            // Accepted work should finish before output is closed or resources are disposed, but an
            // interrupted waiter must not hold up the transform or the pipeline forever.
            interrupted = true;
          }
          remaining = deadline - System.currentTimeMillis();
        }
        if (jobs.get() > 0) {
          // A worker is stuck and no provider timeout applies. Do not block disposal forever: log
          // and
          // abandon the remaining jobs.
          logBasic(
              "Abandoning "
                  + jobs.get()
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
   * output is closed (and the facades dropped) while workers still run. A stop breaks the wait.
   */
  private void awaitJobsUncapped() {
    boolean interrupted = false;
    try {
      synchronized (lock) {
        while (jobs.get() > 0 && !isStopped()) {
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

  /**
   * Waits for the rows of the accepted jobs when a batch of rows is complete, such as at the end of
   * a Beam bundle: they belong to that batch, and the next batch may never come.
   */
  @Override
  public void batchComplete() throws HopException {
    awaitJobsUncapped();
    writePendingOutput();
  }

  /** Writes the rows that workers queued in a single-threaded pipeline, on this thread. */
  private void writePendingOutput() throws HopTransformException {
    for (IPendingOutput output = pendingOutput.poll();
        output != null;
        output = pendingOutput.poll()) {
      output.write();
    }
  }

  @Override
  public boolean init() {
    singleThreaded =
        getPipeline() != null
            && getPipeline().getPipelineType() == PipelineMeta.PipelineType.SingleThreaded;
    getExtensionDataMap()
        .put(
            ExecutionContexts.ATTRIBUTES_EXTENSION_DATA_KEY,
            Map.of(
                "hop.ai.mock", meta.isMock(),
                "hop.ai.output_chat_json", meta.isOutputChatJson()));
    return super.init();
  }

  @Override
  public boolean processRow() throws HopException {
    writePendingOutput();
    Object[] r = getRow(); // Get row from input rowset & set row busy!
    if (r == null) { // no more input to be expected...
      finish();
      return false;
    }

    if (first) {
      first = false;

      // get the RowMeta
      data.previousRowMeta = getInputRowMeta().clone();
      data.nrPrevFields = data.previousRowMeta.size();
      data.outputRowMeta = getInputRowMeta().clone();
      meta.getFields(data.outputRowMeta, getTransformName(), null, null, this, metadataProvider);

      modelMeta = LanguageModelChatAiProviderSupport.resolve(meta, this, metadataProvider);
      facadeMap.put(
          new LanguageModel(modelMeta),
          new LanguageModelFacade(variables, modelMeta, getLogChannel()));

      ownsExecutor = meta.getParallelism() != 0;
      executor =
          ownsExecutor
              ? newWorkStealingPool(meta.getParallelism() < 0 ? cores : meta.getParallelism())
              : commonPool();

      if (isEmpty(meta.getInputField()) && !usesPromptTemplate()) {
        throw new HopException(
            BaseMessages.getString(PKG, "LanguageModelChat.Error.InputFieldMissing"));
      }
      if (usesFileField() && meta.isInputChatJson()) {
        throw new HopException(i18n("LanguageModelChat.Error.FileFieldWithChatJson"));
      }
      if (usesPromptTemplate()) {
        // Author-written text: parse once, resolve variables and field placeholders per row.
        data.promptTemplate = PromptTemplate.parse(meta.getPromptTemplate());
      }
      // cache the position of the field
      cacheIndexPositions();
    } // End If first

    try {
      process(r);

      if (isRowLevel()) {
        logRowlevel(
            i18n(
                "LanguageModelChat.LineNumber",
                getLinesRead() + " : " + getInputRowMeta().getString(r)));
      }
    } catch (Exception e) {

      String errorMessage;
      if (getTransformMeta().isDoingErrorHandling()) {
        errorMessage = e.toString();
      } else {
        logError(i18n("LanguageModelChat.ErrorInTransformRunning") + e.getMessage());
        setErrors(1);
        stopAll();
        setOutputDone(); // signal end to receiver(s)
        return false;
      }
      // Simply add this row to the error row
      putError(getInputRowMeta(), r, 1, errorMessage, meta.getInputField(), "LanguageModelChat001");
    }

    return true;
  }

  /** Whether a row field names a file to send after the prompt. */
  private boolean usesFileField() {
    return isNotBlank(meta.getFileField());
  }

  /** Whether the dialog-level prompt template replaces the input field as the prompt source. */
  private boolean usesPromptTemplate() {
    return isNotBlank(meta.getPromptTemplate());
  }

  private void process(Object[] inputRow) {
    String message = null;
    if (!usesPromptTemplate()) {
      message = trim((String) inputRow[data.indexOfInputField]);
      if (isBlank(message)) {
        return;
      }
    }

    synchronized (lock) {
      while (jobs.get() >= maxJobs && !isStopped()) {
        try {
          lock.wait();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new HopRuntimeException(e);
        }
      }
    }

    if (isStopped()) {
      return;
    }
    // Final for the worker lambda: in template mode the message is resolved there from the row.
    final String promptMessage = message;
    jobs.incrementAndGet();
    try {
      executor.submit(
          () -> {
            IN_WORKER.set(true);
            try {
              processSync(inputRow, promptMessage);
            } catch (Exception e) {
              try {
                if (getTransformMeta().isDoingErrorHandling()) {
                  String errorMessage = e.toString();
                  putError(
                      getInputRowMeta(),
                      inputRow,
                      1L,
                      errorMessage,
                      meta.getInputField(),
                      "LanguageModelChat001");
                } else {
                  logError(i18n("LanguageModelChat.ErrorInTransformRunning") + e.getMessage(), e);
                  setErrors(1L);
                  stopAll();
                }
              } catch (HopTransformException ex) {
                logError(e.getMessage(), e);
                logError(ex.getMessage(), ex);
                if (!getTransformMeta().isDoingErrorHandling()) {
                  setErrors(1L);
                  stopAll();
                }
              }
            } finally {
              IN_WORKER.remove();
              jobFinished();
            }
          });
    } catch (RejectedExecutionException e) {
      jobFinished();
      if (!isStopped()) {
        throw e;
      }
    }
  }

  private void jobFinished() {
    jobs.decrementAndGet();
    synchronized (lock) {
      lock.notifyAll();
    }
  }

  private void shutdownOwnedExecutor() {
    if (ownsExecutor && executor != null) {
      // Accepted tasks still drain. Never await this executor from a worker stopping the pipeline.
      executor.shutdown();
    }
  }

  @Override
  public void stopRunning() throws HopException {
    setStopped(true);
    shutdownOwnedExecutor();
    synchronized (lock) {
      lock.notifyAll();
    }
    super.stopRunning();
  }

  @Override
  public void dispose() {
    shutdownOwnedExecutor();
    awaitJobs();
    // The runner disposes after processRow returns, which need not have reached normal EOF after
    // a stop or failure. Keep facades alive until every accepted worker has left processSync.
    facadeMap.clear();
    super.dispose();
  }

  private void processSync(Object[] inputRow, String message) throws HopException {

    Long inputTokenCount = null;
    Long outputTokenCount = null;
    Long totalTokenCount = null;
    Long inferenceTime = null;
    String finishReason = null;
    String output = null;

    LanguageModel model = new LanguageModel(modelMeta);
    LanguageModelFacade facade = facadeMap.get(model);

    // Resolve the prompt text. The dialog-level template is author-written, so its {{field:...}}
    // placeholders and ${VAR} variables resolve unconditionally. Row data only resolves when the
    // pipeline author opted in: evaluating it as a template unconditionally would change existing
    // pipelines. Chat JSON input is never scanned. Inserted values are never re-scanned. Failures
    // flow into the error handling below.
    String resolvedMessage = message;
    List<ChatMessage> messageList = null;
    List<Content> contents = null;
    if (usesPromptTemplate()) {
      if (data.promptTemplate.hasFileReferences() && !meta.isInputChatJson()) {
        // Author-written template with file references: resolve to parts and read the files
        // through VFS. Row data never resolves file references, so this branch is template-only.
        List<PromptTemplate.Part> parts =
            data.promptTemplate.resolveParts(
                data.previousRowMeta, inputRow, text -> variables.resolve(text));
        contents = new FilePartReader(meta, variables, data.fileContentCache).toContents(parts);
        if (contents.isEmpty()) {
          // Everything resolved to nothing: skip the row like a blank prompt.
          logDetailed(i18n("LanguageModelChat.PromptTemplate.BlankPrompt"));
          return;
        }
      } else {
        resolvedMessage =
            data.promptTemplate.resolve(
                data.previousRowMeta, inputRow, text -> variables.resolve(text));
        if (isBlank(resolvedMessage)) {
          // A template that resolved to nothing must not reach inputToChatMessages, which rejects
          // empty messages. Skip the row like process() skips a blank input prompt.
          logDetailed(i18n("LanguageModelChat.PromptTemplate.BlankPrompt"));
          return;
        }
      }
    } else if (meta.isResolvePlaceholders() && !meta.isInputChatJson()) {
      resolvedMessage = PromptTemplate.parse(message).resolve(data.previousRowMeta, inputRow);
      if (isBlank(resolvedMessage)) {
        // A placeholder that resolved to nothing must not reach inputToChatMessages, which rejects
        // empty messages. Skip the row like process() skips a blank input prompt.
        logDetailed(i18n("LanguageModelChat.PromptTemplate.BlankPrompt"));
        return;
      }
    }
    Content file = fileFieldContent(inputRow);
    if (file != null) {
      // The file goes after the prompt, in the same user message.
      if (contents == null) {
        contents = new ArrayList<>();
        contents.add(TextContent.from(resolvedMessage));
      }
      contents.add(file);
    }
    if (contents != null) {
      messageList = facade.contentsToChatMessages(contents);
    } else {
      messageList = facade.inputToChatMessages(resolvedMessage);
    }

    if (meta.isMock()) {
      inputTokenCount = -1L;
      outputTokenCount = -1L;
      totalTokenCount = -1L;
      inferenceTime = -1L;
      finishReason = "MOCK";

      if (meta.isOutputChatJson()) {
        output = facade.messagesToOutput(messageList, meta.getMockOutputValue());
      } else {
        output = meta.getMockOutputValue();
      }
    } else {
      Instant inferenceStart = now();
      try {
        ChatResponse ai = facade.chat(messageList);
        inferenceTime = between(inferenceStart, now()).toMillis();
        inputTokenCount =
            ai.tokenUsage() == null || ai.tokenUsage().inputTokenCount() == null
                ? null
                : ai.tokenUsage().inputTokenCount().longValue();
        outputTokenCount =
            ai.tokenUsage() == null || ai.tokenUsage().outputTokenCount() == null
                ? null
                : ai.tokenUsage().outputTokenCount().longValue();
        totalTokenCount =
            ai.tokenUsage() == null || ai.tokenUsage().totalTokenCount() == null
                ? null
                : ai.tokenUsage().totalTokenCount().longValue();
        finishReason = ai.finishReason() == null ? null : ai.finishReason().name();
        if (meta.isOutputChatJson()) {
          output = facade.messagesToOutput(messageList, ai.aiMessage().text());
        } else {
          output = ai.aiMessage().text();
        }
      } catch (Exception e) {
        inferenceTime = between(inferenceStart, now()).toMillis();
        finishReason = "ERROR";
        output =
            ModelNotFound.describe(e, resolve(model.getName()), resolve(meta.getAiProviderName()));
        if (ModelNotFound.isModelNotFound(e)) {
          // The output explains what to do; keep what the provider said for the log.
          logDetailed(i18n("LanguageModelChat.ModelNotFound.ProviderAnswer", e.getMessage()));
        }
      }
    }

    int newFields = 8;
    Object[] outputRow = new Object[inputRow.length + newFields + OVER_ALLOCATE_SIZE];
    arraycopy(inputRow, 0, outputRow, 0, inputRow.length);

    outputRow[data.indexOfIdentifier] =
        isNotBlank(meta.getIdentifierValue()) ? meta.getIdentifierValue() : model.getName();
    outputRow[data.indexOfModelType] = model.getType().code();
    outputRow[data.indexOfModelName] = model.getName();
    outputRow[data.indexOfFinishReason] = finishReason;
    outputRow[data.indexOfInputTokenCount] = inputTokenCount;
    outputRow[data.indexOfOutputTokenCount] = outputTokenCount;
    outputRow[data.indexOfTotalTokenCount] = totalTokenCount;
    outputRow[data.indexOfInferenceTime] = inferenceTime;
    outputRow[data.indexOfOutput] = output;

    putRow(data.outputRowMeta, outputRow);
  }

  /**
   * The file named by the file field of this row, read through VFS as the file usage says, or null
   * without a file field or when the field is empty.
   */
  private Content fileFieldContent(Object[] inputRow) throws HopException {
    if (data.indexOfFileField < 0) {
      return null;
    }
    String path = data.previousRowMeta.getString(inputRow, data.indexOfFileField);
    if (isBlank(path)) {
      return null;
    }
    return new FilePartReader(meta, variables, data.fileContentCache)
        .readAttachment(meta.getFileUsage(), path.trim());
  }

  private void cacheIndexPositions() throws HopException {
    if (!usesPromptTemplate() && data.indexOfInputField < 0) {
      data.indexOfInputField = data.previousRowMeta.indexOfValue(meta.getInputField());
      if (data.indexOfInputField < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, meta.getInputField()));
      }
    }
    if (usesFileField() && data.indexOfFileField < 0) {
      data.indexOfFileField = data.previousRowMeta.indexOfValue(meta.getFileField());
      if (data.indexOfFileField < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, meta.getFileField()));
      }
    }
    String outputPrefix = meta.getOutputFieldNamePrefix();

    if (data.indexOfIdentifier < 0) {
      data.indexOfIdentifier = data.outputRowMeta.indexOfValue(outputPrefix + "identifier");
      if (data.indexOfIdentifier < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, CONST_MODEL_TYPE));
      }
    }
    if (data.indexOfModelType < 0) {
      data.indexOfModelType = data.outputRowMeta.indexOfValue(outputPrefix + CONST_MODEL_TYPE);
      if (data.indexOfModelType < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, CONST_MODEL_TYPE));
      }
    }
    if (data.indexOfModelName < 0) {
      data.indexOfModelName = data.outputRowMeta.indexOfValue(outputPrefix + "model_name");
      if (data.indexOfModelName < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "model_name"));
      }
    }
    if (data.indexOfFinishReason < 0) {
      data.indexOfFinishReason = data.outputRowMeta.indexOfValue(outputPrefix + "finish_reason");
      if (data.indexOfFinishReason < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "finish_reason"));
      }
    }
    if (data.indexOfInputTokenCount < 0) {
      data.indexOfInputTokenCount =
          data.outputRowMeta.indexOfValue(outputPrefix + "input_token_count");
      if (data.indexOfInputTokenCount < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "input_token_count"));
      }
    }
    if (data.indexOfOutputTokenCount < 0) {
      data.indexOfOutputTokenCount =
          data.outputRowMeta.indexOfValue(outputPrefix + "output_token_count");
      if (data.indexOfOutputTokenCount < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "output_token_count"));
      }
    }
    if (data.indexOfTotalTokenCount < 0) {
      data.indexOfTotalTokenCount =
          data.outputRowMeta.indexOfValue(outputPrefix + "total_token_count");
      if (data.indexOfTotalTokenCount < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "total_token_count"));
      }
    }
    if (data.indexOfInferenceTime < 0) {
      data.indexOfInferenceTime = data.outputRowMeta.indexOfValue(outputPrefix + "inference_time");
      if (data.indexOfInferenceTime < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "inference_time"));
      }
    }
    if (data.indexOfOutput < 0) {
      data.indexOfOutput = data.outputRowMeta.indexOfValue(outputPrefix + "output");
      if (data.indexOfOutput < 0) {
        throw new HopException(
            i18n(CONST_LANGUAGE_MODEL_CHAT_EXCEPTION_COULDNOT_FIND_FIELD, "output"));
      }
    }
  }

  @Override
  public void putRow(IRowMeta rowMeta, Object[] row) throws HopTransformException {
    if (singleThreaded && IN_WORKER.get()) {
      pendingOutput.add(() -> super.putRow(rowMeta, row));
      return;
    }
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
    synchronized (this) {
      super.putError(rowMeta, row, nrErrors, errorDescriptions, fieldNames, errorCodes);
    }
  }
}
