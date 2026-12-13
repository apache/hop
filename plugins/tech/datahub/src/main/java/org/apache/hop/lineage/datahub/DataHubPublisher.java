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

package org.apache.hop.lineage.datahub;

import java.util.ArrayList;
import java.util.List;
import lombok.Setter;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.lineage.LineagePublisher;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.spi.ILineageSink;
import org.apache.hop.lineage.spi.LineageSinkHealth;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.workflow.WorkflowMeta;

/**
 * Publishes the pipelines and workflows of a folder to DataHub without running them: each as a flow
 * with its transforms or actions as tasks, the tables and files they declare as their inputs and
 * outputs, and the layouts of those files as dataset schemas. It writes through a DataHub {@link
 * LineageSink}, so the entities are the ones the runs report to, as {@link LineagePublisher} does
 * for any sink.
 *
 * <p>With {@code includingDocumentation} set it also publishes what {@code hop doc} writes for each
 * pipeline and workflow as a DataHub document (DataHub 1.7 and later), related to its flow and
 * tasks, under a document of the project.
 */
public final class DataHubPublisher {

  /** How long to wait for DataHub to accept what was published. */
  static final long DELIVERY_TIMEOUT_MS = LineagePublisher.DELIVERY_TIMEOUT_MS;

  /** How long to wait for DataHub to take the first document, before the others are sent. */
  static final long FIRST_DOCUMENT_TIMEOUT_MS = 30_000L;

  /** The name of the project, set when a project is used. */
  static final String VAR_PROJECT_NAME = "HOP_PROJECT_NAME";

  /**
   * What a publication did.
   *
   * @param pipelines the pipelines published
   * @param workflows the workflows published
   * @param unreadable the files that could not be read, and were skipped
   * @param undocumented the files that are published, but whose documentation could not be written
   * @param documentationNotPublished why the documentation was not published, or null
   * @param health how the delivery to DataHub went
   */
  public record Result(
      int pipelines,
      int workflows,
      List<String> unreadable,
      List<String> undocumented,
      String documentationNotPublished,
      LineageSinkHealth health) {

    /** Whether everything was read and DataHub accepted all of it. */
    public boolean isSuccess() {
      return unreadable.isEmpty()
          && undocumented.isEmpty()
          && documentationNotPublished == null
          && health != null
          && health.waiting() == 0
          && health.rejected() == 0
          && health.dropped() == 0;
    }
  }

  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final ILogChannel log;

  /**
   * Whether to publish what {@code hop doc} writes for each pipeline and workflow as well, as
   * DataHub documents: DataHub 1.7 or later, an earlier version refuses them.
   */
  @Setter private boolean includingDocumentation;

  /** Whether the documentation lists the parameters, as {@code hop doc -ip} does. */
  @Setter private boolean includingParameters;

  /** Whether the documentation has the text of the notes, as {@code hop doc -in} does. */
  @Setter private boolean includingNotes;

  public DataHubPublisher(
      IVariables variables, IHopMetadataProvider metadataProvider, ILogChannel log) {
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.log = log;
  }

  /**
   * Publishes every pipeline and workflow in {@code folder} and its subfolders.
   *
   * @param sinkName the name of a lineage sink of type DataHub
   * @param folder the folder, variables allowed
   * @throws HopException when the sink can't be used, or the folder doesn't exist
   */
  public Result publish(String sinkName, String folder) throws HopException {
    LineagePublisher publisher = new LineagePublisher(variables, metadataProvider, log);
    LineageSink lineageSink = publisher.load(sinkName);
    if (!(lineageSink.getSink() instanceof DataHubSinkConfiguration)) {
      throw new HopException("Lineage sink '" + lineageSink.getName() + "' is not a DataHub sink");
    }
    ILineageSink sink = publisher.startSink(lineageSink);
    List<String> undocumented = new ArrayList<>();
    List<LineageEvent> documents = new ArrayList<>();
    String documentationNotPublished = null;
    LineagePublisher.Result published;
    LineageSinkHealth health;
    try {
      DocumentationWriter documentation = includingDocumentation ? documentationWriter() : null;
      String project = variables.getVariable(VAR_PROJECT_NAME);
      published =
          publisher.publish(
              sink,
              folder,
              documentation == null
                  ? null
                  : (filename, relativeFile, meta, events) ->
                      addDocument(
                          documents,
                          undocumented,
                          filename,
                          () ->
                              meta instanceof PipelineMeta pipeline
                                  ? documentation.pipeline(
                                      events.get(0), pipeline, relativeFile, project)
                                  : documentation.workflow(
                                      events.get(0), (WorkflowMeta) meta, relativeFile, project)));
      LineagePublisher.deliver(sink, DELIVERY_TIMEOUT_MS);
      documentationNotPublished = publishDocuments(sink, documents);
      health = sink.health();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Publishing to DataHub was interrupted", e);
    } finally {
      sink.shutdown();
    }
    return new Result(
        published.pipelines(),
        published.workflows(),
        published.unreadable(),
        undocumented,
        documentationNotPublished,
        health);
  }

  /** Writes the document of one file. */
  @FunctionalInterface
  private interface DocumentSource {
    LineageEvent document() throws Exception;
  }

  /**
   * Adds the documentation of a file that is already published. When it can't be written, the
   * file's lineage stays published and only its document is left out.
   */
  private void addDocument(
      List<LineageEvent> documents,
      List<String> undocumented,
      String filename,
      DocumentSource source) {
    try {
      documents.add(source.document());
    } catch (Exception e) {
      undocumented.add(filename);
      log.logError(
          "Unable to write the documentation of "
              + filename
              + ", its lineage is published without it: "
              + e.getMessage());
    }
  }

  /**
   * Sends the documents after the pipelines and workflows are delivered, so a DataHub that refuses
   * documents (before 1.7) refuses only them. The first goes alone: when DataHub doesn't take it,
   * the others are not sent.
   *
   * <p>Package-private for tests.
   *
   * @return why the documents were not published, or null when they were
   */
  String publishDocuments(ILineageSink sink, List<LineageEvent> documents)
      throws HopException, InterruptedException {
    if (documents.isEmpty()) {
      return null;
    }
    LineageSinkHealth before = sink.health();
    if (before == null) {
      // The sink doesn't keep count, so a refused first document can't be told apart: send all.
      sink.accept(documents);
      LineagePublisher.deliver(sink, DELIVERY_TIMEOUT_MS);
      return null;
    }
    if (before.waiting() > 0) {
      return notPublished(
          "The documentation is not published: DataHub did not receive all pipelines and workflows"
              + " in time");
    }
    sink.accept(documents.subList(0, 1));
    LineagePublisher.deliver(sink, FIRST_DOCUMENT_TIMEOUT_MS);
    LineageSinkHealth after = sink.health();
    if (after == null) {
      // The sink stopped keeping count: nothing tells the first document was refused.
      after = before;
    }
    String error = after.lastError() == null ? "" : ": " + after.lastError();
    if (after.rejected() > before.rejected() || after.dropped() > before.dropped()) {
      return notPublished(
          "DataHub refused the documentation, which needs DataHub 1.7 or later; it is not"
              + " published"
              + error);
    }
    if (after.waiting() > 0) {
      return notPublished(
          "The documentation is not published: DataHub did not take the first document in time"
              + error);
    }
    sink.accept(documents.subList(1, documents.size()));
    LineagePublisher.deliver(sink, DELIVERY_TIMEOUT_MS);
    return null;
  }

  private String notPublished(String why) {
    log.logError(why);
    return why;
  }

  private DocumentationWriter documentationWriter() throws HopException {
    try {
      return new DocumentationWriter(variables, log, includingParameters, includingNotes);
    } catch (LinkageError e) {
      throw new HopException(
          "Publishing documentation needs the documentation plugin (hop doc), which is not"
              + " installed",
          e);
    }
  }
}
