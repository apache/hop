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

package org.apache.hop.lineage;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSelectInfo;
import org.apache.commons.vfs2.FileSelector;
import org.apache.commons.vfs2.FileType;
import org.apache.hop.base.AbstractMeta;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.parameters.UnknownParamException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.hub.LineageSinkTarget;
import org.apache.hop.lineage.metadata.LineageSink;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.spi.ILineageSink;
import org.apache.hop.lineage.spi.LineageSinkHealth;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.workflow.WorkflowMeta;

/**
 * Publishes the pipelines and workflows of a folder to a lineage sink without running them: each
 * with its transforms or actions, and the tables and files they declare they read and write, as
 * {@link LineageDefinitions} describes them. The sink writes what they are, not a run of them (see
 * {@link ILineageSink#publishDefinitionsOnly()}), so a catalog knows a project's lineage before it
 * runs, or for the parts that seldom run.
 */
public class LineagePublisher {

  /** How long to wait for the sink to deliver what was published. */
  public static final long DELIVERY_TIMEOUT_MS = 120_000L;

  /**
   * What a publication did.
   *
   * @param pipelines the pipelines published
   * @param workflows the workflows published
   * @param unreadable the files that could not be read, and were skipped
   * @param health how the delivery went, or null when the sink doesn't keep count
   */
  public record Result(
      int pipelines, int workflows, List<String> unreadable, LineageSinkHealth health) {

    /** Whether everything was read and the sink delivered all of it, as far as it says. */
    public boolean isSuccess() {
      return unreadable.isEmpty() && delivered(health);
    }
  }

  /** What is done with each pipeline or workflow once its events are handed to the sink. */
  @FunctionalInterface
  public interface IPublished {
    /**
     * @param filename the file
     * @param relativeFile the file, relative to the folder published
     * @param meta the pipeline or workflow
     * @param events the events published for it
     */
    void published(
        String filename, String relativeFile, AbstractMeta meta, List<LineageEvent> events);
  }

  private final IVariables variables;
  private final IHopMetadataProvider metadataProvider;
  private final ILogChannel log;

  public LineagePublisher(
      IVariables variables, IHopMetadataProvider metadataProvider, ILogChannel log) {
    this.variables = variables;
    this.metadataProvider = metadataProvider;
    this.log = log;
  }

  /**
   * Publishes every pipeline and workflow in {@code folder} and its subfolders.
   *
   * @param sinkName the name of a lineage sink, variables allowed
   * @param folder the folder, variables allowed
   * @throws HopException when the sink can't be used, or the folder doesn't exist
   */
  public Result publish(String sinkName, String folder) throws HopException {
    ILineageSink sink = startSink(load(sinkName));
    try {
      Result published = publish(sink, folder, null);
      deliver(sink, DELIVERY_TIMEOUT_MS);
      return new Result(
          published.pipelines(), published.workflows(), published.unreadable(), sink.health());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new HopException("Publishing the lineage was interrupted", e);
    } finally {
      shutdownQuietly(sink);
    }
  }

  /**
   * Hands the events of every pipeline and workflow in {@code folder} and its subfolders to {@code
   * sink}, without waiting for their delivery. A file that can't be read is skipped and named in
   * the result.
   *
   * @param then what to do with each file once its events are handed over, or null
   * @return what was handed over; without health
   * @throws HopException when the folder doesn't exist
   */
  public Result publish(ILineageSink sink, String folder, IPublished then) throws HopException {
    int pipelines = 0;
    int workflows = 0;
    List<String> unreadable = new ArrayList<>();
    FileObject root = folder(folder);
    for (FileObject file : hopFiles(root)) {
      String filename = HopVfs.getFilename(file);
      try {
        String relativeFile = root.getName().getRelativeName(file.getName());
        AbstractMeta meta;
        List<LineageEvent> events;
        if (file.getName().getExtension().toLowerCase(Locale.ROOT).equals("hpl")) {
          PipelineMeta pipeline = new PipelineMeta(filename, metadataProvider, variables);
          events = LineageDefinitions.ofPipeline(pipeline, variablesOf(pipeline, variables), log);
          meta = pipeline;
          pipelines++;
        } else {
          WorkflowMeta workflow = new WorkflowMeta(variables, filename, metadataProvider);
          events = LineageDefinitions.ofWorkflow(workflow, variablesOf(workflow, variables));
          meta = workflow;
          workflows++;
        }
        sink.accept(events);
        if (then != null) {
          then.published(filename, relativeFile, meta, events);
        }
        log.logDetailed("Published " + filename);
      } catch (Exception e) {
        unreadable.add(filename);
        log.logError("Unable to publish " + filename + ", it is skipped: " + e.getMessage());
      }
    }
    return new Result(pipelines, workflows, unreadable, null);
  }

  /** The lineage sink of that name, variables allowed. */
  public LineageSink load(String sinkName) throws HopException {
    String name = variables.resolve(sinkName);
    if (Utils.isEmpty(name)) {
      throw new HopException("Name the lineage sink to publish to");
    }
    LineageSink lineageSink = metadataProvider.getSerializer(LineageSink.class).load(name);
    if (lineageSink == null) {
      throw new HopException("Lineage sink '" + name + "' does not exist");
    }
    return lineageSink;
  }

  /**
   * A sink of its own for a publication, started with the settings of a lineage sink and taking
   * definitions only.
   *
   * @throws HopException when the sink type can't publish definitions, or the sink doesn't start
   */
  public ILineageSink startSink(LineageSink lineageSink) throws HopException {
    LineageSinkTarget target = lineageSink.toTarget(variables, metadataProvider);
    ILineageSink sink = LineageHub.loadSink(target);
    if (!sink.publishDefinitionsOnly()) {
      throw new HopException(
          "Lineage sink '"
              + lineageSink.getName()
              + "' is of a type that can't publish pipelines and workflows without running them");
    }
    Variables settings = new Variables();
    target.settings().forEach(settings::setVariable);
    sink.init(settings, log);
    return sink;
  }

  /**
   * Waits until the sink delivered everything it was given, or the time is up. A sink stops waiting
   * while it pauses before trying again after a failure; this waits through those pauses.
   */
  public static void deliver(ILineageSink sink, long timeoutMs) throws InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (true) {
      long left = deadline - System.currentTimeMillis();
      if (left <= 0) {
        return;
      }
      sink.awaitDelivery(left);
      LineageSinkHealth health = sink.health();
      if (health == null || health.waiting() == 0 || System.currentTimeMillis() >= deadline) {
        return;
      }
      Thread.sleep(Math.min(200L, Math.max(1L, deadline - System.currentTimeMillis())));
    }
  }

  /** Whether a sink delivered all it was given: nothing waiting, refused or dropped. */
  public static boolean delivered(LineageSinkHealth health) {
    return health == null
        || (health.waiting() == 0 && health.rejected() == 0 && health.dropped() == 0);
  }

  /** One line on what was published, and what went wrong. */
  public static String describe(Result result, String target) {
    LineageSinkHealth health = result.health();
    StringBuilder line =
        new StringBuilder("Published ")
            .append(result.pipelines())
            .append(" pipeline(s) and ")
            .append(result.workflows())
            .append(" workflow(s) to ")
            .append(target);
    if (health != null) {
      line.append(": ")
          .append(health.sent())
          .append(" event(s) accepted, ")
          .append(health.rejected())
          .append(" refused, ")
          .append(health.waiting() + health.dropped())
          .append(" not delivered");
      if (health.lastError() != null) {
        line.append(". Last error: ").append(health.lastError());
      }
    }
    if (!result.unreadable().isEmpty()) {
      line.append(". Not published: ").append(String.join(", ", result.unreadable()));
    }
    return line.toString();
  }

  /**
   * The variables a run of a pipeline or workflow resolves its names with, as far as they are known
   * without running it: those it is published with, its own internal variables (its folder is
   * {@code Internal.Entry.Current.Folder}) and its parameters, set to their defaults as a run
   * without parameter values sets them.
   */
  public static IVariables variablesOf(AbstractMeta meta, IVariables parent) {
    IVariables own = new Variables();
    own.initializeFrom(parent);
    meta.setInternalHopVariables(own);
    for (String parameter : meta.listParameters()) {
      try {
        own.setVariable(parameter, Const.NVL(meta.getParameterDefault(parameter), ""));
      } catch (UnknownParamException e) {
        // Listed, so known
      }
    }
    return own;
  }

  private void shutdownQuietly(ILineageSink sink) {
    try {
      sink.shutdown();
    } catch (Exception e) {
      log.logError("Unable to stop the lineage sink: " + e.getMessage());
    }
  }

  /** The folder to publish, which must exist. */
  private FileObject folder(String folder) throws HopException {
    String path = variables.resolve(folder);
    try {
      FileObject root = HopVfs.getFileObject(path, variables);
      if (!root.exists() || root.getType() != FileType.FOLDER) {
        throw new HopException("Folder '" + path + "' does not exist");
      }
      return root;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException("Unable to open folder '" + path + "'", e);
    }
  }

  /** The pipelines and workflows in a folder and its subfolders, in a stable order. */
  private static List<FileObject> hopFiles(FileObject root) throws HopException {
    try {
      FileObject[] found =
          root.findFiles(
              new FileSelector() {
                @Override
                public boolean includeFile(FileSelectInfo info) {
                  String extension =
                      info.getFile().getName().getExtension().toLowerCase(Locale.ROOT);
                  return extension.equals("hpl") || extension.equals("hwf");
                }

                @Override
                public boolean traverseDescendents(FileSelectInfo info) {
                  // Not the metadata, nor hidden folders such as .git
                  String base = info.getFile().getName().getBaseName();
                  return info.getDepth() == 0
                      || (!base.startsWith(".") && !base.equals("metadata"));
                }
              });
      List<FileObject> files = new ArrayList<>(found == null ? List.of() : List.of(found));
      files.sort((a, b) -> a.getName().getPath().compareTo(b.getName().getPath()));
      return files;
    } catch (Exception e) {
      throw new HopException(
          "Unable to list the pipelines and workflows in '" + HopVfs.getFilename(root) + "'", e);
    }
  }
}
