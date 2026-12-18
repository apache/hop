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

package org.apache.hop.pipeline;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.validation.ReferencedDatabaseConnectionChecker;
import org.apache.hop.pipeline.transform.TransformMeta;

/**
 * The fields each transform of a pipeline sends to the next one, worked out the way Hop GUI does
 * for <i>Show output fields</i>, without running the pipeline.
 *
 * <p>This is the row layout the transforms declare at design time. Unlike the static checks, it can
 * connect to databases: a transform that needs one to describe its output, such as Table input,
 * connects to it, and so does every transform after it, because their fields start from its fields.
 * A connection that cannot be reached can block for its full timeout. Callers that must not
 * connect, such as a server answering a request, pass {@code connectToDatabases = false}: the
 * transforms that name a database connection, and the ones that read from them, are then skipped. A
 * transform that runs another pipeline, such as Mapping, can still connect through that pipeline.
 *
 * <p>Where working out the fields fails, the transform gets an error instead of fields and the
 * others are still listed.
 */
public final class PipelineOutputFields {

  private static final Class<?> PKG = PipelineOutputFields.class;

  /**
   * The output of one transform.
   *
   * @param transformName the transform
   * @param fields the fields it sends on, null when they could not be worked out or were skipped
   * @param error why they could not be worked out or were skipped, null when they were worked out
   * @param skipped true when they were not worked out because that needs a database connection
   */
  public record TransformOutput(
      String transformName, IRowMeta fields, String error, boolean skipped) {}

  private PipelineOutputFields() {}

  /**
   * The output fields of every transform, in the order of the pipeline, connecting to databases
   * where a transform needs one, as Hop GUI does.
   *
   * @param pipelineMeta the pipeline
   * @param variables to resolve settings that use variables
   * @return one entry per transform
   */
  public static List<TransformOutput> of(PipelineMeta pipelineMeta, IVariables variables) {
    return of(pipelineMeta, variables, true);
  }

  /**
   * The output fields of every transform, in the order of the pipeline.
   *
   * @param pipelineMeta the pipeline
   * @param variables to resolve settings that use variables
   * @param connectToDatabases false to skip the transforms that name a database connection and the
   *     ones that read from them, rather than connect
   * @return one entry per transform
   */
  public static List<TransformOutput> of(
      PipelineMeta pipelineMeta, IVariables variables, boolean connectToDatabases) {
    List<TransformOutput> outputs = new ArrayList<>();
    if (pipelineMeta == null) {
      return outputs;
    }
    Map<TransformMeta, String> skipReasons = new IdentityHashMap<>();
    for (TransformMeta transformMeta : pipelineMeta.getTransforms()) {
      outputs.add(of(pipelineMeta, variables, transformMeta, connectToDatabases, skipReasons));
    }
    return outputs;
  }

  /**
   * The output fields of one transform, connecting to databases where needed, as Hop GUI does.
   *
   * @param pipelineMeta the pipeline the transform is in
   * @param variables to resolve settings that use variables
   * @param transformMeta the transform
   * @return its output, or the reason it could not be worked out
   */
  public static TransformOutput of(
      PipelineMeta pipelineMeta, IVariables variables, TransformMeta transformMeta) {
    return of(pipelineMeta, variables, transformMeta, true);
  }

  /**
   * The output fields of one transform.
   *
   * @param pipelineMeta the pipeline the transform is in
   * @param variables to resolve settings that use variables
   * @param transformMeta the transform
   * @param connectToDatabases false to skip the transform when it, or a transform it reads from,
   *     names a database connection
   * @return its output, or the reason it could not be worked out or was skipped
   */
  public static TransformOutput of(
      PipelineMeta pipelineMeta,
      IVariables variables,
      TransformMeta transformMeta,
      boolean connectToDatabases) {
    return of(pipelineMeta, variables, transformMeta, connectToDatabases, new IdentityHashMap<>());
  }

  private static TransformOutput of(
      PipelineMeta pipelineMeta,
      IVariables variables,
      TransformMeta transformMeta,
      boolean connectToDatabases,
      Map<TransformMeta, String> skipReasons) {
    if (!connectToDatabases) {
      String reason = whyItNeedsADatabase(pipelineMeta, transformMeta, skipReasons);
      if (reason != null) {
        return new TransformOutput(transformMeta.getName(), null, reason, true);
      }
    }
    try {
      return new TransformOutput(
          transformMeta.getName(),
          pipelineMeta.getTransformFields(variables, transformMeta),
          null,
          false);
    } catch (Exception e) {
      // A broken or unreachable transform must not hide the fields of all the others.
      return new TransformOutput(transformMeta.getName(), null, rootMessage(e), false);
    }
  }

  /**
   * Why working out the fields of a transform would connect to a database: it names a connection,
   * or it reads from a transform that does, as a hop or as info. Null when it would not.
   *
   * @param skipReasons the answers so far; an empty string stands for "no database needed"
   */
  private static String whyItNeedsADatabase(
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      Map<TransformMeta, String> skipReasons) {
    String known = skipReasons.get(transformMeta);
    if (known != null) {
      return known.isEmpty() ? null : known;
    }
    // Mark it first: a pipeline with a loop in it must not send this round in circles.
    skipReasons.put(transformMeta, "");

    String reason = null;
    List<String> connections =
        ReferencedDatabaseConnectionChecker.usedConnectionNames(transformMeta.getTransform());
    if (!connections.isEmpty()) {
      reason =
          BaseMessages.getString(
              PKG, "PipelineOutputFields.Skipped.NamesAConnection", connections.get(0));
    } else {
      for (TransformMeta previous : pipelineMeta.findPreviousTransforms(transformMeta, true)) {
        if (whyItNeedsADatabase(pipelineMeta, previous, skipReasons) != null) {
          reason =
              BaseMessages.getString(
                  PKG, "PipelineOutputFields.Skipped.ReadsFromAConnection", previous.getName());
          break;
        }
      }
    }
    skipReasons.put(transformMeta, reason == null ? "" : reason);
    return reason;
  }

  private static String rootMessage(Throwable e) {
    Throwable root = e;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    String message = root.getMessage();
    if (message == null || message.isBlank()) {
      message = root.getClass().getSimpleName();
    }
    return message.replaceAll("\\s+", " ").trim();
  }
}
