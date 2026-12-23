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
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.util.Utils;
import org.apache.hop.lineage.context.LineageContext;
import org.apache.hop.lineage.hub.LineageHub;
import org.apache.hop.lineage.hub.LineageHubBootstrap;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoLineagePayload;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.lineage.model.LineageEvent;
import org.apache.hop.lineage.model.LineageEventKind;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.engine.IWorkflowEngine;

/**
 * Emits {@link LineageEventKind#FILE_IO} observations to {@link LineageHub} so sinks can record
 * which workflow actions or pipeline transforms touched which files.
 */
public final class LineageFileIoEmitter {

  private LineageFileIoEmitter() {}

  /**
   * Whether lineage is enabled globally with variables. For a run, use {@link LineageSinkRoutes}
   * instead so sinks selected by the run are included.
   */
  public static boolean isEnabled() {
    return LineageHubBootstrap.isEnabled();
  }

  /**
   * Whether lineage is observed for the run of a transform: enabled with variables, or the run
   * reports to a sink of its own.
   */
  public static boolean isEnabled(ITransform transform) {
    return LineageSinkRoutes.isEnabled(transform);
  }

  /**
   * Converts a Hop {@link IRowMeta} to the neutral {@link FileIoContentSchema} a file event
   * carries, so a sink can describe the file's columns (name and Hop type). Returns {@code null}
   * for a null/empty row shape. Columns have no path locator and no structure tree here: a reader
   * that knows a hierarchy derives its own.
   *
   * @param rowMeta the row shape read from or written to the file
   * @param formatHint short format name ({@code csv}, {@code json}, …), or null when unknown
   */
  public static FileIoContentSchema toContentSchema(IRowMeta rowMeta, String formatHint) {
    if (rowMeta == null || rowMeta.isEmpty()) {
      return null;
    }
    List<FileIoTabularColumn> columns = new ArrayList<>(rowMeta.size());
    for (IValueMeta valueMeta : rowMeta.getValueMetaList()) {
      columns.add(
          new FileIoTabularColumn(
              valueMeta.getName(),
              valueMeta.getTypeDesc(),
              valueMeta.getLength(),
              valueMeta.getPrecision(),
              null,
              null,
              false));
    }
    return new FileIoContentSchema(formatHint == null ? "" : formatHint, columns, List.of());
  }

  /**
   * Records a file/object-store operation performed by a workflow action during {@link
   * IAction#execute}.
   *
   * @param workflow running workflow engine (must not be null)
   * @param action the action instance performing the operation (must not be null)
   * @param operation logical operation kind
   * @param sourceUri VFS URI of the source (required for most operations)
   * @param targetUri VFS URI of the target (may be null for DELETE)
   * @param bytesTransferred byte length when known (e.g. file size moved/copied); may be null
   * @param success whether the operation completed without error
   * @param message optional short detail (failure reason, etc.)
   */
  public static void emitWorkflowActionFileIo(
      IWorkflowEngine<WorkflowMeta> workflow,
      IAction action,
      FileIoOperation operation,
      String sourceUri,
      String targetUri,
      Long bytesTransferred,
      boolean success,
      String message) {
    emitWorkflowActionFileIo(
        workflow,
        action,
        operation,
        sourceUri,
        targetUri,
        bytesTransferred,
        success,
        message,
        null);
  }

  /**
   * Same as {@link #emitWorkflowActionFileIo(IWorkflowEngine, IAction, FileIoOperation, String,
   * String, Long, boolean, String)} with optional file content schema.
   */
  public static void emitWorkflowActionFileIo(
      IWorkflowEngine<WorkflowMeta> workflow,
      IAction action,
      FileIoOperation operation,
      String sourceUri,
      String targetUri,
      Long bytesTransferred,
      boolean success,
      String message,
      FileIoContentSchema contentSchema) {
    if (workflow == null
        || action == null
        || operation == null
        || !LineageSinkRoutes.isEnabled(workflow)) {
      return;
    }
    emit(
        workflow,
        action,
        new FileIoLineagePayload(
            operation, sourceUri, targetUri, bytesTransferred, success, message, contentSchema));
  }

  /**
   * Same as {@link #emitWorkflowActionFileIo(IWorkflowEngine, IAction, FileIoOperation, String,
   * String, Long, boolean, String)} but derives URIs from the {@link FileObject} instances.
   *
   * @param sourceFile may be null only when the operation has no meaningful source
   * @param targetFile may be null for DELETE
   */
  public static void emitWorkflowActionFileIo(
      IWorkflowEngine<WorkflowMeta> workflow,
      IAction action,
      FileIoOperation operation,
      FileObject sourceFile,
      FileObject targetFile,
      Long bytesTransferred,
      boolean success,
      String message) {
    if (workflow == null
        || action == null
        || operation == null
        || !LineageSinkRoutes.isEnabled(workflow)) {
      return;
    }
    emitWorkflowActionFileIo(
        workflow,
        action,
        operation,
        LineageVfsIoSupport.uriString(sourceFile),
        LineageVfsIoSupport.uriString(targetFile),
        bytesTransferred,
        success,
        message,
        null);
  }

  private static void emit(
      IWorkflowEngine<WorkflowMeta> workflow, IAction action, FileIoLineagePayload payload) {
    LineageContext.Builder ctx = LineageRunLifecycleEmitter.actionContextBuilder(workflow, action);
    if (ctx == null) {
      return;
    }
    LineageHub.getInstance().emit(LineageEvent.of(LineageEventKind.FILE_IO, ctx.build(), payload));
  }

  /**
   * Records a VFS file/object-store operation performed by a pipeline transform using a raw URI.
   *
   * @param sourceUri source URI; may be null for write-only operations
   * @param targetUri target URI; may be null for read-only operations
   */
  public static void emitTransformFileIo(
      ITransform transform,
      FileIoOperation operation,
      String sourceUri,
      String targetUri,
      Long bytesTransferred,
      boolean success,
      String message) {
    emitTransformFileIo(
        transform, operation, sourceUri, targetUri, bytesTransferred, success, message, null);
  }

  /**
   * Same as {@link #emitTransformFileIo(ITransform, FileIoOperation, String, String, Long, boolean,
   * String)} with optional content schema (written/read columns and structure).
   */
  public static void emitTransformFileIo(
      ITransform transform,
      FileIoOperation operation,
      String sourceUri,
      String targetUri,
      Long bytesTransferred,
      boolean success,
      String message,
      FileIoContentSchema contentSchema) {
    if (transform == null || operation == null || !isEnabled(transform)) {
      return;
    }
    LineageContext.Builder ctx = LineageRunLifecycleEmitter.transformContextBuilder(transform);
    if (ctx == null) {
      return;
    }
    if (!Utils.isEmpty(transform.getTransformPluginId())) {
      ctx.putAttribute("transformPluginId", transform.getTransformPluginId());
    }
    LineageHub.getInstance()
        .emit(
            LineageEvent.of(
                LineageEventKind.FILE_IO,
                ctx.build(),
                new FileIoLineagePayload(
                    operation,
                    sourceUri,
                    targetUri,
                    bytesTransferred,
                    success,
                    message,
                    contentSchema)));
  }

  /**
   * Records a VFS file/object-store operation performed by a pipeline transform (e.g. file input /
   * output with byte metrics).
   *
   * @param sourceFile optional source; may be null for write-only operations
   * @param targetFile optional target; may be null for read-only operations
   */
  public static void emitTransformFileIo(
      ITransform transform,
      FileIoOperation operation,
      FileObject sourceFile,
      FileObject targetFile,
      Long bytesTransferred,
      boolean success,
      String message) {
    emitTransformFileIo(
        transform, operation, sourceFile, targetFile, bytesTransferred, success, message, null);
  }

  /**
   * Same as {@link #emitTransformFileIo(ITransform, FileIoOperation, FileObject, FileObject, Long,
   * boolean, String)} with optional content schema.
   */
  public static void emitTransformFileIo(
      ITransform transform,
      FileIoOperation operation,
      FileObject sourceFile,
      FileObject targetFile,
      Long bytesTransferred,
      boolean success,
      String message,
      FileIoContentSchema contentSchema) {
    if (transform == null || operation == null || !LineageSinkRoutes.isEnabled(transform)) {
      return;
    }
    emitTransformFileIo(
        transform,
        operation,
        LineageVfsIoSupport.uriString(sourceFile),
        LineageVfsIoSupport.uriString(targetFile),
        bytesTransferred,
        success,
        message,
        contentSchema);
  }
}
