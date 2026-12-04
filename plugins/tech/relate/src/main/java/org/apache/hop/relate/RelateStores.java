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

package org.apache.hop.relate;

import ai.relatedb.Database;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.pipeline.transform.ITransform;
import org.apache.hop.workflow.action.IAction;
import org.apache.hop.workflow.engine.IWorkflowEngine;

/**
 * The Relate stores open in this JVM. Relate opens a store only once per process, so every
 * connection to the same store shares one open {@link Database}. A store is closed when its last
 * connection closes, which writes everything to disk and lets other processes open it again.
 *
 * <p>An in-memory store would lose its graph at that moment, between a transform which writes it
 * and the next one which reads it. It is kept open until the top-level pipeline or workflow which
 * used it finishes, as long as connections are opened by transforms or actions of a running
 * pipeline or workflow.
 */
public final class RelateStores {

  /** One open store: the database, the open connections and what else keeps it open. */
  static final class Store {
    private final String key;
    private final Database database;
    private int connections;
    private final Set<Object> holders = Collections.newSetFromMap(new IdentityHashMap<>());

    private Store(String key, Database database) {
      this.key = key;
      this.database = database;
    }

    Database getDatabase() {
      return database;
    }

    String getKey() {
      return key;
    }
  }

  /** Opens a database. */
  @FunctionalInterface
  interface Opener {
    Database open() throws HopException;
  }

  private static final Map<String, Store> stores = new HashMap<>();

  private RelateStores() {}

  /**
   * Open a store, or share the one which is open already, and count a connection on it. Release it
   * with {@link #release(Store)}.
   *
   * @param key The store: its absolute path, or a name for an in-memory store
   * @param opener Opens the database when it isn't open yet
   */
  static synchronized Store acquire(String key, Opener opener) throws HopException {
    Store store = stores.get(key);
    if (store == null) {
      store = new Store(key, opener.open());
      stores.put(key, store);
    }
    store.connections++;
    return store;
  }

  /** A connection on the store was closed: close the store when nothing keeps it open. */
  static synchronized void release(Store store) {
    store.connections = Math.max(0, store.connections - 1);
    closeWhenUnused(store);
  }

  /**
   * Keep a store open until a pipeline or workflow finishes, even when it has no connections.
   *
   * @param store The store
   * @param variables The transform, action, pipeline or workflow which connects, or anything else
   * @return True if the store is kept open until the top-level pipeline or workflow finishes, false
   *     if the variables don't belong to a running pipeline or workflow
   */
  static boolean holdUntilFinished(Store store, IVariables variables) {
    Object root = getTopLevelEngine(variables);
    if (root instanceof IPipelineEngine<?> pipeline) {
      if (hold(store, pipeline)) {
        pipeline.addExecutionFinishedListener(engine -> unhold(store, pipeline));
      }
      return true;
    }
    if (root instanceof IWorkflowEngine<?> workflow) {
      if (hold(store, workflow)) {
        workflow.addExecutionFinishedListener(engine -> unhold(store, workflow));
      }
      return true;
    }
    return false;
  }

  /** True if the holder didn't hold the store yet. */
  private static synchronized boolean hold(Store store, Object holder) {
    return store.holders.add(holder);
  }

  private static synchronized void unhold(Store store, Object holder) {
    store.holders.remove(holder);
    closeWhenUnused(store);
  }

  private static void closeWhenUnused(Store store) {
    if (store.connections == 0 && store.holders.isEmpty() && stores.get(store.key) == store) {
      stores.remove(store.key);
      store.database.close();
    }
  }

  /**
   * The pipeline or workflow at the top of the one the variables belong to: the transform's
   * pipeline, the action's workflow, the pipeline or workflow itself, then up through their
   * parents.
   *
   * @return The top-level pipeline or workflow engine, null if the variables don't belong to one
   */
  static Object getTopLevelEngine(IVariables variables) {
    IPipelineEngine<?> pipeline = null;
    IWorkflowEngine<?> workflow = null;
    if (variables instanceof ITransform transform) {
      pipeline = transform.getPipeline();
    } else if (variables instanceof IAction action) {
      workflow = action.getParentWorkflow();
    } else if (variables instanceof IPipelineEngine<?> pipelineEngine) {
      pipeline = pipelineEngine;
    } else if (variables instanceof IWorkflowEngine<?> workflowEngine) {
      workflow = workflowEngine;
    }
    // Pipelines and workflows nest at most as deep as their callers: the limit only guards
    // against a cycle.
    for (int depth = 0; depth < 1000; depth++) {
      if (pipeline != null) {
        if (pipeline.getParentPipeline() != null) {
          pipeline = pipeline.getParentPipeline();
        } else if (pipeline.getParentWorkflow() != null) {
          workflow = pipeline.getParentWorkflow();
          pipeline = null;
        } else {
          return pipeline;
        }
      } else if (workflow != null) {
        if (workflow.getParentWorkflow() != null) {
          workflow = workflow.getParentWorkflow();
        } else if (workflow.getParentPipeline() != null) {
          pipeline = workflow.getParentPipeline();
          workflow = null;
        } else {
          return workflow;
        }
      } else {
        return null;
      }
    }
    return pipeline != null ? pipeline : workflow;
  }

  /** True if the store is open in this JVM. */
  static synchronized boolean isOpen(String key) {
    return stores.containsKey(key);
  }

  /** The number of open connections on a store, 0 if it isn't open. */
  static synchronized int getConnectionCount(String key) {
    Store store = stores.get(key);
    return store == null ? 0 : store.connections;
  }
}
