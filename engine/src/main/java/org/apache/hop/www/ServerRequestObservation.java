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

package org.apache.hop.www;

import jakarta.servlet.http.HttpServletRequest;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hop.core.IExtensionData;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LoggingRegistry;
import org.apache.hop.core.logging.SimpleLoggingObject;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.server.handler.EventsHandler;
import org.eclipse.jetty.util.Callback;

/** A request-scoped observation that does not retain the Jetty request or response. */
public final class ServerRequestObservation {
  private static final String KEY = ServerRequestObservation.class.getName();
  private final HopLifecycle.Owner owner;
  private final String method;
  private final AtomicReference<Observer> observer = new AtomicReference<>();

  public interface Observer {
    void finish(int status, boolean failed);
  }

  private ServerRequestObservation(final HopLifecycle.Owner owner, final String method) {
    this.owner = owner;
    this.method = method;
  }

  public HopLifecycle.Owner owner() {
    return owner;
  }

  public String method() {
    return method;
  }

  /** A request has a single tracing observer. */
  public boolean register(final Observer candidate) {
    return observer.compareAndSet(null, candidate);
  }

  public Observer observer() {
    return observer.get();
  }

  /**
   * Capture the request that admitted an execution, including a deferred start on another thread.
   */
  public static void associate(final HttpServletRequest request, final IExtensionData execution) {
    final var owner = ServerRequestOwner.get(request);
    if (owner != null && execution instanceof ILoggingObject logging) {
      // Workflows allocate a new channel at start; their servlet logging parent is stable.
      final var parent = logging.getParent();
      if (parent instanceof SimpleLoggingObject simple && simple.getLogChannelId() == null) {
        simple.setLogChannelId(LoggingRegistry.getInstance().registerLoggingSource(simple, true));
      }
      if (parent != null && parent.getLogChannelId() != null) {
        HopLifecycle.bindOwner(parent, owner);
      } else if (logging.getLogChannelId() != null) {
        HopLifecycle.bindOwner(logging, owner);
      }
    }
    final var data = execution.getExtensionDataMap();
    if (data == null) {
      return;
    }
    if (request.getAttribute(KEY) instanceof ServerRequestObservation observation
        && observation.observer() != null) {
      data.put(KEY, observation);
    } else {
      data.remove(KEY);
    }
  }

  public static ServerRequestObservation take(final IExtensionData execution) {
    if (execution != null
        && execution.getExtensionDataMap() != null
        && execution.getExtensionDataMap().remove(KEY)
            instanceof ServerRequestObservation observation) {
      return observation;
    }
    return null;
  }

  static Handler wrap(
      final Handler handler, final ILogChannel log, final HopLifecycle.Owner owner) {
    final var events =
        new EventsHandler(handler) {
          @Override
          protected void onComplete(
              final Request request,
              final int status,
              final HttpFields headers,
              final Throwable failure) {
            if (request.getAttribute(KEY) instanceof ServerRequestObservation observation) {
              observation.observer().finish(status, failure != null);
            }
          }
        };
    return new Handler.Wrapper(events) {
      @Override
      public boolean handle(final Request request, final Response response, final Callback callback)
          throws Exception {
        request.setAttribute(ServerRequestOwner.ATTRIBUTE, owner);
        final var observation = new ServerRequestObservation(owner, request.getMethod());
        ExtensionPointHandler.observe(log, null, HopExtensionPoint.HopServerRequest, observation);
        if (observation.observer() != null) {
          request.setAttribute(KEY, observation);
        }
        return super.handle(request, response, callback);
      }
    };
  }
}
