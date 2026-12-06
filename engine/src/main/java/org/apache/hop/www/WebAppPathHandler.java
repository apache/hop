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

import java.util.Set;
import lombok.Getter;
import org.eclipse.jetty.http.HttpURI;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Response;
import org.eclipse.jetty.util.Callback;

/**
 * Publishes the Hop server under its web app path ({@code webAppName}) as well as at the root.
 *
 * <p>A request for {@code /<web app path>/...} continues with the web app path removed, so the
 * servlets, the static resources, the JSON API and authentication all see the same {@code /hop/...}
 * paths as before. Requests without the web app path are served as they always were: clients that
 * do not set a web app name keep working.
 *
 * <p>When the web app path starts with a segment the server serves itself (a web app name of {@code
 * hop}, say), a request is only taken to carry the web app path when what follows it is a path the
 * server serves. {@code /hop/hop/status} then reaches the status servlet and {@code /hop/status}
 * still does too.
 */
public class WebAppPathHandler extends Handler.Wrapper {

  /** The web app path, such as {@code /myapp}: a leading slash and no trailing slash. */
  @Getter private final String webAppPath;

  /** First path segments the server serves without the web app path: {@code hop}, ... */
  private final Set<String> servedSegments;

  /**
   * @param handler the handler serving the paths without the web app path
   * @param webAppPath the web app path, as returned by {@link WebAppPath#of(String)}; not empty
   * @param servedSegments the first path segments the server serves itself, such as {@code hop} and
   *     {@code static}
   */
  public WebAppPathHandler(Handler handler, String webAppPath, Set<String> servedSegments) {
    super(handler);
    this.webAppPath = webAppPath;
    this.servedSegments = Set.copyOf(servedSegments);
  }

  @Override
  public boolean handle(Request request, Response response, Callback callback) throws Exception {
    String rest = stripWebAppPath(request.getHttpURI().getPath());
    if (rest == null) {
      return super.handle(request, response, callback);
    }
    HttpURI uri = HttpURI.build(request.getHttpURI()).path(rest).asImmutable();
    Request stripped =
        new Request.Wrapper(request) {
          @Override
          public HttpURI getHttpURI() {
            return uri;
          }
        };
    return super.handle(stripped, response, callback);
  }

  /**
   * @param path the raw request path
   * @return the path without the web app path, or null when the request does not carry it
   */
  String stripWebAppPath(String path) {
    if (path == null) {
      return null;
    }
    String rest;
    if (path.equals(webAppPath)) {
      rest = "/";
    } else if (path.startsWith(webAppPath + "/")) {
      rest = path.substring(webAppPath.length());
    } else {
      return null;
    }
    if (isServed(path) && !isServed(rest)) {
      // A web app path such as /hop: /hop/status is a plain request for the status servlet.
      return null;
    }
    return rest;
  }

  private boolean isServed(String path) {
    if ("/".equals(path)) {
      return true;
    }
    int end = path.indexOf('/', 1);
    String segment = end < 0 ? path.substring(1) : path.substring(1, end);
    return servedSegments.contains(segment);
  }
}
