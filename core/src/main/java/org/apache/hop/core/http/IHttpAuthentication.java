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

package org.apache.hop.core.http;

/** What {@link HopHttp} needs to know to authenticate a request and to recover from a rejection. */
public interface IHttpAuthentication {

  /** {@link HttpCredentials#AUTH_BASIC}, {@link HttpCredentials#AUTH_TOKEN} or anything else. */
  String effectiveAuthType();

  String effectiveUsername();

  String effectivePassword();

  String effectiveToken();

  /** True when a request will carry an Authorization header. */
  boolean hasCredentials();

  /**
   * True when the credentials came from the environment rather than from the source's own entry, so
   * a rejected request is retried anonymously.
   */
  boolean credentialsFromEnvironmentOnly();
}
