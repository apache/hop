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

package org.apache.hop.agent;

/**
 * What a tool may do. A tool of either scope changes nothing in the project: writing a change is up
 * to the person who applies a proposal.
 */
public enum AgentToolScope {
  /** Reads the project or the Hop installation, and keeps nothing. */
  READ,

  /** Works out a change and keeps it as a proposal for the caller, without writing it. */
  PROPOSE
}
