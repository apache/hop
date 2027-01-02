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

package org.apache.hop.pipeline.source;

/**
 * A source runtime that can restrict its read to one independently owned split. A split reader
 * drives {@code processRow()} on a single thread and accepts at most one emitted row per call.
 */
public interface ISplitSourceTransform {
  /** Called once before init, on a fresh instance with no incoming rowsets. */
  void setSourceSplit(SourceSplit split);
}
