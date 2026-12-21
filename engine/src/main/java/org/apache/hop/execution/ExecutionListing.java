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

package org.apache.hop.execution;

import java.util.List;

/**
 * The newest executions of a location.
 *
 * @param executions the selected executions, newest first
 * @param more true when the location stopped at {@link IExecutionSelector#limit()}, so it can hold
 *     older executions than the ones listed. A location that filters after its query can list fewer
 *     executions than the limit and still have more.
 */
public record ExecutionListing(List<ListedExecution> executions, boolean more) {}
