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

package org.apache.hop.execution;

public interface IExecutionSelector {
  /** How many executions a location lists when nothing else is asked for. */
  int DEFAULT_LIMIT = 100;

  boolean isSelectingParents();

  boolean isSelectingFailed();

  boolean isSelectingRunning();

  boolean isSelectingFinished();

  boolean isSelectingPipelines();

  boolean isSelectingWorkflows();

  String filterText();

  LastPeriod startDateFilter();

  /**
   * @return how many of the newest executions a location reads for a list, always more than zero.
   */
  default int limit() {
    return DEFAULT_LIMIT;
  }

  /**
   * We can filter on the level of the Execution here, for example on name and type.
   *
   * @param execution The execution to filter on
   * @return true if the execution gets selected using the selector parameters.
   */
  boolean isSelected(Execution execution);

  /**
   * Here we filter using the execution state, for example with the status description, the failure
   * state and the start date.
   *
   * @param executionState The Execution State to evaluate
   * @return true if the execution state gets selected using the selector parameters.
   */
  boolean isSelected(ExecutionState executionState);

  /**
   * @return True if the filter string is a UUID.
   */
  boolean isSelectingByUuid();

  static final IExecutionSelector ALL =
      new IExecutionSelector() {
        @Override
        public boolean isSelectingParents() {
          return false;
        }

        @Override
        public boolean isSelectingFailed() {
          return false;
        }

        @Override
        public boolean isSelectingRunning() {
          return false;
        }

        @Override
        public boolean isSelectingFinished() {
          return false;
        }

        @Override
        public boolean isSelectingPipelines() {
          return false;
        }

        @Override
        public boolean isSelectingWorkflows() {
          return false;
        }

        @Override
        public String filterText() {
          return null;
        }

        @Override
        public LastPeriod startDateFilter() {
          return null;
        }

        @Override
        public boolean isSelected(Execution execution) {
          return true;
        }

        @Override
        public boolean isSelected(ExecutionState executionState) {
          return true;
        }

        @Override
        public boolean isSelectingByUuid() {
          return false;
        }
      };
}
