#!/bin/bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#


# Runs 0009 (a workflow that runs the unit test lineage-sinks-unit-test) with hop-run, with lineage
# switched on by the HOP_LINEAGE_* variables only: an OpenLineage sink that sends to the stand-in
# 0001-start-datahub-stub.sh started, and no lineage sink in the run configuration. Checks that the
# sink got the test's result and the workflow's run, and nothing of the run of the copy of the
# pipeline the test runs (issue #9795), then stops the stand-in. Arguments: none.

PORT="${DATAHUB_STUB_PORT:-18080}"
OPENLINEAGE_LOG=/tmp/lineage-sinks-openlineage.log
HOP_RUN_LOG="$(mktemp)"

# The Shell action hands this script the Hop variables of the workflow, the lineage settings with
# their defaults among them. Switch the OpenLineage sink on for the hop-run below only.
export HOP_LINEAGE_ENABLED=Y
export HOP_LINEAGE_SINK_IDS=openlineage
export HOP_LINEAGE_OPENLINEAGE_URL="http://127.0.0.1:${PORT}"
export HOP_CONFIG_FOLDER="${HOP_CONFIG_FOLDER:-${PROJECT_HOME}}"

hop-run.sh -e dev -r local -l Basic -f "${PROJECT_HOME}/0009-lineage-sink-openlineage-unit-test.hwf" >"${HOP_RUN_LOG}" 2>&1
CODE=$?
if [ "${CODE}" -ne 0 ]; then
  echo "hop-run ended with exit code ${CODE}:"
  cat "${HOP_RUN_LOG}"
  RESULT=1
else
  python3 -I "$(dirname "$0")/0013-check-variable-sinks.py" "${OPENLINEAGE_LOG}"
  RESULT=$?
fi
rm -f "${HOP_RUN_LOG}"

if [ -f /tmp/lineage-sinks-stub.pid ]; then
  kill "$(cat /tmp/lineage-sinks-stub.pid)" 2>/dev/null
  rm -f /tmp/lineage-sinks-stub.pid
fi
exit ${RESULT}
