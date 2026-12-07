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
# Replay gates that rerun when the pipeline changed (issue #9906). replay/0009-replay-gate.hwf runs
# a copy of replay/0009-write-marker.hpl behind a gate, then aborts, so the gate stays sealed.
#   1. A local run seals the gate and writes the marker.
#   2. A replay of that run restores the action: no marker.
#   3. After the copy of the pipeline changes, a replay runs the action again: the marker is back.

set -u

HOP="$(dirname "$(command -v hop-run.sh)")/hop"
WORK=/tmp/hop-replay-it
MARKER="${WORK}/marker.txt"

fail() {
  echo "FAILED: ${1}"
  if [ -n "${LOG:-}" ] && [ -f "${LOG}" ]; then
    echo "----- output -----"
    cat "${LOG}"
  fi
  exit 1
}

# hop_run <run configuration> <result file> [extra hop run options...]
hop_run() {
  local runConfiguration="${1}"
  local result="${2}"
  shift 2
  LOG="$(mktemp)"
  if [ -x "${HOP}" ]; then
    "${HOP}" run -e dev -r "${runConfiguration}" -l Basic -f "${PROJECT_HOME}/replay/0009-replay-gate.hwf" --result-json "${result}" "$@" >"${LOG}" 2>&1
  else
    bash "${HOP}" run -e dev -r "${runConfiguration}" -l Basic -f "${PROJECT_HOME}/replay/0009-replay-gate.hwf" --result-json "${result}" "$@" >"${LOG}" 2>&1
  fi
}

[ -f "${HOP}" ] || fail "hop launcher not found next to hop-run.sh"

rm -rf "${WORK}"
mkdir -p "${WORK}"
cp "${PROJECT_HOME}/replay/0009-write-marker.hpl" "${WORK}/0009-write-marker.hpl"

# 1. The local run seals the gate, then fails on purpose
hop_run local "${WORK}/run.json"
[ -f "${MARKER}" ] || fail "the local run did not write ${MARKER}"
EXECUTION_ID="$(python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["executionId"])' "${WORK}/run.json")"
[ -n "${EXECUTION_ID}" ] || fail "no execution id in the result of the local run"
grep -q "Replay Gate \[Write the marker\]: sealed execution" "${LOG}" || fail "the local run did not seal the gate"

# 2. Nothing changed: the replay restores the sealed result
rm -f "${MARKER}"
hop_run replay "${WORK}/replay-1.json" -s "HOP_REPLAY_SOURCE_EXECUTION_ID=${EXECUTION_ID}"
grep -q "\[Write the marker\] matches the sealed gate" "${LOG}" || fail "the replay did not restore the sealed gate"
[ -f "${MARKER}" ] && fail "the replay ran the action, although its pipeline did not change"

# 3. The pipeline changed: any save counts, here one that only adds a line break
printf '\n' >> "${WORK}/0009-write-marker.hpl"
hop_run replay "${WORK}/replay-2.json" -s "HOP_REPLAY_SOURCE_EXECUTION_ID=${EXECUTION_ID}"
grep -q "\[Write the marker\] runs files that changed since the sealed gate: .*0009-write-marker.hpl" "${LOG}" || fail "the replay did not name the changed pipeline"
[ -f "${MARKER}" ] || fail "the replay did not run the action again after its pipeline changed"

rm -rf "${WORK}"
echo "A replay restores a sealed Pipeline action, and runs it again once its pipeline changed"
