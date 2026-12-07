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
# hop test (issue #9901): runs the unit tests of hop-test/0007-hop-test.hpl and checks the exit
# codes, the JSON and JUnit XML results, the transforms that wrote for real, and that a strict
# test refuses to run while one does.

set -u

HOP="$(dirname "$(command -v hop-run.sh)")/hop"
RESULT_DIR="$(mktemp -d)"
WRITTEN="/tmp/hop-test-it/written.csv"

fail() {
  echo "FAILED: ${1}"
  if [ -n "${LOG:-}" ] && [ -f "${LOG}" ]; then
    echo "----- output -----"
    cat "${LOG}"
  fi
  if [ -n "${RESULT:-}" ] && [ -f "${RESULT}" ]; then
    echo "----- ${RESULT} -----"
    cat "${RESULT}"
  fi
  exit 1
}

# hop test <expected exit code> <result file> <hop test arguments...>
hop_test() {
  local expected="${1}"
  RESULT="${2}"
  shift 2
  LOG="$(mktemp)"
  echo "hop test $* --json ${RESULT}"
  if [ -x "${HOP}" ]; then
    "${HOP}" test -e dev -l Minimal --json "${RESULT}" "$@" >"${LOG}" 2>&1
  else
    bash "${HOP}" test -e dev -l Minimal --json "${RESULT}" "$@" >"${LOG}" 2>&1
  fi
  local code=$?
  [ "${code}" -eq "${expected}" ] || fail "hop test $* exited with ${code}, expected ${expected}"
}

check() {
  python3 -I -c '
import json, sys
r = json.load(open(sys.argv[1]))
t = {test["name"]: test for test in r.get("tests", [])}
sys.exit(0 if eval(sys.argv[2]) else 1)
' "${RESULT}" "${1}" || fail "${RESULT} does not say ${2}"
}

[ -f "${HOP}" ] || fail "hop launcher not found next to hop-run.sh"

rm -f "${WRITTEN}"
hop_test 0 "${RESULT_DIR}/passes.json" -t 0007-passes --junit "${RESULT_DIR}/passes.xml"
check 'r["success"] is True and r["summary"]["passed"] == 1' "that the test passed"
check 't["0007-passes"]["realWrites"] == []' "that a bypassed transform didn't write for real"
[ -f "${WRITTEN}" ] && fail "the bypassed Write file wrote ${WRITTEN}"
grep -q '<testcase name="0007-passes"' "${RESULT_DIR}/passes.xml" || fail "the JUnit XML has no test case for 0007-passes"
grep -q 'tests="1" failures="0" errors="0"' "${RESULT_DIR}/passes.xml" || fail "the JUnit XML doesn't count 1 passed test"

hop_test 1 "${RESULT_DIR}/fails.json" -t 0007-fails --junit "${RESULT_DIR}/fails.xml"
check 'r["success"] is False and t["0007-fails"]["status"] == "FAILED"' "that the test failed"
check 'any(c["error"] for c in t["0007-fails"]["comparisons"])' "that a golden data comparison failed"
grep -q '<failure ' "${RESULT_DIR}/fails.xml" || fail "the JUnit XML has no failure"

hop_test 0 "${RESULT_DIR}/writes.json" -t 0007-writes
check 't["0007-writes"]["status"] == "PASSED"' "that the test passed"
check '[w["transform"] for w in t["0007-writes"]["realWrites"]] == ["Write file"]' "that Write file wrote for real"
check 't["0007-writes"]["realWrites"][0]["datasets"][0].endswith("/hop-test-it/written.csv")' "which file Write file wrote"
[ -f "${WRITTEN}" ] || fail "Write file did not write ${WRITTEN}"
grep -q "wrote for real: 'Write file'" "${LOG}" || fail "the summary doesn't list Write file under the test"

rm -f "${WRITTEN}"
hop_test 1 "${RESULT_DIR}/strict.json" -t 0007-strict
check 't["0007-strict"]["status"] == "ERROR"' "that the strict test could not run"
check '"is strict" in t["0007-strict"]["message"] and "Write file" in t["0007-strict"]["message"]' "why the strict test didn't run"
[ -f "${WRITTEN}" ] && fail "the strict test wrote ${WRITTEN}"

# The folder of the pipeline selects its four tests
hop_test 1 "${RESULT_DIR}/folder.json" "${PROJECT_HOME}/hop-test"
check 'sorted(t) == ["0007-fails", "0007-passes", "0007-strict", "0007-writes"]' "that the folder selected the four tests"
check 'r["summary"] == {"tests": 4, "passed": 2, "failed": 1, "errors": 1, "durationMs": r["summary"]["durationMs"]}' "the counts of the four tests"

# Relative paths are relative to the folder hop test is run from, not to the Hop installation
LOG="$(mktemp)"
mkdir -p "${RESULT_DIR}/relative"
if [ -x "${HOP}" ]; then
  (cd "${RESULT_DIR}" && "${HOP}" test -e dev -l Minimal -t 0007-passes --json relative/passes.json --junit relative/passes.xml) >"${LOG}" 2>&1
else
  (cd "${RESULT_DIR}" && bash "${HOP}" test -e dev -l Minimal -t 0007-passes --json relative/passes.json --junit relative/passes.xml) >"${LOG}" 2>&1
fi
code=$?
[ "${code}" -eq 0 ] || fail "hop test with relative result files exited with ${code}, expected 0"
[ -s "${RESULT_DIR}/relative/passes.json" ] || fail "hop test did not write relative/passes.json in the folder it ran from"
[ -s "${RESULT_DIR}/relative/passes.xml" ] || fail "hop test did not write relative/passes.xml in the folder it ran from"

# A strict test that refused to run lists the transforms in its result
RESULT="${RESULT_DIR}/strict.json"
check '[w["transform"] for w in t["0007-strict"]["realWrites"]] == ["Write file"]' "that the refused strict test lists Write file"

LOG="$(mktemp)"
if [ -x "${HOP}" ]; then
  "${HOP}" test -e dev -t no-such-test >"${LOG}" 2>&1
else
  bash "${HOP}" test -e dev -t no-such-test >"${LOG}" 2>&1
fi
code=$?
[ "${code}" -eq 2 ] || fail "hop test of a test that doesn't exist exited with ${code}, expected 2"

rm -rf "${RESULT_DIR}" "${WRITTEN}"
echo "hop test runs the unit tests, reports the transforms that wrote for real, and a strict test refuses to run"
