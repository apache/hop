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
# Issue #9903: 003-rejected-rows.hpl sends its two rows down an error hop. The execution
# information the caching file location stored for it must say it finished without failing,
# keep the status "Finished" that Hop Server and older clients wait for, and count 2 rejected
# rows in its details.

set -u

ROOT="${CACHING_FILE_LOCATION:-/tmp/caching-file-location}"

# The location writes the state when the pipeline's run ends: wait a little for the file.
for attempt in $(seq 1 20); do
  if python3 -I - "${ROOT}" <<'PY'
import json, os, sys

root = sys.argv[1]
found = []
for folder, _, files in os.walk(root):
    for name in files:
        if not name.endswith(".json"):
            continue
        try:
            entry = json.load(open(os.path.join(folder, name)))
        except Exception:
            continue
        state = entry.get("executionState") or {}
        if entry.get("name") == "003-rejected-rows" and state.get("executionEndDate"):
            found.append(state)
if not found:
    sys.exit(2)
# The newest run: a folder kept between local runs can hold older ones
state = max(found, key=lambda s: str(s.get("executionEndDate")))
problems = []
if state.get("statusDescription") != "Finished":
    problems.append("status is %r, expected 'Finished'" % state.get("statusDescription"))
if state.get("failed"):
    problems.append("the run failed")
if (state.get("details") or {}).get("rejectedRows") != "2":
    problems.append("details.rejectedRows is %r, expected '2'" % (state.get("details") or {}).get("rejectedRows"))
if "rejectedRows" in state:
    problems.append("rejectedRows is a property of the state, older Hop versions can't read that")
if problems:
    print("FAILED: " + "; ".join(problems))
    print(json.dumps(state, indent=2)[:4000])
    sys.exit(1)
print("The stored state of 003-rejected-rows finished, didn't fail and counts 2 rejected rows")
PY
  then
    exit 0
  else
    code=$?
    [ "${code}" -eq 1 ] && exit 1
  fi
  sleep 1
done
echo "FAILED: no finished execution state of 003-rejected-rows in ${ROOT}"
exit 1
