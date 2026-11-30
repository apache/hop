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
"""Checks what an OpenLineage sink set up with the HOP_LINEAGE_* variables got from a hop-run of
0009-lineage-sink-openlineage-unit-test, from the OpenLineage log of datahub-ingest-stub.py.

The workflow runs the unit test lineage-sinks-unit-test, which runs a copy of
0006-lineage-sink-unit-tested. The sink gets the workflow's run and the test's result, which ends
the test's run once, as COMPLETE: it passes. It gets nothing else of that run, nor of its transforms
(issue #9795).

Usage: python3 -I 0013-check-variable-sinks.py <OpenLineage log>
"""

import json
import sys
import time

WORKFLOW = "0009-lineage-sink-openlineage-unit-test"
TESTED = "0006-lineage-sink-unit-tested"


def events(path):
    with open(path, encoding="utf-8") as log:
        return [json.loads(line) for line in log if line.strip()]


def problems_with(found):
    problems = []
    if not any(WORKFLOW in (e["job"] or "") for e in found):
        problems.append(f"the run of {WORKFLOW} did not reach the sink: is it set up?")
    results = [e for e in found if e["unitTest"]]
    if not results:
        problems.append("the unit test result did not reach the sink")
    for result in results:
        if result.get("passed") is not True:
            problems.append(f"the unit test result of {result['job']} did not pass: {result}")
    for run_id in sorted({e["runId"] for e in results}):
        types = [e["eventType"] for e in found if e["runId"] == run_id]
        ends = [t for t in types if t in ("COMPLETE", "FAIL", "ABORT")]
        if ends != ["COMPLETE"]:
            problems.append(f"the run of the unit test has to end once, as COMPLETE: {types}")
    for event in found:
        if TESTED in (event["job"] or "") and not event["unitTest"]:
            problems.append(f"the run of the copy of {TESTED} the unit test ran was reported: {event}")
    return problems


def main(path):
    # hop-run delivered its lineage before it ended; the stand-in may still be writing it down.
    deadline = time.time() + 30
    while time.time() < deadline and problems_with(events(path)):
        time.sleep(1)
    found = events(path)
    problems = problems_with(found)
    for problem in problems:
        print(f"PROBLEM: {problem}")
    if problems:
        for event in found:
            print(json.dumps(event))
        return 1
    print(f"{len(found)} OpenLineage events: the test's result and the workflow's run, no run of the copy of {TESTED}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
