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
"""Checks what main-0005-lineage-publish-runs published, from the OpenLineage log of
datahub-ingest-stub.py.

0014-lineage-runs-workflow ran 0014-lineage-runs-pipeline without a lineage sink, while the
lineage-runs execution information location recorded both runs. Publish runs to lineage then sent
them to the stand-in. Each run arrives once, started and completed, under the id it ran with (the
name of its execution in the location), at the time it ran rather than when it was published. The
pipeline run has the action that started it as its parent, and the files its transforms read and
wrote.

Usage: python3 -I 0014-check-runs.py <OpenLineage log> <folder of the location>
"""

import json
import os
import re
import sys
import time
from datetime import datetime

WORKFLOW = "0014-lineage-runs-workflow"
PIPELINE = "0014-lineage-runs-pipeline"
ACTION = WORKFLOW + "/Load customers"


def events(path):
    with open(path, encoding="utf-8") as log:
        return [json.loads(line) for line in log if line.strip()]


def seconds(event_time):
    """Seconds since the epoch. OpenLineage leaves out the trailing zeros of the fraction
    (08:23:36.67), which Python before 3.11 does not read: it is padded to six digits."""
    head, fraction, zone = re.match(
        r"(.*T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(.*)$", event_time.replace("Z", "+00:00")
    ).groups()
    padded = f"{head}.{(fraction or '0').ljust(6, '0')[:6]}{zone}"
    return datetime.fromisoformat(padded).timestamp()


def recorded_ids(folder):
    """The ids of the executions the location has, from the names of its files and folders."""
    ids = set()
    for _, dirs, files in os.walk(folder):
        for name in dirs + files:
            ids.add(name.split(".")[0])
    return ids


def runs_of(found, job):
    return [e for e in found if e["job"] == job]


def problems_with(found, recorded):
    problems = []
    for job in (WORKFLOW, PIPELINE):
        mine = runs_of(found, job)
        types = sorted(e["eventType"] for e in mine)
        if types != ["COMPLETE", "START"]:
            problems.append(f"{job} has to arrive started and completed once: {types}")
        if len({e["runId"] for e in mine}) > 1:
            problems.append(f"{job} arrived as more than one run: {mine}")
        for event in mine:
            if event["runId"] not in recorded:
                problems.append(f"{job} is not the run the location recorded: {event['runId']}")
    workflow_runs = {e["runId"] for e in runs_of(found, WORKFLOW)}
    action_runs = {e["runId"] for e in runs_of(found, ACTION)}
    for event in runs_of(found, PIPELINE):
        parent = event.get("parentRunId")
        # Started by the action, not by the workflow itself
        if not parent or parent in workflow_runs or (action_runs and parent not in action_runs):
            problems.append(f"the parent of {PIPELINE} is not the action that ran it: {event}")
    mine = [e for e in found if (e["job"] or "").startswith(PIPELINE)]
    writes = [o for e in mine for o in e["outputs"]]
    if not any(o.endswith("run-customers.csv") for o in writes):
        problems.append(f"{PIPELINE} did not write run-customers.csv: {writes}")
    reads = [i for e in mine for i in e["inputs"]]
    if not any(i.endswith("publish/customers.csv") for i in reads):
        problems.append(f"{PIPELINE} did not read publish/customers.csv: {reads}")
    mine = [e for e in found if (e["job"] or "").startswith("0014-lineage-runs")]
    if mine:
        published = min(e["received"] for e in mine)
        late = [e for e in mine if e.get("eventTime") and seconds(e["eventTime"]) > published]
        if late:
            problems.append(f"events carry the time they were published, not when they ran: {late}")
    return problems


def main(path, folder):
    recorded = recorded_ids(folder)
    # The action waited for the delivery; the stand-in may still be writing it down.
    deadline = time.time() + 30
    while time.time() < deadline and problems_with(events(path), recorded):
        time.sleep(1)
    found = events(path)
    problems = problems_with(found, recorded)
    if not recorded:
        problems.append(f"the location recorded no runs in {folder}")
    for problem in problems:
        print(f"PROBLEM: {problem}")
    if problems:
        for event in found:
            print(json.dumps(event))
        return 1
    print(f"{len(found)} OpenLineage events: the recorded runs of {WORKFLOW} and {PIPELINE}, as they ran")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
