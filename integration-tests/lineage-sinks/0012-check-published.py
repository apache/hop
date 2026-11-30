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
"""Checks what main-0003-lineage-publish published, from the logs of datahub-ingest-stub.py.

Usage: python3 -I 0012-check-published.py <proposal log> <OpenLineage log>

The pipeline in publish/ never runs. Published to the OpenLineage stand-in, it is a job event with
the files and table it reads and writes, and no run. Published to the DataHub stand-in with the
Publish lineage action, it is a flow with tasks and datasets, and no run instance.
Exit code 0 when all is as expected, 1 otherwise.
"""

import json
import sys

PIPELINE = "0005-lineage-sink-published"
PUBLISHED_FLOW = "publish/0005-lineage-sink-published.hpl"


def lines(path):
    kept = []
    with open(path, encoding="utf-8") as log:
        for line in log:
            if line.strip():
                kept.append(json.loads(line))
    return kept


def openlineage_problems(events):
    problems = []
    if not events:
        return ["the OpenLineage stand-in got nothing"]
    runs = [e for e in events if not e.get("jobEvent")]
    if runs:
        problems.append(f"the OpenLineage stand-in got {len(runs)} run event(s): {runs[:3]}")
    published = [e for e in events if e.get("jobEvent") and PIPELINE in (e.get("job") or "")]
    if not published:
        jobs = sorted({e.get("job") for e in events})
        problems.append(f"no job event of {PIPELINE}, only of {jobs}")
        return problems
    inputs = {name for e in published for name in e.get("inputs") or []}
    outputs = {name for e in published for name in e.get("outputs") or []}
    if not any(name.endswith("customers.csv") for name in inputs):
        problems.append(f"the job event of {PIPELINE} doesn't read customers.csv: {sorted(inputs)}")
    if not any("published-customers" in name for name in outputs):
        problems.append(
            f"the job event of {PIPELINE} doesn't write published-customers: {sorted(outputs)}"
        )
    return problems


def datahub_problems(proposals):
    problems = []
    published = [p for p in proposals if PUBLISHED_FLOW in (p.get("entityUrn") or "")]
    aspects = {p["aspectName"] for p in published}
    for aspect in ("dataFlowInfo", "dataJobInfo", "dataJobInputOutput"):
        if aspect not in aspects:
            problems.append(f"the published pipeline has no {aspect} in DataHub: {sorted(aspects)}")
    instances = [
        p for p in proposals if (p.get("entityUrn") or "").startswith("urn:li:dataProcessInstance:")
    ]
    if instances:
        problems.append(f"DataHub got {len(instances)} run instance proposal(s) from a publication")
    return problems


def main(proposal_log, openlineage_log):
    problems = openlineage_problems(lines(openlineage_log)) + datahub_problems(lines(proposal_log))
    for problem in problems:
        print("PROBLEM: " + problem)
    if problems:
        return 1
    print(
        "The published pipeline reached OpenLineage as a job event with what it reads and writes,"
        " and DataHub as a flow with tasks and datasets, without runs"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
