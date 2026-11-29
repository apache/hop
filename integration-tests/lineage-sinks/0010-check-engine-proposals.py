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
"""Checks what the pipelines main-0002 ran on Beam and on native Spark reported to the DataHub
stand-in (see 0010-check-and-stop-datahub-stub.sh).

Each transform of such a run is a DataHub task of its pipeline, with the datasets it declares as
its inputs and outputs, as a local run reports them. The pipelines the Beam and Spark workers run
the transforms in report nothing of their own.

Usage: python3 -I 0010-check-engine-proposals.py <proposal log>
"""

import json
import sys
import time
from urllib.parse import quote

# The pipeline, its transforms, and per transform a part of the dataset URNs it reads and writes
RUNS = {
    "0010-lineage-sink-beam-direct": {
        "customers-noheader-1k.txt": ("inputDatasets", "engines/customers-noheader-1k.txt"),
        "FL and CA": None,
        "customers-ca-fl.csv": ("outputDatasets", "lineage-sinks-it/beam/customers-ca-fl.csv"),
        "customers-ca-fl shards": ("outputDatasets", "lineage-sinks-it/beam/shards/customers-ca-fl*.csv"),
    },
    "0011-lineage-sink-spark-native": {
        "Spark File Input": ("inputDatasets", "engines/customers-1k.txt"),
        "State starts with NO": None,
        "Spark File Output": ("outputDatasets", "lineage-sinks-it/spark/no-states"),
    },
}
# What the pipelines the workers run the transforms in are called
WORKER_RUNS = ("beam-transform-local", "spark-transform-local", "_INJECTOR_")


def proposals(path):
    with open(path, encoding="utf-8") as log:
        return [json.loads(line) for line in log if line.strip()]


def jobs(kept, pipeline, aspect):
    """The aspects of the tasks of a pipeline, by task URN: the values written in full, as a list.
    The sink also writes patches (a list of operations), which add the links to other runs."""
    found = {}
    for p in kept:
        urn = p["entityUrn"] or ""
        if p["aspectName"] == aspect and urn.startswith("urn:li:dataJob:") and pipeline in urn:
            values = found.setdefault(urn, [])
            if isinstance(p.get("value"), dict):
                values.append(p["value"])
    return found


def job_of(urns, transform):
    for urn in urns:
        if urn.endswith("," + transform + ")") or urn.endswith("," + quote(transform, safe="") + ")"):
            return urn
    return None


def everything_arrived(kept):
    return all(
        len(jobs(kept, pipeline, "dataJobInputOutput")) >= len([t for t, io in transforms.items() if io])
        and len(jobs(kept, pipeline, "dataJobInfo")) >= len(transforms)
        for pipeline, transforms in RUNS.items()
    )


def main(path):
    deadline = time.time() + 90
    while time.time() < deadline and not everything_arrived(proposals(path)):
        time.sleep(1)
    time.sleep(5)
    kept = proposals(path)
    problems = []
    for pipeline, transforms in RUNS.items():
        if not any(pipeline in (p["entityUrn"] or "") for p in kept):
            problems.append(f"nothing about {pipeline} reached DataHub")
            continue
        infos = jobs(kept, pipeline, "dataJobInfo")
        edges = jobs(kept, pipeline, "dataJobInputOutput")
        for transform, io in transforms.items():
            urn = job_of(infos, transform)
            if urn is None:
                problems.append(f"no task for transform '{transform}' of {pipeline}: {sorted(infos)}")
                continue
            if io is None:
                continue
            side, dataset = io
            values = edges.get(job_of(edges, transform) or "") or []
            datasets = [urn for value in values for urn in value.get(side) or []]
            if not any(dataset in urn or quote(dataset, safe="/") in urn for urn in datasets):
                problems.append(
                    f"transform '{transform}' of {pipeline} has no {dataset} in its {side}: {datasets}"
                )
    leaked = sorted({p["entityUrn"] for p in kept if any(w in (p["entityUrn"] or "") for w in WORKER_RUNS)})
    if leaked:
        problems.append(f"a pipeline a worker runs a transform in reported its own lineage: {leaked}")
    for problem in problems:
        print("PROBLEM: " + problem)
    if problems:
        return 1
    print(f"Beam and Spark runs reported their transforms and datasets: {len(kept)} proposals")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
