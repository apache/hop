#!/usr/bin/env python3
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
# Compares a project made from the hop-samples template with the samples it came from.
#
# Usage: compare-project.py SHOW_JSON SAMPLES_FOLDER PROJECT_FOLDER
#
# SHOW_JSON is the output of "hop template show hop-samples --json" (log lines before the JSON are
# skipped). Every file the template lists must be in the project with the content of the sample,
# no excluded file may be there, and the project holds nothing else but the record of the applied
# template.

import hashlib
import json
import os
import sys


def sha(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def files_in(folder):
    found = set()
    for root, dirs, names in os.walk(folder):
        dirs[:] = [d for d in dirs if not d.startswith(".")]
        for name in names:
            if not name.startswith("."):
                found.add(os.path.relpath(os.path.join(root, name), folder).replace(os.sep, "/"))
    return found


def main():
    show_json, samples, project = sys.argv[1:4]
    with open(show_json) as f:
        text = f.read()
    show = json.loads(text[text.index("{"):])
    listed = set(show["files"])
    excluded = [e.rstrip("/") for e in show["descriptor"]["exclude"]]
    failures = []

    if len(listed) < 300:
        failures.append(f"the template lists only {len(listed)} files")
    for path in listed:
        for e in excluded:
            if path == e or path.startswith(e + "/"):
                failures.append(f"{path} is listed, but {e} is excluded")

    in_project = files_in(project)
    for path in sorted(listed):
        target = os.path.join(project, path)
        if not os.path.isfile(target):
            failures.append(f"{path} is missing from the project")
        elif sha(target) != sha(os.path.join(samples, path)):
            failures.append(f"{path} differs from the sample")
    extra = in_project - listed - {"metadata/applied-template/hop-samples.json"}
    for path in sorted(extra):
        failures.append(f"{path} is in the project but not in the template")
    if "metadata/applied-template/hop-samples.json" not in in_project:
        failures.append("the project does not record the applied template")

    # Excluded samples that are installed must stay out of the project
    skipped = 0
    for e in excluded:
        if os.path.exists(os.path.join(samples, e)):
            skipped += 1
            if os.path.exists(os.path.join(project, e)):
                failures.append(f"excluded {e} is in the project")
    if skipped == 0:
        failures.append("none of the excluded samples is installed; the check proves nothing")

    for failure in failures:
        print("FAIL: " + failure)
    if failures:
        return 1
    print(f"The project holds the {len(listed)} files of the template; {skipped} excluded samples stayed out.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
