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
# Checks a project that the kafka-samples, sftp-samples and xml-samples items templates were added
# to, with KAFKA_SERVER=broker.example.com:9092 and SFTP_PASSWORD=it-sftp-secret given on the
# command line.
#
# Usage: check-items.py PROJECT_FOLDER ENVIRONMENT_FILE SAMPLES_FOLDER

import json
import os
import sys

SECRET = "it-sftp-secret"


def variables(path):
    with open(path, encoding="utf-8") as f:
        config = json.load(f)
    found = config.get("config", config).get("variables", [])
    return {v["name"]: v.get("value") for v in found}


def main():
    project, environment_file, samples = sys.argv[1:4]
    failures = []

    # The files land in the template's folder, metadata in the project's metadata folder
    for name, source in [
        ("samples/kafka/transforms/kafka-producer-create-pokemon-data.hpl",
         "transforms/kafka-producer-create-pokemon-data.hpl"),
        ("samples/kafka/transforms/kafka-consumer-read-pokemon-data.hpl",
         "transforms/kafka-consumer-read-pokemon-data.hpl"),
        ("samples/kafka/transforms/kafka-consumer-read-pokemon-data-child.hpl",
         "transforms/kafka-consumer-read-pokemon-data-child.hpl"),
        ("samples/sftp/actions/requires-setup/sftp-put-get.hwf",
         "actions/requires-setup/sftp-put-get.hwf"),
        ("samples/xml/actions/xml-well-formed.hwf", "actions/xml-well-formed.hwf"),
        ("samples/xml/files/xml-actions/orders.xml", "files/xml-actions/orders.xml"),
        ("metadata/sftp-connection/samples-sftp.json",
         "metadata/sftp-connection/samples-sftp.json"),
    ]:
        target = os.path.join(project, name)
        if not os.path.isfile(target):
            failures.append(name + " was not added")
            continue
        with open(target, "rb") as a, open(os.path.join(samples, source), "rb") as b:
            if a.read() != b.read():
                failures.append(name + " differs from the sample " + source)
    if os.path.exists(os.path.join(project, "samples/sftp/metadata")):
        failures.append("metadata went into samples/sftp instead of the project's metadata folder")

    # Defaults are the same in every environment: they go to the project. A value without a
    # default and a secret differ per environment: they go to the environment file.
    project_variables = variables(os.path.join(project, "project-config.json"))
    environment_variables = variables(environment_file)
    for name, value in [("KAFKA_TOPIC", "hop-samples"), ("SFTP_PORT", "22")]:
        if project_variables.get(name) != value:
            failures.append(
                "project variable %s is %r, expected %r" % (name, project_variables.get(name), value))
    for name, value in [("KAFKA_SERVER", "broker.example.com:9092"), ("SFTP_PASSWORD", SECRET)]:
        if environment_variables.get(name) != value:
            failures.append(
                "environment variable %s is %r, expected %r"
                % (name, environment_variables.get(name), value))
        if name in project_variables:
            failures.append(name + " went into the project as well")

    # The secret is nowhere in the project folder
    for folder, _, files in os.walk(project):
        for file in files:
            path = os.path.join(folder, file)
            with open(path, "rb") as f:
                if SECRET.encode() in f.read():
                    failures.append("the SFTP password is in " + os.path.relpath(path, project))

    # The plugin the SFTP samples need is a requirement of the project
    hop_env = os.path.join(project, "hop-env.yaml")
    if not os.path.isfile(hop_env):
        failures.append("no hop-env.yaml in the project")
    else:
        with open(hop_env, encoding="utf-8") as f:
            text = f.read()
        if "artifactId: hop-tech-sftp" not in text:
            failures.append("hop-env.yaml does not require hop-tech-sftp:\n" + text)

    for failure in failures:
        print("FAIL: " + failure)
    if failures:
        sys.exit(1)
    print("files, variables and requirements are where they belong")


if __name__ == "__main__":
    main()
