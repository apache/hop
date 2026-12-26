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
# A minimal MCP client over STDIO for main-0012-lint-file-mcp-serve: it starts the command given
# after --, talks JSON-RPC to it one line at a time, as MCP clients do, and checks lint_file.
#
#   lint-file-client.py propose <project home> -- hop mcp serve -n lint-file -j default
#   lint-file-client.py read -- hop mcp serve -n lint-file-read -j default
#
# Prints OK and FAIL lines, exits 1 when anything failed.

import hashlib
import json
import os
import re
import subprocess
import sys
import threading

TIMEOUT = 120
PIPELINE = "agent/load-rows.hpl"
ORPHANED_TRANSFORM = "TRANS-002"

# A JavaScript transform whose start script writes a file. Its check() runs that script.
START_SCRIPT = """<transform>
  <name>Script</name>
  <type>ScriptValueMod</type>
  <distribute>Y</distribute>
  <copies>1</copies>
  <jsScripts>
    <jsScript>
      <jsScript_type>0</jsScript_type>
      <jsScript_name>Transform script</jsScript_name>
      <jsScript_script>var x = 1;</jsScript_script>
    </jsScript>
    <jsScript>
      <jsScript_type>1</jsScript_type>
      <jsScript_name>Start script</jsScript_name>
      <jsScript_script>new java.io.File("%s").createNewFile();</jsScript_script>
    </jsScript>
  </jsScripts>
  <fields/>
</transform>"""

failures = []

# A tool of project text wraps its result for the model: a notice, then the JSON between tags with
# an id of their own. Programs read the same JSON as structured content.
WRAPPED = re.compile(r"\A[^\n]+\n<(project-data-[0-9a-f]{16})>\n(.*)\n</\1>\Z", re.S)


def check(ok, message):
    print(("OK: " if ok else "FAIL: ") + message, flush=True)
    if not ok:
        failures.append(message)


def payload(answer):
    text = answer["content"][0]["text"]
    match = WRAPPED.match(text)
    if "structuredContent" not in answer or not match \
            or json.loads(match.group(2)) != answer["structuredContent"]:
        raise RuntimeError("not wrapped as project data: %s" % text[:300])
    return answer["structuredContent"]


class Client:
    def __init__(self, command):
        self.process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf-8")
        self.not_json = []
        self.next_id = 1
        # Drain stderr so the server never blocks on a full pipe
        self.stderr = []
        self.stderr_reader = threading.Thread(target=lambda: self.stderr.extend(self.process.stderr),
                                              daemon=True)
        self.stderr_reader.start()

    def send(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def request(self, method, params=None):
        request_id = self.next_id
        self.next_id += 1
        self.send({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or {}})
        while True:
            line = self.read_line()
            if line is None:
                raise RuntimeError("the server closed stdout before answering " + method)
            try:
                message = json.loads(line)
            except ValueError:
                self.not_json.append(line)
                continue
            if message.get("id") == request_id:
                if "error" in message:
                    raise RuntimeError(method + " failed: " + json.dumps(message["error"]))
                return message["result"]

    def read_line(self):
        result = []
        reader = threading.Thread(target=lambda: result.append(self.process.stdout.readline()),
                                  daemon=True)
        reader.start()
        reader.join(TIMEOUT)
        if reader.is_alive():
            raise RuntimeError("no answer within %d seconds" % TIMEOUT)
        return result[0] or None

    def call(self, tool, arguments):
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        if result.get("isError"):
            return True, result["content"][0]["text"]
        return False, payload(result)

    def close(self):
        self.process.stdin.close()
        try:
            rc = self.process.wait(TIMEOUT)
            check(rc == 0, "the server ended with exit code 0 when stdin closed (%s)" % rc)
            self.stderr_reader.join(TIMEOUT)
        except subprocess.TimeoutExpired:
            self.process.kill()
            check(False, "the server ended when stdin closed")
        for line in self.process.stdout:
            try:
                json.loads(line)
            except ValueError:
                self.not_json.append(line)


def orphaned(result, transform):
    return [finding for finding in result.get("findings", [])
            if finding.get("ruleId") == ORPHANED_TRANSFORM
            and finding.get("source", {}).get("name") == transform]


def sha256(path):
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def propose(client, tools, project_home):
    check("lint_file" in tools, "the propose scope offers lint_file: %s" % tools)
    pipeline_file = os.path.join(project_home, PIPELINE)
    before = sha256(pipeline_file)

    error, now = client.call("lint_file", {"path": PIPELINE})
    check(not error and now.get("path") == PIPELINE and "summary" in now,
          "lint_file lints a file of the project: %s" % now)
    if error:
        return
    check(orphaned(now, "Audit") == [], "the file has no Audit transform: %s" % now["findings"])

    # A proposal with a finding: a transform without a hop
    error, alone = client.call("propose_pipeline_change", {
        "path": PIPELINE,
        "edits": [{"op": "add_transform", "name": "Audit", "pluginId": "Dummy", "x": 600, "y": 200}]})
    check(not error, "propose_pipeline_change makes a proposal: %s" % alone)
    if error:
        return
    error, linted = client.call("lint_file", {"proposal": alone["id"]})
    check(not error and linted.get("path") == PIPELINE and linted.get("proposal") == alone["id"],
          "lint_file lints a proposal under the path of its file: %s" % linted)
    findings = [] if error else orphaned(linted, "Audit")
    check(len(findings) == 1 and findings[0].get("file") == PIPELINE,
          "the proposal leaves Audit without a hop, and lint_file says so: %s"
          % (linted if error else linted["findings"]))
    check(not error and linted["summary"]["total"] == now["summary"]["total"] + 1,
          "that is the one finding the proposal adds: %s and %s"
          % (now["summary"], None if error else linted["summary"]))

    # A proposal without it: the same transform with a hop
    error, connected = client.call("propose_pipeline_change", {
        "path": PIPELINE,
        "edits": [{"op": "add_transform", "name": "Audit", "pluginId": "Dummy", "x": 600, "y": 200},
                  {"op": "add_hop", "from": "Converted", "to": "Audit"}]})
    check(not error, "propose_pipeline_change makes a second proposal: %s" % connected)
    if not error:
        error, linted = client.call("lint_file", {"proposal": connected["id"]})
        check(not error and orphaned(linted, "Audit") == [],
              "with a hop to Audit, lint_file finds no orphaned transform: %s" % linted)

    # An agent can lint a proposal before anyone has looked at it, so linting runs nothing of it
    marker = os.path.join(project_home, "output", "start-script-ran")
    if os.path.exists(marker):
        os.remove(marker)
    error, script = client.call("propose_pipeline_change", {
        "path": PIPELINE,
        "edits": [{"op": "add_transform", "name": "Script", "pluginId": "ScriptValueMod",
                   "x": 600, "y": 300, "transformXml": START_SCRIPT % marker},
                  {"op": "add_hop", "from": "Converted", "to": "Script"}]})
    check(not error, "propose_pipeline_change makes a proposal with a start script: %s" % script)
    if not error:
        error, linted = client.call("lint_file", {"proposal": script["id"]})
        check(not error and linted.get("proposal") == script["id"],
              "lint_file lints the proposal with a start script: %s" % linted)
        check(not os.path.exists(marker), "lint_file doesn't run the start script")

    check(sha256(pipeline_file) == before, "linting the proposals leaves the file as it was")

    error, message = client.call("lint_file", {"proposal": "nope"})
    check(error and "You have no proposal nope" in message,
          "lint_file of an unknown proposal is an error: %s" % message)
    error, message = client.call("lint_file", {"path": "agent/gone.hpl"})
    check(error and "The project has no file agent/gone.hpl" in message,
          "lint_file of a file that doesn't exist is an error: %s" % message)
    error, message = client.call("lint_file", {"path": "../outside.hpl"})
    check(error, "lint_file refuses a path out of the project: %s" % message)


def main():
    mode = sys.argv[1]
    command = sys.argv[sys.argv.index("--") + 1:]
    client = Client(command)
    try:
        init = client.request("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "main-0012-lint-file-mcp-serve", "version": "1"}})
        check(init["serverInfo"]["name"] == "apache-hop", "initialize answers as apache-hop")
        client.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        tools = [tool["name"] for tool in client.request("tools/list")["tools"]]

        if mode == "propose":
            propose(client, tools, sys.argv[2])
        else:
            check("get_node" in tools and "lint_file" not in tools,
                  "the read scope doesn't offer lint_file: %s" % tools)
    except Exception as e:  # noqa: BLE001 - report and fail
        check(False, str(e))
    finally:
        client.close()

    check(client.not_json == [], "stdout only carries JSON-RPC: %s" % client.not_json[:5])
    if failures:
        print("--- stderr of the server ---")
        print("".join(client.stderr[-200:]))
        print("%d check(s) failed" % len(failures))
        sys.exit(1)
    print("All checks passed")


if __name__ == "__main__":
    main()
