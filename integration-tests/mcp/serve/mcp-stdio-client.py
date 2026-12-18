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
# A minimal MCP client over STDIO for main-0002-mcp-serve: it starts the command given after --,
# talks JSON-RPC to it one line at a time, as MCP clients do, and checks what comes back.
#
#   mcp-stdio-client.py read -- hop mcp serve -n default -j default
#   mcp-stdio-client.py no-tools -- hop mcp serve -n no-tools -j default
#   mcp-stdio-client.py propose -- hop mcp serve -n propose -j default
#
# Prints OK and FAIL lines, exits 1 when anything failed.

import json
import subprocess
import sys
import threading

TIMEOUT = 120
SECRETS = ["ItSup3rS3cretPassword", "ItVar1ableS3cretValue"]

failures = []


def check(ok, message):
    print(("OK: " if ok else "FAIL: ") + message, flush=True)
    if not ok:
        failures.append(message)


class Client:
    def __init__(self, command):
        self.process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf-8")
        self.lines = []
        self.not_json = []
        self.next_id = 1
        # Drain stderr so the server never blocks on a full pipe
        self.stderr = []
        threading.Thread(target=lambda: self.stderr.extend(self.process.stderr), daemon=True).start()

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
        reader = threading.Thread(target=lambda: result.append(self.process.stdout.readline()))
        reader.daemon = True
        reader.start()
        reader.join(TIMEOUT)
        if reader.is_alive():
            raise RuntimeError("no answer within %d seconds" % TIMEOUT)
        line = result[0]
        if line == "":
            return None
        self.lines.append(line)
        return line

    def call(self, tool, arguments):
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        text = result["content"][0]["text"]
        return result.get("isError", False), (text if result.get("isError") else json.loads(text))

    def close(self):
        self.process.stdin.close()
        try:
            rc = self.process.wait(TIMEOUT)
            check(rc == 0, "the server ended with exit code 0 when stdin closed (%s)" % rc)
        except subprocess.TimeoutExpired:
            self.process.kill()
            check(False, "the server ended when stdin closed")
        for line in self.process.stdout:
            self.lines.append(line)
            try:
                json.loads(line)
            except ValueError:
                self.not_json.append(line)


def propose(client, tools):
    check(tools == ["list_nodes", "get_node", "search_nodes", "propose_pipeline_change",
                    "propose_workflow_change", "get_proposal", "list_proposals"],
          "the read and propose tools: %s" % tools)

    # The path comes from the harvested pipeline node, as an assistant would find it
    _, pipeline = client.call("get_node", {"id": "pipeline:default:subject/load-orders.hpl"})
    path = pipeline["properties"]["path"]
    error, proposal = client.call("propose_pipeline_change", {
        "path": path,
        "edits": [
            {"op": "add_transform", "name": "Audit", "pluginId": "Dummy", "x": 500, "y": 100},
            {"op": "add_hop", "from": "Done", "to": "Audit"}]})
    check(not error, "propose_pipeline_change makes a proposal: %s" % proposal)
    if error:
        return
    diff = proposal["diff"]
    check(diff.startswith("--- a/subject/load-orders.hpl\n+++ b/subject/load-orders.hpl\n"),
          "the diff names the file: %s" % diff[:200])
    check("+    <name>Audit</name>" in diff and "+      <to>Audit</to>" in diff,
          "the diff adds the transform and the hop: %s" % diff)
    check(not any(line.startswith("-") and not line.startswith("---") for line in diff.split("\n")),
          "the diff removes nothing")
    check(all(not finding["isNew"] for finding in proposal["findings"]),
          "no new findings: %s" % proposal["findings"])

    _, got = client.call("get_proposal", {"id": proposal["id"]})
    check("<name>Audit</name>" in got.get("file", ""), "get_proposal returns the changed file")
    _, listed = client.call("list_proposals", {})
    check([p["id"] for p in listed["proposals"]] == [proposal["id"]],
          "list_proposals lists the proposal: %s" % listed)

    error, message = client.call("propose_pipeline_change", {
        "path": path,
        "edits": [{"op": "add_transform", "name": "Audit2", "pluginId": "Dummy", "x": 1, "y": 1},
                  {"op": "add_hop", "from": "Done", "to": "Nowhere"}]})
    check(error and "Edit 2 (add_hop)" in message and "Edit 1" not in message,
          "a blocked edit makes no proposal and is named: %s" % message)

    for bad in ["archive/old-load.hpl", "../mcp/subject/load-orders.hpl", "subject/missing.hpl"]:
        error, message = client.call("propose_pipeline_change", {
            "path": bad, "edits": [{"op": "delete_transform", "name": "Done"}]})
        check(error, "no proposal for %s: %s" % (bad, message))

    error, created = client.call("propose_pipeline_change", {
        "path": "subject/new-pipeline.hpl", "create": True,
        "edits": [{"op": "add_transform", "name": "Start", "pluginId": "Dummy", "x": 100, "y": 100}]})
    check(not error and created["diff"].startswith("--- /dev/null\n+++ b/subject/new-pipeline.hpl"),
          "a new pipeline is proposed: %s" % created)

    error, workflow = client.call("propose_workflow_change", {
        "path": "subject/run-load.hwf",
        "edits": [{"op": "add_action", "name": "Success", "pluginId": "SUCCESS", "x": 500, "y": 100},
                  {"op": "add_hop", "from": "Load the orders", "to": "Success"}]})
    check(not error and "+      <name>Success</name>" in workflow["diff"],
          "propose_workflow_change makes a proposal: %s" % workflow)


def main():
    mode = sys.argv[1]
    command = sys.argv[sys.argv.index("--") + 1:]
    client = Client(command)
    try:
        init = client.request("initialize", {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "main-0002-mcp-serve", "version": "1"}})
        check(init["serverInfo"]["name"] == "apache-hop", "initialize answers as apache-hop")
        client.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        tools = [tool["name"] for tool in client.request("tools/list")["tools"]]

        if mode == "no-tools":
            check(tools == [], "no tools without the read scope: %s" % tools)
        elif mode == "propose":
            propose(client, tools)
        else:
            check(tools == ["list_nodes", "get_node", "search_nodes"], "the read tools: %s" % tools)

            _, pipelines = client.call("list_nodes", {"label": "pipeline"})
            ids = [node["id"] for node in pipelines["nodes"]]
            check("pipeline:default:subject/load-orders.hpl" in ids, "list_nodes pipeline: %s" % ids)

            _, types = client.call("list_nodes", {"label": "transform-type", "limit": 1000})
            check(any(node["id"] == "transform-type:TableInput" for node in types["nodes"]),
                  "list_nodes transform-type has TableInput")

            _, transform = client.call(
                "get_node", {"id": "transform:default:subject/load-orders.hpl#Read orders"})
            edges = [(edge["type"], edge["to"]) for edge in transform["edges"]]
            check(("IS_A", "transform-type:TableInput") in edges, "get_node follows IS_A: %s" % edges)

            _, variable = client.call("get_node", {"id": "variable:default:WAREHOUSE_PASSWORD"})
            check(variable.get("description") == "[redacted]",
                  "the description of WAREHOUSE_PASSWORD is redacted: %s" % variable)

            _, found = client.call("search_nodes", {"text": "warehouse"})
            found_ids = [node["id"] for node in found["nodes"]]
            check("metadata:default:rdbms/warehouse" in found_ids, "search_nodes: %s" % found_ids)

            error, message = client.call("get_node", {"id": "pipeline:other:x.hpl"})
            check(error, "get_node of an unknown id is an error: %s" % message)
    except Exception as e:  # noqa: BLE001 - report and fail
        check(False, str(e))
    finally:
        client.close()

    check(client.not_json == [], "stdout only carries JSON-RPC: %s" % client.not_json[:5])
    transcript = "".join(client.lines)
    check(not any(secret in transcript for secret in SECRETS), "no secret on stdout")
    if failures:
        print("--- stderr of the server ---")
        print("".join(client.stderr[-50:]))
        print("%d check(s) failed" % len(failures))
        sys.exit(1)


if __name__ == "__main__":
    main()
