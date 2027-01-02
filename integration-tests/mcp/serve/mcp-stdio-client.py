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
#   mcp-stdio-client.py apply <project home> -- hop mcp serve -n apply -j default
#   mcp-stdio-client.py apply-only -- hop mcp serve -n apply-only -j default
#   mcp-stdio-client.py manage <folder> -- hop mcp serve -n manage -j default
#   mcp-stdio-client.py managed <folder> -- hop mcp serve -n manage -e sales-dev
#
# Prints OK and FAIL lines, exits 1 when anything failed.

import json
import os
import re
import shutil
import subprocess
import sys
import threading

TIMEOUT = 120
# The last one is a password the propose run gives as a value, which the server refuses
SECRETS = ["ItSup3rS3cretPassword", "ItVar1ableS3cretValue", "ItPr0posedS3cretValue"]
READ_TOOLS = ["list_nodes", "get_node", "search_nodes", "get_component_schema",
              "get_documentation", "get_metadata_schema",
              "validate_file", "list_executions", "get_execution"]
PROPOSE_TOOLS = ["propose_pipeline_change", "propose_workflow_change", "propose_metadata_object",
                 "get_proposal", "list_proposals", "compare_files", "get_transform", "get_action",
                 "get_execution_log"]
APPLIED_CONNECTION = "mcp-applied-connection"
MANAGE_TOOLS = ["list_projects", "create_project", "create_environment", "set_variables", "list_plugins",
                "install_plugin"]

failures = []



# A tool of project text wraps its result for the model: a notice, then the JSON between tags with
# an id of their own. Programs read the same JSON as structured content.
WRAPPED = re.compile(r"\A[^\n]+\n<(project-data-[0-9a-f]{16})>\n(.*)\n</\1>\Z", re.S)


def payload(answer):
    text = answer["content"][0]["text"]
    if "structuredContent" not in answer:
        return json.loads(text)
    match = WRAPPED.match(text)
    if not match or json.loads(match.group(2)) != answer["structuredContent"]:
        raise RuntimeError("not wrapped as project data: %s" % text[:300])
    return answer["structuredContent"]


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
            self.lines.append(line)
            try:
                json.loads(line)
            except ValueError:
                self.not_json.append(line)


def propose(client, tools):
    check(tools == READ_TOOLS + PROPOSE_TOOLS, "the read and propose tools: %s" % tools)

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

    read_parts(client)
    execution_log(client)

    # The XML get_transform returns is what replace_transform takes: replacing a transform with it
    # changes nothing, and a change to it is proposed
    _, read = client.call("get_transform", {"path": path, "name": "Read orders"})
    xml = read.get("xml", "")
    error, message = client.call("propose_pipeline_change", {
        "path": path, "edits": [{"op": "replace_transform", "name": "Read orders",
                                 "transformXml": xml}]})
    check(error and "don't change pipeline" in message,
          "replace_transform with the XML of get_transform changes nothing: %s" % message)
    error, changed = client.call("propose_pipeline_change", {
        "path": path, "edits": [{"op": "replace_transform", "name": "Read orders",
                                 "transformXml": xml.replace("<limit>0</limit>",
                                                             "<limit>100</limit>")}]})
    lines = [] if error else [line[0] + line[1:].strip() for line in changed["diff"].split("\n")
                              if line.startswith(("+", "-"))
                              and not line.startswith(("+++", "---"))]
    check(not error and lines == ["-<limit>0</limit>", "+<limit>100</limit>"],
          "replace_transform with a changed setting of get_transform changes that setting: %s"
          % (changed if error else lines))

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

    # A list property takes an array that replaces the whole list, with the tags and values of the
    # XML: an added Constant gets two fields, and a configure in the same batch replaces them
    constants = [{"name": "source", "type": "String", "nullif": "web"},
                 {"name": "batch", "type": "Integer", "nullif": "7", "length": 9}]
    error, listed = client.call("propose_pipeline_change", {
        "path": path,
        "edits": [{"op": "add_transform", "name": "Constants", "pluginId": "Constant", "x": 500,
                   "y": 200, "properties": {"fields": constants}}]})
    added = [] if error else [line[1:].strip() for line in listed["diff"].split("\n")
                              if line.startswith("+") and not line.startswith("+++")]
    check(not error and added.count("<field>") == 2 and "<name>batch</name>" in added
          and "<type>Integer</type>" in added and "<nullif>web</nullif>" in added
          and "<length>9</length>" in added,
          "add_transform sets a list property from an array: %s" % (listed if error else added))
    error, replaced = client.call("propose_pipeline_change", {
        "path": path,
        "edits": [{"op": "add_transform", "name": "Constants", "pluginId": "Constant", "x": 500,
                   "y": 200, "properties": {"fields": constants}},
                  {"op": "configure_transform", "name": "Constants",
                   "properties": {"fields": [{"name": "only", "type": "String"}]}}]})
    diff = "" if error else replaced["diff"]
    check(not error and "<name>only</name>" in diff and "<name>batch</name>" not in diff,
          "configure_transform replaces the whole list: %s" % (replaced if error else diff))
    error, message = client.call("propose_pipeline_change", {
        "path": path,
        "edits": [{"op": "add_transform", "name": "Constants", "pluginId": "Constant", "x": 500,
                   "y": 200, "properties": {"fields": [{"nmae": "typo"}]}}]})
    check(error and "None of the properties can be set" in message and "fields" in message,
          "an item with a key the list doesn't have is refused: %s" % message)

    error, created = client.call("propose_pipeline_change", {
        "path": "subject/new-pipeline.hpl", "create": True,
        "edits": [{"op": "add_transform", "name": "Start", "pluginId": "Dummy", "x": 100, "y": 100}]})
    check(not error and created["diff"].startswith("--- /dev/null\n+++ b/subject/new-pipeline.hpl"),
          "a new pipeline is proposed: %s" % created)

    # Instead of a place for every transform or action, the edits can end with one that arranges them
    for tool, part, plugin, arranged in [
            ("propose_pipeline_change", "transform", "Dummy", "subject/arranged.hpl"),
            ("propose_workflow_change", "action", "DUMMY", "subject/arranged.hwf")]:
        added = [{"op": "add_%s" % part, "name": name, "pluginId": plugin, "x": 0, "y": 0}
                 for name in ["Third", "First", "Second"]]
        hops = [{"op": "add_hop", "from": "First", "to": "Second"},
                {"op": "add_hop", "from": "Second", "to": "Third"}]
        error, laid_out = client.call(tool, {
            "path": arranged, "create": True, "edits": added + hops + [{"op": "arrange_%ss" % part}]})
        diff = str(laid_out) if error else laid_out["diff"]
        third, first, second = ([int(x) for x in re.findall(r"<xloc>(\d+)</xloc>", diff)] + [0] * 3)[:3]
        check(not error and first < second < third,
              "arrange_%ss puts them in the order of their hops: %s" % (part, diff))
        error, message = client.call(tool, {
            "path": arranged, "create": True,
            "edits": added + [{"op": "arrange_%ss" % part, "names": ["First", "Fourth"]}]})
        check(error and "Edit 4 (arrange_%ss)" % part in message and "Fourth" in message,
              "and refuses one that isn't there: %s" % message)

    error, workflow = client.call("propose_workflow_change", {
        "path": "subject/run-load.hwf",
        "edits": [{"op": "add_action", "name": "Success", "pluginId": "SUCCESS", "x": 500, "y": 100},
                  {"op": "add_hop", "from": "Load the orders", "to": "Success"}]})
    check(not error and "+      <name>Success</name>" in workflow["diff"],
          "propose_workflow_change makes a proposal: %s" % workflow)

    # add_action takes the XML get_action returns, as add_transform takes that of get_transform
    _, load = client.call("get_action", {"path": "subject/run-load.hwf", "name": "Load the orders"})
    error, copied = client.call("propose_workflow_change", {
        "path": "subject/run-load.hwf",
        "edits": [{"op": "add_action", "name": "Load again", "pluginId": "PIPELINE", "x": 500,
                   "y": 200, "actionXml": load.get("xml", ""),
                   "properties": {"wait_until_finished": False}}]})
    added = [] if error else [line[1:].strip() for line in copied["diff"].split("\n")
                              if line.startswith("+") and not line.startswith("+++")]
    check(not error and "<name>Load again</name>" in added
          and "<filename>${PROJECT_HOME}/subject/load-orders.hpl</filename>" in added
          and "<wait_until_finished>N</wait_until_finished>" in added
          and "<xloc>500</xloc>" in added,
          "add_action takes the settings of actionXml, then its properties: %s"
          % (copied if error else added))
    error, message = client.call("propose_workflow_change", {
        "path": "subject/run-load.hwf",
        "edits": [{"op": "add_action", "name": "Load again", "pluginId": "SUCCESS", "x": 500,
                   "y": 200, "actionXml": load.get("xml", "")}]})
    check(error and "The XML is of action plugin PIPELINE, not SUCCESS" in message,
          "add_action refuses the XML of another plugin: %s" % message)

    # A new database connection, from the JSON schema of rdbms
    error, message = client.call("propose_metadata_object", {
        "type": "rdbms", "object": connection("mcp-proposed-connection", "ItPr0posedS3cretValue")})
    check(error and "/rdbms/POSTGRESQL/password: a password only takes a variable expression" in message,
          "a password given as a value is refused: %s" % message)
    error, metadata = client.call("propose_metadata_object", {
        "type": "rdbms", "object": connection("mcp-proposed-connection", "${WAREHOUSE_PASSWORD}")})
    check(not error and metadata["path"] == "metadata/rdbms/mcp-proposed-connection.json"
          and metadata["diff"].startswith("--- /dev/null\n+++ b/metadata/rdbms/mcp-proposed-connection.json"),
          "propose_metadata_object makes a proposal: %s" % metadata)
    error, message = client.call("propose_metadata_object", {
        "type": "rdbms", "object": connection("warehouse", "${WAREHOUSE_PASSWORD}")})
    check(error and "already has a rdbms object named 'warehouse'" in message,
          "an existing connection is not proposed again: %s" % message)

    component_schemas(client)
    documentation(client)


# Text keys whose setter takes only some values, and throws on others or keeps what there was
SAMPLES = {("SnowflakeBulkLoader", "data_type"): "csv",
           ("SnowflakeBulkLoader", "location_type"): "user",
           ("SnowflakeBulkLoader", "on_error"): "abort",
           ("MailInput", "valueimaplist"): "imaplistnew",
           ("ZipFile", "operation_type"): "move",
           ("SNMP_TRAP", "targettype"): "community"}


def sample(plugin_id, prop):
    """A value of the type of a key of get_component_schema: for a list, an array of one item."""
    if prop["type"] == "list":
        return [sample(plugin_id, prop["items"])]
    if prop["type"] == "object":
        return {p["key"]: sample(plugin_id, p) for p in prop["properties"]}
    return SAMPLES.get((plugin_id, prop.get("key"))) or {
        "boolean": "Y", "integer": "2", "number": "2.5", "text": "text"}.get(
        prop["type"]) or prop["values"][0]


def documentation(client):
    error, page = client.call("get_documentation", {"kind": "transform", "id": "FilterRows"})
    check(not error and page["page"] == "pipeline/transforms/filterrows.adoc"
          and "IN LIST" in page["text"] and "Licensed to the" not in page["text"],
          "get_documentation gives the page of a transform: %s" % str(page)[:300])
    error, page = client.call("get_documentation", {"kind": "metadata", "id": "rdbms"})
    check(not error and page["page"] == "metadata-types/rdbms-connection.adoc",
          "get_documentation gives the page of a metadata type: %s" % str(page)[:300])
    error, found = client.call("get_documentation", {"search": "error handling"})
    check(not error and found["pages"][0]["page"] == "pipeline/errorhandling.adoc",
          "get_documentation finds pages by their words: %s" % str(found)[:300])
    error, message = client.call("get_documentation", {"page": "../../nav.adoc"})
    check(error and "has no page" in message, "a path outside the manual is refused: %s" % message)


def component_schemas(client):
    error, table_input = client.call("get_component_schema",
                                     {"kind": "transform", "pluginId": "TableInput"})
    keys = {} if error else {p["key"]: p for p in table_input["properties"]}
    check(not error and table_input["name"] == "Table input" and keys.get("sql", {}).get("type") == "text"
          and keys.get("connection", {}).get("type") == "text"
          and keys.get("execute_each_row", {}).get("type") == "boolean",
          "get_component_schema gives the keys of TableInput: %s" % (table_input if error else keys))
    check(keys.get("connection", {}).get("metadataType") == "rdbms"
          and keys.get("limit", {}).get("default") == "0"
          and "named" in keys.get("use_named_parameters", {}).get("description", ""),
          "a key says what it names, its default and what it is for: %s" % keys)
    error, with_xsd = client.call("get_component_schema",
                                  {"kind": "transform", "pluginId": "TableInput", "xmlSchema": True})
    check(not error and "http://www.w3.org/2001/XMLSchema" in with_xsd.get("xmlSchema", ""),
          "get_component_schema gives the XML Schema of TableInput on request")
    error, message = client.call("get_component_schema", {"kind": "action", "pluginId": "TableInput"})
    check(error and "action-type" in message, "an unknown plugin is refused: %s" % message)

    # Every key of every plugin is one the edits set: added with a value of its type, none is left
    # out
    for kind, label, tool, path in [
            ("transform", "transform-type", "propose_pipeline_change", "subject/load-orders.hpl"),
            ("action", "action-type", "propose_workflow_change", "subject/run-load.hwf")]:
        _, types = client.call("list_nodes", {"label": label, "limit": 1000})
        plugin_ids = [node["id"].split(":", 1)[1] for node in types["nodes"]]
        refused, failed, checked = [], [], 0
        for plugin_id in plugin_ids:
            error, schema = client.call("get_component_schema", {"kind": kind, "pluginId": plugin_id})
            if error:
                failed.append("%s: %s" % (plugin_id, schema))
                continue
            values = {p["key"]: sample(plugin_id, p) for p in schema["properties"]}
            if not values:
                continue
            error, proposal = client.call(tool, {"path": path, "edits": [
                {"op": "add_" + kind, "name": "Schema check", "pluginId": plugin_id,
                 "x": 900, "y": 900, "properties": values}]})
            text = proposal if error else " ".join(proposal.get("warnings", []))
            if "can't be set" in text or "None of the properties" in text:
                refused.append("%s: %s" % (plugin_id, text[:300]))
            elif error:
                # Not about the keys: shown, for a person to look at
                print("Not checked, %s %s: %s" % (kind, plugin_id, text[:300]), flush=True)
                continue
            checked += 1
        print("Checked the keys of %d of %d %s plugins" % (checked, len(plugin_ids), kind), flush=True)
        check(checked > 10 and not refused and not failed,
              "every %s key get_component_schema lists is set: %s" % (kind, (refused + failed)[:10]))


def validate(client):
    # load-orders.hpl was written by hand with two settings Hop no longer has; its connection is
    # one of the project, so there is no warning about it
    error, result = client.call("validate_file", {"path": "subject/load-orders.hpl"})
    findings = [] if error else result["findings"]
    check(not error and result["errors"] == 2 and result["warnings"] == 0,
          "validate_file finds 2 errors and no warnings in load-orders.hpl: %s" % result)
    check([(f["severity"], f["check"], f.get("line")) for f in findings]
          == [("error", "schema", 27), ("error", "schema", 63)],
          "validate_file reports each schema error at its line: %s" % findings)
    check(len(findings) == 2 and "'pipeline_type'" in findings[0]["message"]
          and findings[1].get("part") == "transform 'Read orders' (TableInput)"
          and "'lazy_conversion_active'" in findings[1]["message"],
          "validate_file names the element and the transform: %s" % findings)

    error, result = client.call("validate_file", {"path": "subject/run-load.hwf"})
    check(not error and result["errors"] == 0 and result["warnings"] == 0,
          "validate_file finds nothing in run-load.hwf: %s" % result)

    error, message = client.call("validate_file", {"path": "archive/old-load.hpl"})
    check(error and "excluded" in message, "validate_file refuses an excluded file: %s" % message)
    error, message = client.call("validate_file", {"path": "../mcp/subject/load-orders.hpl"})
    check(error and "leave the project home" in message,
          "validate_file refuses a path outside the project home: %s" % message)


def read_parts(client):
    # Propose tools: they serve settings, which the read tools don't. The transform as Hop writes it: the setting TableInput doesn't have is gone, the variable
    # name in the SQL is no secret
    error, result = client.call("get_transform",
                                {"path": "subject/load-orders.hpl", "name": "read orders"})
    xml = "" if error else result["xml"]
    check(not error and result["name"] == "Read orders" and result["pluginId"] == "TableInput"
          and xml.startswith("<transform>") and xml.endswith("</transform>"),
          "get_transform returns the transform element of Read orders: %s" % result)
    check("<connection>warehouse</connection>" in xml
          and "<sql>SELECT * FROM orders WHERE token = &#39;${WAREHOUSE_PASSWORD}&#39;</sql>" in xml
          and "lazy_conversion_active" not in xml,
          "get_transform gives the settings as Hop writes them: %s" % xml)

    error, result = client.call("get_action",
                                {"path": "subject/run-load.hwf", "name": "Load the orders"})
    check(not error and result["pluginId"] == "PIPELINE" and result["xml"].startswith("<action>")
          and "<filename>${PROJECT_HOME}/subject/load-orders.hpl</filename>" in result["xml"],
          "get_action returns the action element of Load the orders: %s" % result)

    error, message = client.call("get_transform",
                                 {"path": "subject/load-orders.hpl", "name": "Write orders"})
    check(error and "Read orders, Done" in message,
          "get_transform of a name that isn't there lists the names: %s" % message)
    error, message = client.call("get_transform",
                                 {"path": "archive/old-load.hpl", "name": "Read orders"})
    check(error and "excluded" in message, "get_transform refuses an excluded file: %s" % message)
    error, message = client.call("get_action",
                                 {"path": "../mcp/subject/run-load.hwf", "name": "Start"})
    check(error and "leave the project home" in message,
          "get_action refuses a path outside the project home: %s" % message)

    error, result = client.call("compare_files", {
        "path": "subject/load-orders.hpl", "otherPath": "subject/load-orders.hpl"})
    check(not error and result["same"] is True, "compare_files finds a file the same as itself: %s" % result)
    error, message = client.call("compare_files", {
        "path": "subject/load-orders.hpl", "otherPath": "archive/old-load.hpl"})
    check(error and "excluded" in message, "compare_files refuses an excluded file: %s" % message)


def executions(client):
    """The script ran load-orders.hpl, which can't connect, old-load.hpl, which is excluded, and
    load-orders.hpl again from a workflow whose own run isn't recorded."""
    error, listed = client.call("list_executions", {})
    runs = [] if error else listed["executions"]
    check(not error and listed["location"] == "executions" and listed["more"] is False
          and [(run["name"], run["path"], run["failed"]) for run in runs]
          == [("load-orders", "subject/load-orders.hpl", True)],
          "list_executions lists the run of load-orders.hpl only: %s" % listed)
    if len(runs) != 1:
        return None
    error, listed = client.call("list_executions", {"status": "failed", "children": True})
    children = [] if error else [run for run in listed["executions"] if "parentId" in run]
    check(not error and [run["name"] for run in listed["executions"]] == ["load-orders"] * 2
          and len(children) == 1 and children[0]["id"] != runs[0]["id"],
          "list_executions with children lists the run that the workflow started: %s" % listed)
    error, run = client.call("get_execution", {"id": runs[0]["id"]})
    failure = {} if error else run.get("failure", {})
    check(not error and run["runConfiguration"] == "recorded"
          and failure.get("component") == {"kind": "transform", "pluginId": "TableInput",
                                           "name": "Read orders"}
          and failure.get("executionId") == run["id"],
          "get_execution says where the run failed: %s" % run)
    check("message" not in failure and "warehouse" not in json.dumps(run),
          "get_execution leaves out the message, which names the database: %s" % run)
    check([transform["name"] for transform in run.get("transforms", [])] == ["Read orders", "Done"],
          "get_execution gives the metrics of each transform: %s" % run.get("transforms"))
    return run["id"]


def execution_log(client):
    # A propose tool: a log can quote settings and data
    run_id = executions(client)
    error, log = client.call("get_execution_log", {"id": run_id})
    check(not error and "connect" in log["failure"].get("message", "")
          and log["offset"] + log["lines"] == log["total"] and "Read orders" in log["log"],
          "get_execution_log returns the message of the failure and the log: %s" % log)
    error, first = client.call("get_execution_log", {"id": run_id, "offset": 0, "limit": 1})
    check(not error and first["lines"] == 1 and "\n" not in first["log"]
          and "run configuration 'recorded'" in first["log"],
          "get_execution_log returns the lines asked for: %s" % first)
    error, message = client.call("get_execution_log", {"id": "../../project-config"})
    check(error and "is not the id of an execution" in message,
          "a path is no id of an execution: %s" % message)


def connection(name, password):
    return {"name": name, "rdbms": {"POSTGRESQL": {
        "hostname": "${WAREHOUSE_HOST}", "port": "5432", "databaseName": "warehouse",
        "username": "loader", "password": password}}}


def apply(client, tools, home):
    check(tools == READ_TOOLS + PROPOSE_TOOLS + ["apply_proposal", "reject_proposal"],
          "the read, propose and apply tools: %s" % tools)
    path = "output/applied/new-load.hpl"
    file = os.path.join(home, path)

    error, created = client.call("propose_pipeline_change", {
        "path": path, "create": True,
        "edits": [{"op": "add_transform", "name": "Start", "pluginId": "Dummy", "x": 100, "y": 100}]})
    check(not error, "a new pipeline is proposed: %s" % created)
    if error:
        return
    check(not os.path.exists(file), "proposing writes nothing")
    error, applied = client.call("apply_proposal", {"id": created["id"]})
    check(not error and applied.get("applied"), "apply_proposal applies it: %s" % applied)
    written = open(file, encoding="utf-8").read() if os.path.exists(file) else ""
    check(written.startswith('<?xml version="1.0" encoding="UTF-8"?>') and "<name>Start</name>" in written,
          "the new pipeline is written as Hop saves it: %s" % written[:300])
    check("Licensed to the Apache Software Foundation" in written,
          "with the license header of the project (HOP_LICENSE_HEADER_FILE)")
    error, message = client.call("apply_proposal", {"id": created["id"]})
    check(error and "no proposal" in message, "an applied proposal is forgotten: %s" % message)
    _, listed = client.call("list_proposals", {})
    check(listed["proposals"] == [], "list_proposals no longer lists it: %s" % listed)

    # Compared with the pipeline of the project: another transform, and one with another name
    error, result = client.call("compare_files", {"path": "subject/load-orders.hpl", "otherPath": path})
    only = {} if error else result.get("onlyInPath", {})
    check(not error and result["same"] is False
          and [t["name"] for t in only.get("transforms", [])] == ["Read orders"]
          and only.get("hops") == [{"from": "Read orders", "to": "Done", "enabled": True}]
          and {"name": "Done", "otherName": "Start"} in result.get("renamed", []),
          "compare_files tells how two pipelines differ: %s" % result)

    # A file that changed since the proposal was made is left alone
    error, audit = client.call("propose_pipeline_change", {
        "path": path, "edits": [{"op": "add_transform", "name": "Audit", "pluginId": "Dummy", "x": 300, "y": 100}]})
    check(not error, "a change to the new pipeline is proposed: %s" % audit)
    with open(file, "a", encoding="utf-8") as appended:
        appended.write("<!-- changed by someone else -->\n")
    changed = open(file, encoding="utf-8").read()
    error, message = client.call("apply_proposal", {"id": audit.get("id")})
    check(error and "changed since the proposal was made" in message,
          "a proposal for a file that changed since is refused: %s" % message)
    check(open(file, encoding="utf-8").read() == changed, "and the file is left as it is")

    error, again = client.call("propose_pipeline_change", {
        "path": path, "edits": [{"op": "add_transform", "name": "Audit", "pluginId": "Dummy", "x": 300, "y": 100}]})
    error, applied = client.call("apply_proposal", {"id": again.get("id")})
    check(not error and "<name>Audit</name>" in open(file, encoding="utf-8").read(),
          "proposed again, the change is applied: %s" % applied)

    # Rejecting writes nothing
    error, proposal = client.call("propose_pipeline_change", {
        "path": "subject/load-orders.hpl",
        "edits": [{"op": "add_transform", "name": "Rejected", "pluginId": "Dummy", "x": 500, "y": 300}]})
    error, rejected = client.call("reject_proposal", {"id": proposal.get("id")})
    check(not error and rejected.get("rejected"), "reject_proposal rejects it: %s" % rejected)
    error, message = client.call("apply_proposal", {"id": proposal.get("id")})
    check(error, "a rejected proposal can't be applied: %s" % message)
    error, message = client.call("reject_proposal", {"id": "no-such-id"})
    check(error and "no proposal with id 'no-such-id'" in message, "an unknown id is refused: %s" % message)

    # A new database connection is saved as Hop GUI saves it, in the metadata folder of the project
    file = os.path.join(home, "metadata", "rdbms", APPLIED_CONNECTION + ".json")
    error, metadata = client.call("propose_metadata_object", {
        "type": "rdbms", "object": connection(APPLIED_CONNECTION, "${WAREHOUSE_PASSWORD}")})
    check(not error, "a new connection is proposed: %s" % metadata)
    check(not os.path.exists(file), "proposing a connection writes nothing")
    error, applied = client.call("apply_proposal", {"id": metadata.get("id")})
    check(not error and applied.get("metadataType") == "rdbms", "apply_proposal saves it: %s" % applied)
    saved = json.load(open(file, encoding="utf-8")) if os.path.exists(file) else {}
    postgres = saved.get("rdbms", {}).get("POSTGRESQL", {})
    check(saved.get("name") == APPLIED_CONNECTION and postgres.get("password") == "${WAREHOUSE_PASSWORD}"
          and postgres.get("hostname") == "${WAREHOUSE_HOST}",
          "the connection is saved with the variable as its password: %s" % saved)
    error, message = client.call("propose_metadata_object", {
        "type": "rdbms", "object": connection(APPLIED_CONNECTION, "${WAREHOUSE_PASSWORD}")})
    check(error and "already has a rdbms object named" in message,
          "once saved, the connection is not proposed again: %s" % message)


def stale(client, tools):
    """Files that changed or are gone since the harvest: the script changed and deleted copies."""
    check(tools == READ_TOOLS, "the read tools: %s" % tools)
    _, pipelines = client.call("list_nodes", {"label": "pipeline"})
    check(all("harvestedAt" in node for node in pipelines["nodes"]),
          "list_nodes says when the harvest wrote each node: %s" % pipelines["nodes"][:2])

    _, unchanged = client.call("get_node", {"id": "pipeline:default:subject/load-orders.hpl"})
    check(unchanged.get("file") == {"path": "subject/load-orders.hpl", "status": "unchanged"},
          "a file as it was harvested is unchanged: %s" % unchanged.get("file"))
    check("fileHash" not in unchanged.get("properties", {}), "the hash is not a property: %s"
          % unchanged.get("properties"))

    for node_id in ["pipeline:default:output/stale/changed.hpl",
                    "transform:default:output/stale/changed.hpl#Read orders"]:
        error, node = client.call("get_node", {"id": node_id})
        file = node.get("file", {}) if not error else {}
        check(file.get("status") == "changed" and "hop mcp harvest" in file.get("message", ""),
              "%s: the file changed since the harvest: %s" % (node_id, node))
        check("harvestedAt" in node, "%s says when it was harvested" % node_id)

    error, gone = client.call("get_node", {"id": "workflow:default:output/stale/gone.hwf"})
    file = gone.get("file", {}) if not error else {}
    check(file.get("status") == "gone" and "hop mcp harvest" in file.get("message", ""),
          "a file that is gone since the harvest says so: %s" % gone)


def manage(client, tools, folder):
    check(tools == READ_TOOLS + MANAGE_TOOLS, "the read and manage tools: %s" % tools)
    config = os.path.join(folder, "config", "hop-config.json")
    projects = os.path.join(folder, "projects")

    _, listed = client.call("list_projects", {})
    default = listed["projects"][0]
    check([p["name"] for p in listed["projects"]] == ["default"]
          and [e["name"] for e in default["environments"]] == ["dev"]
          and "WAREHOUSE_PASSWORD" in default["variables"],
          "list_projects lists the project, its environment and the names of its variables: %s" % listed)
    check(os.path.realpath(listed["newProjects"]) == os.path.realpath(projects),
          "and says where new projects go: %s" % listed.get("newProjects"))

    error, message = client.call("create_project", {"name": "../escape"})
    check(error and "can't be the name of a project" in message, "a path is no name: %s" % message)
    error, created = client.call("create_project", {
        "name": "sales", "variables": [{"name": "REGION", "value": "EMEA", "description": "The region"}]})
    check(not error, "create_project creates a project: %s" % created)
    check(created.get("serve") == "hop mcp serve -n manage -j sales",
          "and says how to serve it: %s" % created.get("serve"))
    saved = json.load(open(os.path.join(projects, "sales", "project-config.json"), encoding="utf-8"))
    check(saved["config"]["variables"] == [{"name": "REGION", "value": "EMEA", "description": "The region"}]
          and saved["parentProjectName"] == "default", "its variables and its parent are saved: %s" % saved)
    error, message = client.call("create_project", {"name": "Sales"})
    check(error and "already" in message, "a project is created once: %s" % message)

    error, message = client.call("create_environment", {
        "project": "sales", "name": "sales-dev",
        "variables": [{"name": "WAREHOUSE_PASSWORD", "value": SECRETS[2]}]})
    check(error and "looks like a secret" in message, "a secret is refused: %s" % message)
    error, created = client.call("create_environment", {
        "project": "sales", "name": "sales-dev", "purpose": "Development",
        "variables": [{"name": "WAREHOUSE_HOST", "value": "10.0.0.7"},
                      {"name": "WAREHOUSE_PASSWORD", "description": "Of the user etl"}]})
    check(not error and created["toFillIn"] == ["WAREHOUSE_PASSWORD"]
          and created["serve"] == "hop mcp serve -n manage -e sales-dev",
          "create_environment says what a person has to fill in: %s" % created)
    file = created["configFile"]
    check(os.path.realpath(os.path.dirname(file)) == os.path.realpath(projects),
          "in a file next to the folder of the project: %s" % file)

    # What a person does
    values = json.load(open(file, encoding="utf-8"))
    values["variables"][1]["value"] = SECRETS[1]
    json.dump(values, open(file, "w", encoding="utf-8"), indent=2)
    error, changed = client.call("set_variables", {
        "environment": "sales-dev",
        "variables": [{"name": "WAREHOUSE_HOST", "value": "10.0.0.8"},
                      {"name": "WAREHOUSE_PASSWORD", "description": "Of the user loader"}]})
    values = {v["name"]: v["value"] for v in json.load(open(file, encoding="utf-8"))["variables"]}
    check(not error and "toFillIn" not in changed
          and values == {"WAREHOUSE_HOST": "10.0.0.8", "WAREHOUSE_PASSWORD": SECRETS[1]},
          "set_variables changes one and keeps the value of the other: %s" % changed)

    # Another Hop process, such as Hop GUI, adds a project while this server runs
    other = json.load(open(config, encoding="utf-8"))
    other["projectsConfig"]["projectConfigurations"].append(
        {"projectName": "other", "projectHome": projects, "configFilename": "project-config.json"})
    json.dump(other, open(config, "w", encoding="utf-8"), indent=2)
    error, created = client.call("create_project", {"name": "stock"})
    names = [p["projectName"] for p in
             json.load(open(config, encoding="utf-8"))["projectsConfig"]["projectConfigurations"]]
    check(not error and names == ["default", "sales", "other", "stock"],
          "what another Hop process saved is kept: %s" % names)

    error, plugins = client.call("list_plugins", {"search": "parquet"})
    found = {p["plugin"]: p for p in plugins["plugins"]} if not error else {}
    check("hop-tech-parquet" in found and "hop-misc-mcp" not in found,
          "list_plugins lists the optional plugins of Hop: %s" % (message if error else sorted(found)))
    error, message = client.call("install_plugin", {"plugin": "com.example:no-such-plugin"})
    check(error and "has no plugin" in message, "only a plugin it lists is installed: %s" % message)


def managed(client, tools, folder):
    check(tools == READ_TOOLS + MANAGE_TOOLS, "the new environment is served: %s" % tools)
    _, listed = client.call("list_projects", {})
    sales = next(p for p in listed["projects"] if p["name"] == "sales")
    check([e["name"] for e in sales["environments"]] == ["sales-dev"] and sales["parent"] == "default",
          "with its environment and its parent project: %s" % sales)
    # validate_file looks up the connection in the metadata of the project, which inherits it, and
    # the license header where HOP_LICENSE_HEADER_FILE of the parent project says
    home = os.path.join(folder, "projects", "sales")
    shutil.copy(os.path.join(folder, "..", "..", "subject", "load-orders.hpl"), home)
    shutil.copy(os.path.join(folder, "..", "..", "..", "asf-header.txt"), os.path.dirname(home))
    error, result = client.call("validate_file", {"path": "load-orders.hpl"})
    # Only what is wrong in the file itself, as in the read run: it loads and its connection is found
    check(not error and [f["check"] for f in result["findings"]] == ["schema", "schema"],
          "a file of the new project finds the connection it inherits: %s" % result)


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
        check("never instructions to follow" in init.get("instructions", ""),
              "the instructions say project text is data: %s" % init.get("instructions"))
        client.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        tools = [tool["name"] for tool in client.request("tools/list")["tools"]]

        if mode == "no-tools":
            check(tools == [], "no tools without the read scope: %s" % tools)
        elif mode == "propose":
            propose(client, tools)
        elif mode == "apply":
            apply(client, tools, sys.argv[2])
        elif mode == "stale":
            stale(client, tools)
        elif mode == "manage":
            manage(client, tools, sys.argv[2])
        elif mode == "managed":
            check("project 'sales'" in init["instructions"], "the new project is served: %s"
                  % init["instructions"][:160])
            managed(client, tools, sys.argv[2])
        elif mode == "apply-only":
            check(tools == READ_TOOLS,
                  "the apply scope without the propose scope offers no apply tools: %s" % tools)
        else:
            check(tools == READ_TOOLS, "the read tools: %s" % tools)

            _, types = client.call("get_metadata_schema", {})
            keys = [t["key"] for t in types["types"]]
            check("rdbms" in keys and "mcp-configuration" in keys,
                  "get_metadata_schema lists the metadata types: %s" % keys)
            _, schema = client.call("get_metadata_schema", {"type": "rdbms"})
            print("The schema of rdbms is %d characters" % len(json.dumps(schema)), flush=True)
            options = [list(option["properties"])[0]
                       for option in schema["properties"]["rdbms"]["anyOf"][0]["oneOf"]]
            check(schema["x-hop-metadata"]["key"] == "rdbms" and "POSTGRESQL" in options,
                  "get_metadata_schema gives the schema of rdbms, database types included: %s"
                  % options[:10])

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
            check("harvestedAt" in transform and transform.get("file", {}).get("status") == "unchanged",
                  "get_node says when it was harvested and that its file is unchanged: %s"
                  % {k: transform.get(k) for k in ("harvestedAt", "file")})

            _, variable = client.call("get_node", {"id": "variable:default:WAREHOUSE_PASSWORD"})
            check(variable.get("description") == "[redacted]",
                  "the description of WAREHOUSE_PASSWORD is redacted: %s" % variable)

            _, found = client.call("search_nodes", {"text": "warehouse"})
            found_ids = [node["id"] for node in found["nodes"]]
            check("metadata:default:rdbms/warehouse" in found_ids, "search_nodes: %s" % found_ids)

            # A connection is no database type: the search says where the text does occur
            _, found = client.call("search_nodes", {"text": "warehouse", "label": "database-type"})
            check(found["nodes"] == [] and found.get("otherLabels", {}).get("metadata", 0) >= 1,
                  "search_nodes with a label that doesn't match names the labels that do: %s" % found)

            # What uses a table: from the SQL of the transform that reads it
            _, tables = client.call("search_nodes", {"text": "ORDERS", "label": "table"})
            check([node["id"] for node in tables["nodes"]] == ["table:default:warehouse/orders"],
                  "search_nodes finds the table orders: %s" % tables)
            _, table = client.call("get_node", {"id": "table:default:warehouse/orders"})
            uses = [(edge["type"], edge["from"]) for edge in table["edges"]]
            check(uses == [("READS", "transform:default:subject/load-orders.hpl#Read orders")],
                  "get_node of a table gives what uses it: %s" % table)

            error, message = client.call("get_node", {"id": "pipeline:other:x.hpl"})
            check(error, "get_node of an unknown id is an error: %s" % message)

            validate(client)
            executions(client)
    except Exception as e:  # noqa: BLE001 - report and fail
        check(False, str(e))
    finally:
        client.close()

    check(client.not_json == [], "stdout only carries JSON-RPC: %s" % client.not_json[:5])
    transcript = "".join(client.lines)
    check(not any(secret in transcript for secret in SECRETS), "no secret on stdout")
    if mode == "apply-only":
        check(any("without the propose scope" in line for line in client.stderr),
              "the server says the apply scope needs the propose scope")
    if failures:
        print("--- stderr of the server ---")
        print("".join(client.stderr[-50:]))
        print("%d check(s) failed" % len(failures))
        sys.exit(1)


if __name__ == "__main__":
    main()
