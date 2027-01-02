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
# A minimal MCP client over Streamable HTTP for main-0003-mcp-serve-http, with its own
# authorization server: it makes an RSA key, publishes it as a JWKS on 127.0.0.1:18687, signs
# access tokens with it, starts the command given after -- and talks to it on 127.0.0.1:18686.
#
#   mcp-http-client.py -- hop mcp serve -n http -j default
#
# Only the Python standard library is used. Prints OK and FAIL lines, exits 1 when anything failed.

import base64
import hashlib
import http.server
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

TIMEOUT = 120
ISSUER = "http://127.0.0.1:18687"
MCP_URL = "http://127.0.0.1:18686/mcp"
METADATA_URL = "http://127.0.0.1:18686/.well-known/oauth-protected-resource/mcp"
SECRETS = ["ItSup3rS3cretPassword", "ItVar1ableS3cretValue"]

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


# --- RSA, RS256 and JWKS with the standard library only: these keys exist for this test alone ---

def is_probable_prime(n, rounds=40):
    if n < 2:
        return False
    for p in (2, 3, 5, 7, 11, 13, 17, 19, 23, 29, 31, 37):
        if n % p == 0:
            return n == p
    d, r = n - 1, 0
    while d % 2 == 0:
        d, r = d // 2, r + 1
    for _ in range(rounds):
        x = pow(secrets.randbelow(n - 3) + 2, d, n)
        if x in (1, n - 1):
            continue
        for _ in range(r - 1):
            x = pow(x, 2, n)
            if x == n - 1:
                break
        else:
            return False
    return True


def prime(bits):
    while True:
        candidate = secrets.randbits(bits) | (1 << (bits - 1)) | (1 << (bits - 2)) | 1
        if is_probable_prime(candidate):
            return candidate


class RsaKey:
    def __init__(self, kid):
        self.kid = kid
        self.e = 65537
        while True:
            p, q = prime(1024), prime(1024)
            phi = (p - 1) * (q - 1)
            if p != q and phi % self.e != 0:
                break
        self.n = p * q
        self.d = pow(self.e, -1, phi)

    def jwk(self):
        return {"kty": "RSA", "use": "sig", "alg": "RS256", "kid": self.kid,
                "n": b64(to_bytes(self.n)), "e": b64(to_bytes(self.e))}

    def sign(self, data):
        k = (self.n.bit_length() + 7) // 8
        digest_info = bytes.fromhex("3031300d060960864801650304020105000420") + hashlib.sha256(data).digest()
        em = b"\x00\x01" + b"\xff" * (k - len(digest_info) - 3) + b"\x00" + digest_info
        return pow(int.from_bytes(em, "big"), self.d, self.n).to_bytes(k, "big")


def to_bytes(number):
    return number.to_bytes((number.bit_length() + 7) // 8, "big")


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def token(key, scope="hop.read", **changes):
    now = int(time.time())
    claims = {"iss": ISSUER, "aud": MCP_URL, "sub": "integration-test", "iat": now, "exp": now + 300,
              "scope": scope}
    claims.update(changes)
    # A claim given as None is left out
    claims = {name: value for name, value in claims.items() if value is not None}
    header = {"alg": "RS256", "typ": "at+jwt", "kid": key.kid}
    signing_input = (b64(json.dumps(header).encode()) + "." + b64(json.dumps(claims).encode())).encode()
    return signing_input.decode() + "." + b64(key.sign(signing_input))


def serve_jwks(key):
    body = json.dumps({"keys": [key.jwk()]}).encode()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if self.path == "/jwks" else 404)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            if self.path == "/jwks":
                self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 18687), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# --- MCP over HTTP ---

def send(method, params=None, bearer=None, origin=None, request_id=1):
    body = json.dumps({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params or {}})
    request = urllib.request.Request(MCP_URL, data=body.encode(), method="POST", headers={
        "Content-Type": "application/json", "Accept": "application/json, text/event-stream"})
    if bearer:
        request.add_header("Authorization", "Bearer " + bearer)
    if origin:
        request.add_header("Origin", origin)
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return response.status, response.headers, response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read().decode(errors="replace")


def result(status, body, what):
    if status != 200:
        raise RuntimeError("%s: HTTP %s %s" % (what, status, body[:300]))
    message = json.loads(body)
    if "error" in message:
        raise RuntimeError("%s failed: %s" % (what, json.dumps(message["error"])))
    return message["result"]


def wait_for_server(process):
    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        if process.poll() is not None:
            return False
        try:
            with urllib.request.urlopen(METADATA_URL, timeout=5) as response:
                return response.status == 200
        except (urllib.error.URLError, ConnectionError):
            time.sleep(1)
    return False


def main():
    command = sys.argv[sys.argv.index("--") + 1:]
    # The project home, where the apply checks look for what was written
    home = sys.argv[1] if sys.argv[1] != "--" else None
    key, other_key = RsaKey("it"), RsaKey("it")
    jwks = serve_jwks(key)
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                               encoding="utf-8")
    output = []
    threading.Thread(target=lambda: output.extend(process.stdout), daemon=True).start()
    transcript = []
    created = {}
    left_running = {}
    try:
        check(wait_for_server(process), "hop mcp serve listens on 127.0.0.1:18686")

        with urllib.request.urlopen(METADATA_URL, timeout=TIMEOUT) as response:
            metadata = json.loads(response.read())
        check(metadata.get("resource") == MCP_URL and metadata.get("authorization_servers") == [ISSUER]
              and metadata.get("scopes_supported") == ["hop.read", "hop.propose", "hop.apply", "hop.run"],
              "the protected resource metadata names the resource, issuer and scopes: %s" % metadata)

        init = {"protocolVersion": "2025-06-18", "capabilities": {},
                "clientInfo": {"name": "main-0003-mcp-serve-http", "version": "1"}}

        status, headers, _ = send("initialize", init)
        challenge = headers.get("WWW-Authenticate", "")
        check(status == 401 and 'resource_metadata="%s"' % METADATA_URL in challenge
              and 'scope="hop.read hop.propose hop.apply hop.run"' in challenge,
              "without a token: 401 with a challenge that points at the metadata (%s, %s)" % (status, challenge))

        for what, bad in [("signed with another key", token(other_key)),
                          ("expired", token(key, exp=int(time.time()) - 3600)),
                          ("from another issuer", token(key, iss="http://127.0.0.1:1")),
                          ("for another audience", token(key, aud="http://elsewhere/mcp"))]:
            status, headers, _ = send("initialize", init, bearer=bad)
            check(status == 401 and 'error="invalid_token"' in headers.get("WWW-Authenticate", ""),
                  "a token %s is refused: %s" % (what, status))

        status, headers, _ = send("initialize", init, bearer=token(key, scope="openid profile"))
        check(status == 403 and 'error="insufficient_scope"' in headers.get("WWW-Authenticate", ""),
              "a token without any scope of Hop is forbidden: %s" % status)

        reader = token(key, scope="openid hop.read")
        status, _, _ = send("initialize", init, bearer=reader, origin="https://evil.example.com")
        check(status == 403, "a request from a web page is refused: %s" % status)

        status, _, body = send("initialize", init, bearer=reader)
        transcript.append(body)
        check(result(status, body, "initialize")["serverInfo"]["name"] == "apache-hop",
              "initialize answers as apache-hop")

        status, _, body = send("tools/list", bearer=reader, request_id=2)
        tools = [tool["name"] for tool in result(status, body, "tools/list")["tools"]]
        check(tools == ["list_nodes", "get_node", "search_nodes", "get_component_schema",
                        "get_documentation", "get_metadata_schema",
                        "validate_file", "list_executions", "get_execution"],
              "a token with hop.read only gets the read tools: %s" % tools)

        def call(tool, arguments):
            status, _, body = send("tools/call", {"name": tool, "arguments": arguments}, bearer=reader,
                                   request_id=3)
            transcript.append(body)
            answer = result(status, body, tool)
            return payload(answer)

        pipelines = call("list_nodes", {"label": "pipeline"})
        ids = [node["id"] for node in pipelines["nodes"]]
        check("pipeline:default:subject/load-orders.hpl" in ids, "list_nodes pipeline: %s" % ids)

        schema = call("get_metadata_schema", {"type": "rdbms"})
        check(schema["x-hop-metadata"]["key"] == "rdbms", "a reader gets the schema of rdbms")

        validated = call("validate_file", {"path": "subject/load-orders.hpl"})
        check(validated["errors"] == 2 and validated["warnings"] == 0,
              "a reader validates load-orders.hpl: %s" % validated)

        variable = call("get_node", {"id": "variable:default:WAREHOUSE_PASSWORD"})
        check(variable.get("description") == "[redacted]",
              "the description of WAREHOUSE_PASSWORD is redacted: %s" % variable)

        # The propose tools need hop.propose, and every caller has its own proposals.
        def call_as(bearer, tool, arguments):
            status, _, body = send("tools/call", {"name": tool, "arguments": arguments}, bearer=bearer,
                                   request_id=4)
            transcript.append(body)
            answer = result(status, body, tool)
            if answer.get("isError", False):
                return True, answer["content"][0]["text"]
            return False, json.dumps(payload(answer))

        alice = token(key, scope="hop.read hop.propose", sub="alice")
        bob = token(key, scope="hop.propose", sub="bob")
        status, _, body = send("tools/list", bearer=alice, request_id=5)
        tools = [tool["name"] for tool in result(status, body, "tools/list")["tools"]]
        check(tools == ["list_nodes", "get_node", "search_nodes", "get_component_schema",
                        "get_documentation", "get_metadata_schema",
                        "validate_file", "list_executions", "get_execution",
                        "propose_pipeline_change", "propose_workflow_change",
                        "propose_metadata_object", "get_proposal", "list_proposals", "compare_files",
                        "get_transform", "get_action", "get_execution_log"],
              "a token with hop.read and hop.propose gets the read and propose tools: %s" % tools)

        error, text = call_as(reader, "list_proposals", {})
        check(error and "scope 'hop.propose'" in text, "a reader can't call list_proposals: %s" % text)
        # get_transform serves settings, such as SQL, which hop.read never does
        read_orders = {"path": "subject/load-orders.hpl", "name": "Read orders"}
        error, text = call_as(reader, "get_transform", read_orders)
        check(error and "scope 'hop.propose'" in text, "a reader can't call get_transform: %s" % text)
        # A log can quote settings and data as well
        error, text = call_as(reader, "get_execution_log", {"id": "any"})
        check(error and "scope 'hop.propose'" in text,
              "a reader can't call get_execution_log: %s" % text)
        error, text = call_as(bob, "get_transform", read_orders)
        check(not error and json.loads(text)["pluginId"] == "TableInput",
              "bob, with hop.propose, gets Read orders: %s" % text)

        error, text = call_as(alice, "propose_pipeline_change", {
            "path": "subject/load-orders.hpl",
            "edits": [{"op": "add_transform", "name": "Audit", "pluginId": "Dummy", "x": 500, "y": 100}]})
        proposal = {} if error else json.loads(text)
        check(not error and proposal.get("id"), "alice proposes a pipeline change: %s" % text)
        _, text = call_as(alice, "list_proposals", {})
        check([p["id"] for p in json.loads(text)["proposals"]] == [proposal.get("id")],
              "alice lists her proposal: %s" % text)
        _, text = call_as(bob, "list_proposals", {})
        check(json.loads(text)["proposals"] == [], "bob doesn't see the proposal of alice: %s" % text)
        error, text = call_as(bob, "get_proposal", {"id": proposal.get("id")})
        check(error, "bob can't get the proposal of alice: %s" % text)

        nobody = token(key, scope="hop.propose", sub=None)
        error, text = call_as(nobody, "list_proposals", {})
        check(error and "names a subject" in text,
              "a token that names no subject or client can't propose: %s" % text)

        # The apply tools need hop.apply, and a caller applies or rejects only its own proposals.
        carol = token(key, scope="hop.propose hop.apply", sub="carol")
        status, _, body = send("tools/list", bearer=carol, request_id=6)
        tools = [tool["name"] for tool in result(status, body, "tools/list")["tools"]]
        check(tools == ["propose_pipeline_change", "propose_workflow_change",
                        "propose_metadata_object", "get_proposal", "list_proposals", "compare_files",
                        "get_transform", "get_action", "get_execution_log", "apply_proposal",
                        "reject_proposal"],
              "a token with hop.propose and hop.apply gets the propose and apply tools: %s" % tools)
        error, text = call_as(alice, "apply_proposal", {"id": proposal.get("id")})
        check(error and "scope 'hop.apply'" in text,
              "alice can't apply without hop.apply: %s" % text)
        error, text = call_as(carol, "apply_proposal", {"id": proposal.get("id")})
        check(error and "no proposal with id" in text,
              "carol can't apply the proposal of alice: %s" % text)
        error, text = call_as(carol, "reject_proposal", {"id": proposal.get("id")})
        check(error and "no proposal with id" in text,
              "carol can't reject the proposal of alice: %s" % text)
        _, text = call_as(alice, "list_proposals", {})
        check([p["id"] for p in json.loads(text)["proposals"]] == [proposal.get("id")],
              "the proposal of alice is still there: %s" % text)

        path = "output/applied-http/carol.hpl"
        error, text = call_as(carol, "propose_pipeline_change", {
            "path": path, "create": True,
            "edits": [{"op": "add_transform", "name": "Start", "pluginId": "Dummy", "x": 100, "y": 100}]})
        created = {} if error else json.loads(text)
        error, text = call_as(carol, "apply_proposal", {"id": created.get("id")})
        check(not error and json.loads(text).get("applied"), "carol applies her proposal: %s" % text)
        if home:
            file = os.path.join(home, path)
            check(os.path.exists(file) and "<name>Start</name>" in open(file, encoding="utf-8").read(),
                  "the pipeline of carol is written to the project")

        # The run tools need hop.run, and a caller only stops what it started.
        endless = {"path": "run/endless.hwf", "runConfiguration": "recorded"}
        error, text = call_as(carol, "start_execution", endless)
        check(error and "scope 'hop.run'" in text, "carol can't start without hop.run: %s" % text)
        error, text = call_as(token(key, scope="hop.run", sub=None), "start_execution", endless)
        check(error and "names a subject" in text,
              "a token that names no subject or client can't start: %s" % text)
        dave = token(key, scope="hop.run", sub="dave")
        error, text = call_as(dave, "start_execution", endless)
        started = {} if error else json.loads(text)
        check(not error and started.get("running"), "dave starts a workflow: %s" % text)
        error, text = call_as(token(key, scope="hop.run", sub="erin"), "stop_execution",
                              {"id": started.get("id")})
        check(error and "no execution running" in text, "erin can't stop that of dave: %s" % text)
        error, text = call_as(dave, "stop_execution", {"id": started.get("id")})
        check(not error and json.loads(text)["running"] is False, "dave stops it: %s" % text)
        # Still running when the server is told to stop
        error, text = call_as(dave, "start_execution", endless)
        left_running = {} if error else json.loads(text)
    except Exception as e:  # noqa: BLE001 - report and fail
        check(False, str(e))
    finally:
        process.terminate()
        try:
            process.wait(TIMEOUT)
            check(True, "hop mcp serve stops when it is told to")
        except subprocess.TimeoutExpired:
            process.kill()
            check(False, "hop mcp serve stops when it is told to")
        jwks.shutdown()

    log = "".join(output)
    check("Serving knowledge store 'knowledge' for project 'default' on http://127.0.0.1:18686/mcp" in log,
          "hop mcp serve tells where it serves")
    check("Applied proposal %s of carol: created pipeline 'output/applied-http/carol.hpl'"
          % created.get("id") in log, "hop mcp serve logs who applied which proposal to which file")
    check("Stopped execution %s of dave" % left_running.get("id") in log,
          "hop mcp serve stops what still runs when it is told to stop")
    check(not any(secret in "".join(transcript) for secret in SECRETS), "no secret in the answers")
    if failures:
        print("--- output of the server ---")
        print(log[-5000:])
        print("%d check(s) failed" % len(failures))
        sys.exit(1)


if __name__ == "__main__":
    main()
