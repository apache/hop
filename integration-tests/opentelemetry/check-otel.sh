#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

set -euo pipefail
shopt -s nullglob

mode=$1
project=$2
hop=${HOP_LOCATION:-/opt/hop}
artifacts=${HOP_IT_OTEL_ARTIFACTS:?Set HOP_IT_OTEL_ARTIFACTS to the Full plugin target directory}

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

# Only child JVMs see this install. The baseline uses the same client and plugin tree,
# minus any bundled/stale OTel variants and the Full plugin we explicitly install below.
mkdir -p "$scratch/installed"
cp -as "$hop/plugins" "$scratch/baseline"
rm -rf -- "$scratch/baseline/tech/opentelemetry"
core_jars=("$hop"/lib/core/hop-core-*.jar)
if [ "${#core_jars[@]}" -ne 1 ]; then
  echo "Expected one hop-core JAR under $hop/lib/core" >&2
  exit 1
fi
version=${core_jars[0]##*/hop-core-}
archive="$artifacts/hop-tech-opentelemetry-full-${version%.jar}.zip"
if [ ! -f "$archive" ]; then
  echo "Missing $archive; build the Full OpenTelemetry plugin from the same reactor as the client" >&2
  exit 1
fi
unzip -q "$archive" 'plugins/tech/opentelemetry/full/*' -d "$scratch/installed"
baseline="$scratch/baseline"
installed="$baseline,$scratch/installed/plugins"

# The enabled case sets its own exporter; the disabled case must not opt in at all.
unset "${!OTEL_@}"
export HOP_CONFIG_FOLDER="$project"

run_workflow() {
  HOP_PLUGIN_BASE_FOLDERS="$1" timeout --kill-after=5s 45s "$hop/hop-run.sh" \
    -j opentelemetry -e dev -r "$2" -f "$project/otel-workflow.hwf"
}

check_spans() {
  local endpoint=${HOP_IT_OTEL_ENDPOINT:?Set HOP_IT_OTEL_ENDPOINT to the collector OTLP HTTP URL}
  local file=${HOP_IT_OTEL_SPANS:?Set HOP_IT_OTEL_SPANS to the collector JSONL file}
  local service="hop-otel-it-$(cat /proc/sys/kernel/random/uuid)"

  # Compose starts the receiver alongside Hop. Wait for it before the short-lived CLI exports.
  if ! curl --silent --show-error --fail --max-time 2 --retry 20 --retry-delay 1 \
    --retry-connrefused -H 'Content-Type: application/json' --data '{}' \
    "${endpoint%/}/v1/traces" >/dev/null; then
    echo "Collector not ready at $endpoint" >&2
    return 1
  fi

  OTEL_SDK_DISABLED=false \
    OTEL_SERVICE_NAME="$service" \
    OTEL_TRACES_EXPORTER=otlp \
    OTEL_METRICS_EXPORTER=none \
    OTEL_LOGS_EXPORTER=none \
    OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
    OTEL_EXPORTER_OTLP_ENDPOINT="$endpoint" \
    run_workflow "$installed" local

  # The file exporter buffers writes. Wait for this run's spans, not stale data from another run.
  python3 -I - "$file" "$service" <<'PY'
import json
from pathlib import Path
import sys
import time

path, service = Path(sys.argv[1]), sys.argv[2]
parents = {
    "hop-run": None,
    "workflow otel-workflow": "hop-run",
    "action Run child pipeline": "workflow otel-workflow",
    "pipeline otel-pipeline": "action Run child pipeline",
    "transform Generate row": "pipeline otel-pipeline",
    "transform Consume row": "pipeline otel-pipeline",
}

deadline = time.monotonic() + 15
while True:
    spans = []
    if path.exists():
        # Ignore a line still being written; only complete JSONL records are export batches.
        with path.open(encoding="utf-8") as batches:
            for line in batches:
                if not line.endswith("\n"):
                    break
                for resource in json.loads(line).get("resourceSpans", []):
                    attrs = resource.get("resource", {}).get("attributes", [])
                    if not any(a["key"] == "service.name" and a["value"].get("stringValue") == service
                               for a in attrs):
                        continue
                    for scope in resource.get("scopeSpans", []):
                        spans.extend(scope.get("spans", []))
    by_name = {s["name"]: s for s in spans if s["name"] in parents}
    missing = parents.keys() - by_name.keys()
    if not missing:
        break
    if time.monotonic() >= deadline:
        sys.exit(f"Missing spans {sorted(missing)} for {service} in {path}; got {[s['name'] for s in spans]}")
    time.sleep(0.25)

root_trace = by_name["hop-run"]["traceId"]
for name, parent in parents.items():
    span = by_name[name]
    if sum(s["name"] == name for s in spans) != 1:
        sys.exit(f"Expected exactly one {name!r} span for {service}")
    if span["traceId"] != root_trace:
        sys.exit(f"{name!r} is not in the hop-run trace")
    actual = span.get("parentSpanId", "")
    if parent is None:
        if actual and actual != "0000000000000000":
            sys.exit(f"{name!r} should be the root span, got parent {actual}")
    elif actual != by_name[parent]["spanId"]:
        sys.exit(f"{name!r} parent should be {parent!r} ({by_name[parent]['spanId']}), got {actual!r}")
print(f"Verified workflow, action, pipeline and transform parents in trace {root_trace}")
PY
}

measure_disabled() {
  local start
  start=$(date +%s%3N)
  if ! run_workflow "$1" installed-not-enabled >"$scratch/run.log" 2>&1; then
    echo "Disabled run failed ($2)" >&2
    cat "$scratch/run.log" >&2
    return 1
  fi
  if grep -Ei 'OpenTelemetry disabled for an invalid configuration|Failed to export (spans|logs|metrics)' \
    "$scratch/run.log" >&2; then
    echo "A disabled run must not reject the propagator or attempt export" >&2
    return 1
  fi
  echo "$(( $(date +%s%3N) - start ))"
}

check_disabled() {
  local -a baseline_ms=() installed_ms=()
  local sample without_plugin with_plugin
  # Interleave fresh JVMs and compare medians so a single cold start or CI scheduling hiccup
  # does not decide the result. The launch budget includes plugin discovery and JVM/CI jitter;
  # the log check above separately rejects exporter failures.
  for sample in 1 2 3; do
    if ((sample % 2)); then
      without_plugin=$(measure_disabled "$baseline" "no plugin")
      with_plugin=$(measure_disabled "$installed" "Full plugin installed")
    else
      with_plugin=$(measure_disabled "$installed" "Full plugin installed")
      without_plugin=$(measure_disabled "$baseline" "no plugin")
    fi
    baseline_ms+=("$without_plugin")
    installed_ms+=("$with_plugin")
    echo "Sample $sample: no plugin ${without_plugin}ms; installed/disabled ${with_plugin}ms"
  done
  without_plugin=$(printf '%s\n' "${baseline_ms[@]}" | sort -n | sed -n '2p')
  with_plugin=$(printf '%s\n' "${installed_ms[@]}" | sort -n | sed -n '2p')
  if ((with_plugin > without_plugin + 3000)); then
    echo "Installed/disabled median ${with_plugin}ms exceeded baseline ${without_plugin}ms + 3000ms" >&2
    return 1
  fi
}

case "$mode" in
  spans) check_spans ;;
  installed-not-enabled) check_disabled ;;
  *) echo "Unknown OpenTelemetry IT: $mode" >&2; exit 1 ;;
esac
