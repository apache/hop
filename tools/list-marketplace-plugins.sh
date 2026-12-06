#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
# List marketplace-optional plugins from optional-plugins.yaml (source of truth).
#
# Output (one line per unique artifactId, registry order):
#   artifactId|modulePath
#
# Usage:
#   ./tools/list-marketplace-plugins.sh
#   HOP_VERSION=2.21.0-SNAPSHOT ./tools/list-marketplace-plugins.sh --zips
#     → artifactId|modulePath/target/artifactId-${HOP_VERSION}.zip
#   ./tools/list-marketplace-plugins.sh --full-client
#     → artifactId|modulePath, skipping entries with 'fullClient: false'
#   ./tools/list-marketplace-plugins.sh --modules
#     → modulePath only
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REGISTRY="${ROOT}/plugins/misc/marketplace/src/main/resources/org/apache/hop/marketplace/optional-plugins.yaml"
# Default to the version of the reactor this script lives in (the project <version> right after
# </parent> in the root pom), so a release version bump never leaves a stale default behind.
VERSION="${HOP_VERSION:-$(awk '/<\/parent>/ {p=1; next} p && /<version>/ {gsub(/.*<version>|<\/version>.*/, ""); print; exit}' "${ROOT}/pom.xml")}"
if [[ -z "${VERSION}" ]]; then
  echo "Could not determine the Hop version from ${ROOT}/pom.xml; set HOP_VERSION." >&2
  exit 1
fi
MODE="pairs"
FULL_CLIENT=""

for arg in "$@"; do
  case "${arg}" in
    --zips)
      MODE="zips"
      ;;
    --modules)
      MODE="modules"
      ;;
    --full-client)
      FULL_CLIENT="1"
      ;;
    *)
      echo "Usage: $0 [--zips|--modules] [--full-client]" >&2
      exit 2
      ;;
  esac
done

if [[ ! -f "${REGISTRY}" ]]; then
  echo "Registry not found: ${REGISTRY}" >&2
  exit 1
fi

# Parse simple YAML entries: - artifactId: … then modulePath: …
# Deduplicate by artifactId (first wins). No yq required.
# fullClient may come after modulePath inside an entry, so each entry is printed only when the
# next entry (or EOF) flushes it.
awk -v fullClientOnly="${FULL_CLIENT}" '
  BEGIN { aid = ""; path = ""; fullClient = 1 }
  /^[[:space:]]*-[[:space:]]*artifactId:[[:space:]]*/ {
    if (aid != "" && path != "" && (!fullClientOnly || fullClient) && !(aid in seen)) {
      seen[aid] = 1
      print aid "|" path
    }
    line = $0
    sub(/^[[:space:]]*-[[:space:]]*artifactId:[[:space:]]*/, "", line)
    gsub(/[[:space:]]+$/, "", line)
    gsub(/^["'\'']|["'\'']$/, "", line)
    aid = line
    path = ""
    fullClient = 1
    next
  }
  /^[[:space:]]*modulePath:[[:space:]]*/ {
    line = $0
    sub(/^[[:space:]]*modulePath:[[:space:]]*/, "", line)
    gsub(/[[:space:]]+$/, "", line)
    gsub(/^["'\'']|["'\'']$/, "", line)
    path = line
    next
  }
  /^[[:space:]]*fullClient:[[:space:]]*/ {
    if (aid != "") {
      line = $0
      sub(/^[[:space:]]*fullClient:[[:space:]]*/, "", line)
      gsub(/[[:space:]]+$/, "", line)
      if (line == "false") { fullClient = 0 } else { fullClient = 1 }
    }
    next
  }
  END {
    if (aid != "" && path != "" && (!fullClientOnly || fullClient) && !(aid in seen)) {
      print aid "|" path
    }
  }
' "${REGISTRY}" | while IFS='|' read -r artifactId modulePath; do
  [[ -n "${artifactId}" && -n "${modulePath}" ]] || continue
  case "${MODE}" in
    pairs)
      printf '%s|%s\n' "${artifactId}" "${modulePath}"
      ;;
    zips)
      printf '%s|%s/target/%s-%s.zip\n' \
        "${artifactId}" "${modulePath}" "${artifactId}" "${VERSION}"
      ;;
    modules)
      printf '%s\n' "${modulePath}"
      ;;
  esac
done
