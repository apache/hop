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
# Unpack marketplace-optional plugin zips into a Hop install (e.g. for IT images).
# Plugin list is read only from optional-plugins.yaml (via list-marketplace-plugins.sh).
#
# Usage:
#   ./tools/install-wave1-plugins.sh [HOP_INSTALL_DIR [PLUGIN_ID ...]]
# Default install dir: assemblies/client/target/hop
#
# With plugin ids after the install dir, only those plugins are installed (an integration-test
# suite that runs on a lean client, see integration-tests/<project>/marketplace-plugins.txt).
# Every id must be in optional-plugins.yaml and its zip must be built; fullClient does not apply.
#
# Bulk install selects the full-client safe set (plugins with fullClient != false) by default,
# so it never installs mutually exclusive variants together (e.g. both
# hop-tech-opentelemetry-light and hop-tech-opentelemetry-full).
#   FULL_CLIENT unset or =1   install full-client safe set (excludes both OpenTelemetry variants)
#   FULL_CLIENT=0             rejected explicitly instead of installing mutually exclusive variants
# Requires plugin modules to have been packaged (*.zip under plugins/**/target/).
#
# HOP_PLUGIN_ZIP_DIR: optional flat directory of plugin zips, searched by file name when the
# reactor layout is not available. Docker COPY flattens globs, so the "fast" image builder
# hands the zips over in one directory instead of plugins/<category>/<name>/target/.
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
INSTALL_DIR="${1:-${ROOT}/assemblies/client/target/hop}"
SELECTED=("${@:2}")
LIST_SCRIPT="${ROOT}/tools/list-marketplace-plugins.sh"
ZIP_DIR="${HOP_PLUGIN_ZIP_DIR:-}"

if [[ ! -d "${INSTALL_DIR}" ]]; then
  echo "Hop install not found: ${INSTALL_DIR}" >&2
  echo "Unzip hop-client first, or pass an existing install path." >&2
  exit 1
fi

if [[ ! -x "${LIST_SCRIPT}" ]]; then
  chmod +x "${LIST_SCRIPT}" 2>/dev/null || true
fi

# Bulk install always resolves the direct publication list down to the full-client safe set,
# so the mutually exclusive OpenTelemetry variants are never installed into the same client.
# Distinguish the two allowed spellings from an explicit opt-out (FULL_CLIENT=0), which would
# otherwise silently install every variant (e.g. both light and full OTel) into one install.
if [[ ${#SELECTED[@]} -gt 0 ]]; then
  LIST_ARGS=("--zips")
else
  case "${FULL_CLIENT:-}" in
    "" | 1)
      LIST_ARGS=("--zips" "--full-client")
      ;;
    0)
      echo "FULL_CLIENT=0 is not supported: bulk install must not mix mutually exclusive plugin variants." >&2
      echo "Leave FULL_CLIENT unset (default full-client safe set) or set FULL_CLIENT=1." >&2
      exit 1
      ;;
    *)
      echo "FULL_CLIENT must be unset, empty or 1 (got '${FULL_CLIENT}')." >&2
      exit 1
      ;;
  esac
fi

# `mapfile` is a bash 4+ builtin and macOS still ships bash 3.2, where it aborts the whole
# script under `set -e` and no plugin ever gets installed. Read the list portably instead.
CATALOG=()
while IFS= read -r entry; do
  [[ -n "${entry}" ]] && CATALOG+=("${entry}")
done < <("${LIST_SCRIPT}" "${LIST_ARGS[@]}")

PLUGINS=()
if [[ ${#SELECTED[@]} -gt 0 ]]; then
  for id in "${SELECTED[@]}"; do
    found=""
    for entry in "${CATALOG[@]}"; do
      if [[ "${entry%%|*}" == "${id}" ]]; then
        found="${entry}"
        break
      fi
    done
    if [[ -z "${found}" ]]; then
      echo "ERROR: ${id} is not a plugin in optional-plugins.yaml" >&2
      exit 1
    fi
    PLUGINS+=("${found}")
  done
else
  PLUGINS=(${CATALOG[@]+"${CATALOG[@]}"})
fi

installed=0
skipped=0
# bash 3.2 treats an empty array as unbound under `set -u`; expand defensively.
for entry in ${PLUGINS[@]+"${PLUGINS[@]}"}; do
  id="${entry%%|*}"
  rel="${entry#*|}"
  zip="${ROOT}/${rel}"
  if [[ ! -f "${zip}" && -n "${ZIP_DIR}" && -f "${ZIP_DIR}/${rel##*/}" ]]; then
    zip="${ZIP_DIR}/${rel##*/}"
  fi
  if [[ ! -f "${zip}" && ${#SELECTED[@]} -gt 0 ]]; then
    echo "ERROR: ${id} is not built: ${rel}" >&2
    exit 1
  fi
  if [[ ! -f "${zip}" ]]; then
    echo "SKIP (not built): ${id} — ${rel}"
    skipped=$((skipped + 1))
    continue
  fi
  echo "Installing ${id} from ${rel}"
  unzip -o -q "${zip}" -d "${INSTALL_DIR}"
  installed=$((installed + 1))
done

echo "Marketplace plugins: installed=${installed} skipped=${skipped} into ${INSTALL_DIR}"
# Installing nothing at all means the zips were looked up under the wrong version or were never
# built. Fail here rather than let a later step trip over a missing plugin (e.g. the Beam-owned
# hop-conf --generate-fat-jar option).
if [[ ${#PLUGINS[@]} -gt 0 && ${installed} -eq 0 ]]; then
  echo "ERROR: none of the ${#PLUGINS[@]} marketplace plugin zips were found." >&2
  echo "Build the plugin modules first, or set HOP_VERSION to the version they were built with." >&2
  exit 1
fi
# Note: the Beam plugin zip unpacks SDKs into lib/core (and Spark client jars into lib/spark-client).
