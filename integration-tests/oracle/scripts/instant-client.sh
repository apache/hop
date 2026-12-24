#!/bin/bash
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

# Installs Oracle Instant Client Basic and Tools, which holds SQL*Loader (sqlldr), for the Oracle
# bulk loader tests. integration-tests-oracle.yaml sources it in the test container before
# run-tests.sh, so that sqlldr finds its libraries.
#
# The zips are downloaded from Oracle without a login, under the Oracle Free Distribution, Hosting,
# and Use Terms, and checked against the checksums below; nothing is redistributed. The version
# follows the database image of integration-tests-oracle.yaml. sqlldr also needs libaio, which
# Ubuntu 26.04 ships as libaio.so.1t64: the package is unpacked here, without root, and given the
# libaio.so.1 name sqlldr looks for.
#
# Sets ORACLE_SQLLDR, which the tests' variable of the same name points at, and LD_LIBRARY_PATH.

ORACLE_IC_VERSION=23.26.3.0.0
ORACLE_IC_FOLDER=2326300
ORACLE_IC_HOME=/tmp/oracle-instantclient

oracle_instant_client() {
  local arch basic_sha tools_sha
  case "$(uname -m)" in
  x86_64)
    arch=x64
    basic_sha=fce485361332927f8328ea4b68d98968c6b0ea124e62470de8c9d0cef880130e
    tools_sha=680b6e6f3b7ae13972d4c3959b3dc4f3bd075a0bed51e5d5b21915d5535f350b
    ;;
  aarch64 | arm64)
    arch=arm64
    basic_sha=74b0744d7bf1be28f60c3d90a135e5d9aaca1946bab0adcc0c8db5fbc2cc9758
    tools_sha=d25cebe8f5fde88613ecf29cbc8f7d3a9301f12c473c0b1e16fcd31652cbacc1
    ;;
  *)
    echo "ERROR: no Oracle Instant Client for $(uname -m)"
    return 1
    ;;
  esac

  if [ -x "${ORACLE_IC_HOME}/sqlldr" ]; then
    return 0
  fi

  local work
  work=$(mktemp -d) || return 1
  local package sha
  for package in basic tools; do
    local zip="instantclient-${package}-linux.${arch}-${ORACLE_IC_VERSION}.zip"
    if [ "${package}" = basic ]; then sha=${basic_sha}; else sha=${tools_sha}; fi
    echo "Downloading Oracle Instant Client ${package} ${ORACLE_IC_VERSION} (${arch})"
    if ! curl -fsSL --retry 3 -o "${work}/${zip}" \
      "https://download.oracle.com/otn_software/linux/instantclient/${ORACLE_IC_FOLDER}/${zip}"; then
      echo "ERROR: unable to download ${zip}"
      return 1
    fi
    if ! echo "${sha}  ${work}/${zip}" | sha256sum -c --quiet -; then
      echo "ERROR: ${zip} doesn't match its checksum"
      return 1
    fi
    unzip -q -o "${work}/${zip}" -d "${work}" || return 1
  done

  # libaio, without root: the IT image keeps its package lists, so apt can fetch the package
  if ! (cd "${work}" && apt-get download libaio1t64 >/dev/null 2>&1); then
    echo "ERROR: unable to download the libaio1t64 package"
    return 1
  fi
  dpkg-deb -x "${work}"/libaio1t64_*.deb "${work}/libaio" || return 1
  cp -P "${work}"/libaio/usr/lib/*/libaio.so.1t64* "${work}/instantclient_23_26/" || return 1
  ln -sf libaio.so.1t64 "${work}/instantclient_23_26/libaio.so.1"

  rm -rf "${ORACLE_IC_HOME}"
  mv "${work}/instantclient_23_26" "${ORACLE_IC_HOME}" || return 1
  rm -rf "${work}"
}

if oracle_instant_client; then
  export LD_LIBRARY_PATH="${ORACLE_IC_HOME}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
  export ORACLE_SQLLDR="${ORACLE_IC_HOME}/sqlldr"
  # A missing library, such as libaio, only shows when sqlldr starts
  if ! "${ORACLE_SQLLDR}" -help >/dev/null 2>&1; then
    echo "ERROR: ${ORACLE_SQLLDR} doesn't start:"
    "${ORACLE_SQLLDR}" -help 2>&1 | head -5
  else
    echo "Oracle Instant Client ${ORACLE_IC_VERSION}: ${ORACLE_SQLLDR}"
  fi
else
  echo "ERROR: Oracle Instant Client not installed; the bulk loader tests will fail"
fi
