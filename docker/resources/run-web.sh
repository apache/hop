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

set -Euo pipefail

log() {
  # shellcheck disable=SC2046
  echo $(date '+%Y/%m/%d %H:%M:%S')" - ${1}"
}

exitWithCode() {
  echo "${1}" >/tmp/exitcode.txt
  # log "wrote exit code ${1} to /tmp/exitcode.txt"
  exit "${1}"
}

# Download JDBC drivers on container start, before Tomcat is launched, so they are picked up by the
# lib/jdbc scan. Driven by environment variables:
#   HOP_DRIVERS_DOWNLOAD        comma-separated driver ids, each optionally with a version,
#                               e.g. "oracle,mariadb:3.4.1,mysql". Run 'hop driver list' for ids.
#   HOP_DRIVERS_ACCEPT_LICENSE  set to "true" to accept the vendor license of restricted (Category X)
#                               drivers (Oracle, MariaDB, MySQL, DB2, ...). Required for those.
#   HOP_DRIVERS_MAVEN_REPO      optional Maven repository base URL (defaults to Maven Central).
install_jdbc_drivers() {
  local drivers="${HOP_DRIVERS_DOWNLOAD:-}"
  if [ -z "${drivers}" ]; then
    return 0
  fi

  local accept_flag=""
  case "${HOP_DRIVERS_ACCEPT_LICENSE:-}" in
  true | TRUE | True | Y | y | yes | YES | 1) accept_flag="--accept-license" ;;
  *) ;;
  esac

  local repo_flag=""
  if [ -n "${HOP_DRIVERS_MAVEN_REPO:-}" ]; then
    repo_flag="--repo=${HOP_DRIVERS_MAVEN_REPO}"
  fi

  log "Installing JDBC drivers: ${drivers}"

  local spec id version version_flag
  for spec in ${drivers//,/ }; do
    spec="$(echo "${spec}" | tr -d '[:space:]')"
    [ -z "${spec}" ] && continue

    id="${spec%%:*}"
    version=""
    [ "${spec}" != "${id}" ] && version="${spec#*:}"
    version_flag=""
    [ -n "${version}" ] && version_flag="--driver-version=${version}"

    log "Installing JDBC driver '${id}'${version:+ (version ${version})}"
    # shellcheck disable=SC2086
    if ! "${DEPLOYMENT_PATH}"/hop driver install "${id}" ${version_flag} ${repo_flag} ${accept_flag}; then
      log "Error: failed to install JDBC driver '${id}'"
      exitWithCode 8
    fi
  done
}

# Download Marketplace plugins on container start, before Tomcat is launched.
# Driven by environment variables:
#   HOP_PLUGINS_DOWNLOAD        comma-separated plugin coordinates, installed in one hop process:
#                               short names, artifactId, artifactId:version, or groupId:artifactId:version
#                               e.g. "com.example:my-plugin:1.0.0,org.apache.hop:hop-tech-parquet:2.20.0"
#   HOP_PLUGINS_MAVEN_REPO      optional Maven/Artifactory/Nexus base URL, tried first. Other
#                               configured repositories are still used when a plugin is not there.
#   HOP_PLUGINS_REPO_ID         repository id for that URL (default: corporate-repo). Credential
#                               variables are HOP_MARKETPLACE_<ID>_USERNAME, _PASSWORD and _TOKEN.
#   HOP_PLUGINS_REPO_USERNAME   optional username, exported as HOP_MARKETPLACE_<ID>_USERNAME
#   HOP_PLUGINS_REPO_PASSWORD   optional password or token. Exported as _PASSWORD, or _TOKEN when
#                               the auth type is token. Never passed as --password.
#   HOP_PLUGINS_REPO_AUTH_TYPE  optional authentication type: auto (default), none, basic, token
#   HOP_PLUGINS_REPO_TYPE       optional browse API: auto (default), nexus, forgejo, jfrog, or maven
#   HOP_PLUGINS_ENV_FILE        optional install spec (hop-env.yaml): a path in the container or an https URL
#   HOP_PLUGIN_BASE_FOLDERS     optional writable plugins directory. The first one that is not the
#                               image's own plugins folder receives the install.
install_marketplace_plugins() {
  local env_file="${HOP_PLUGINS_ENV_FILE:-}"
  local plugins="${HOP_PLUGINS_DOWNLOAD:-}"
  if [ -z "${env_file}" ] && [ -z "${plugins}" ]; then
    return 0
  fi

  if [ -n "${env_file}" ]; then
    # The value is not logged: a URL can hold a token. The command prints it without one.
    log "Applying the install spec in HOP_PLUGINS_ENV_FILE"
    if ! "${DEPLOYMENT_PATH}"/hop marketplace apply -f "${env_file}"; then
      log "Error: failed to apply the install spec in HOP_PLUGINS_ENV_FILE"
      exitWithCode 8
    fi
  fi

  if [ -z "${plugins}" ]; then
    return 0
  fi

  local repo_id="${HOP_PLUGINS_REPO_ID:-corporate-repo}"
  local repo_prefix
  repo_prefix="$(printf '%s' "${repo_id}" | tr '[:lower:]' '[:upper:]' | sed 's/[^A-Z0-9]/_/g')"

  local install_args=()
  local repo_url="${HOP_PLUGINS_MAVEN_REPO:-}"
  if [ -n "${repo_url}" ]; then
    install_args+=("--repo-url=${repo_url}" "--repo-id=${repo_id}")
  fi

  local repo_type="${HOP_PLUGINS_REPO_TYPE:-}"
  if [ -n "${repo_type}" ]; then
    install_args+=("--repo-type=${repo_type}")
  fi

  local auth_type="${HOP_PLUGINS_REPO_AUTH_TYPE:-}"
  if [ -n "${auth_type}" ]; then
    install_args+=("--auth-type=${auth_type}")
  fi

  # MarketplaceRepository reads these. They must not be placed on the hop command line.
  if [ -n "${HOP_PLUGINS_REPO_USERNAME:-}" ]; then
    export "HOP_MARKETPLACE_${repo_prefix}_USERNAME=${HOP_PLUGINS_REPO_USERNAME}"
  fi
  if [ -n "${HOP_PLUGINS_REPO_PASSWORD:-}" ]; then
    case "${auth_type}" in
    token | TOKEN | Token)
      export "HOP_MARKETPLACE_${repo_prefix}_TOKEN=${HOP_PLUGINS_REPO_PASSWORD}"
      ;;
    *)
      export "HOP_MARKETPLACE_${repo_prefix}_PASSWORD=${HOP_PLUGINS_REPO_PASSWORD}"
      ;;
    esac
  fi

  local specs=()
  local spec
  for spec in ${plugins//,/ }; do
    spec="$(echo "${spec}" | tr -d '[:space:]')"
    [ -z "${spec}" ] && continue
    specs+=("${spec}")
  done
  if [ ${#specs[@]} -eq 0 ]; then
    return 0
  fi

  log "Installing marketplace plugins: ${plugins}"
  if ! "${DEPLOYMENT_PATH}"/hop marketplace install "${specs[@]}" "${install_args[@]}"; then
    log "Error: failed to install marketplace plugins: ${plugins}"
    exitWithCode 8
  fi
}

# Ensure HOP_AUDIT_FOLDER exists and is writable by the hop process (per-user data under
# users/<username>/). Prefer the configured path; fall back to /tmp/hop-web-audit under
# java.io.tmpdir when a bind-mount is not writable.
# Nested dirs may be 0750 from Tomcat umask 0027 and owned by the host UID after a bind-mount
# chown — open them up so hop (UID 501) can write.
ensure_hop_audit_folder() {
  local preferred="${HOP_AUDIT_FOLDER:-/tmp/hop-web-audit}"
  local fallback="/tmp/hop-web-audit"
  mkdir -p "${preferred}" 2>/dev/null || true
  if touch "${preferred}/.hop-write-test" 2>/dev/null; then
    rm -f "${preferred}/.hop-write-test"
    export HOP_AUDIT_FOLDER="${preferred}"
  else
    mkdir -p "${fallback}"
    export HOP_AUDIT_FOLDER="${fallback}"
    log "WARNING: configured audit folder '${preferred}' is not writable; using '${fallback}'"
  fi
  mkdir -p "${HOP_AUDIT_FOLDER}/users" 2>/dev/null || true
  # Best effort: hop can only chmod paths it owns; host scripts chmod -R before start for the rest
  chmod -R a+rwX "${HOP_AUDIT_FOLDER}" 2>/dev/null || true
  # Prepend so this -D wins over any baked CATALINA_OPTS value
  export CATALINA_OPTS="-DHOP_AUDIT_FOLDER=${HOP_AUDIT_FOLDER} ${CATALINA_OPTS:-}"
  log "HOP_AUDIT_FOLDER=${HOP_AUDIT_FOLDER}"
}

ensure_hop_audit_folder

# The common execution options for short and long lived containers
# The default log level is Basic
#
HOP_EXEC_OPTIONS="--level=${HOP_LOG_LEVEL}"

# Register a project in hop-config if it is not already present.
# Usage: register_hop_project NAME FOLDER CONFIG_FILE [PARENT_NAME]
#
register_hop_project() {
  local name="$1"
  local home="$2"
  local cfg="$3"
  local parent="${4:-}"

  if $("${DEPLOYMENT_PATH}"/hop-conf.sh -pl | grep -q -E "^  ${name} :"); then
    log "project ${name} already exists"
    return 0
  fi

  local conf_args=(
    --project="${name}"
    --project-create
    --project-home="${home}"
    --project-config-file="${cfg}"
    --project-keep-config-file
  )
  if [ -n "${parent}" ]; then
    conf_args+=(--project-parent="${parent}")
  fi

  log "Registering project ${name} in the Hop container configuration (home=${home})"
  log "${DEPLOYMENT_PATH}/hop-conf.sh ${conf_args[*]}"
  "${DEPLOYMENT_PATH}"/hop-conf.sh "${conf_args[@]}"
}

# Import shared metadata before a project is registered. A project home on a named VFS scheme
# (git-project:///, my-smb://, ...) needs that metadata to exist first.
#
import_shared_metadata() {
  if [ -n "${HOP_SHARED_METADATA_IMPORT_JSON:-}" ] && [ -n "${HOP_SHARED_METADATA_IMPORT_FILE:-}" ]; then
    log "Error: set only one of HOP_SHARED_METADATA_IMPORT_JSON and HOP_SHARED_METADATA_IMPORT_FILE"
    exitWithCode 9
  fi
  local code=0
  if [ -n "${HOP_SHARED_METADATA_IMPORT_JSON:-}" ]; then
    log "Importing shared metadata from the JSON in HOP_SHARED_METADATA_IMPORT_JSON"
    "${DEPLOYMENT_PATH}"/hop-conf.sh --shared-metadata-import-json="${HOP_SHARED_METADATA_IMPORT_JSON}" || code=$?
  elif [ -n "${HOP_SHARED_METADATA_IMPORT_FILE:-}" ]; then
    log "Importing shared metadata from file ${HOP_SHARED_METADATA_IMPORT_FILE}"
    "${DEPLOYMENT_PATH}"/hop-conf.sh --shared-metadata-import-file="${HOP_SHARED_METADATA_IMPORT_FILE}" || code=$?
  else
    return 0
  fi
  if [ "${code}" -ne 0 ]; then
    log "Error: shared metadata import failed with exit code ${code}"
    exitWithCode "${code}"
  fi
}

import_shared_metadata

# If a project folder is defined we assume that we want to create it in the container
#
if [ -n "${HOP_PROJECT_FOLDER}" ]; then
  # We need the project folder to be set...
  #
  if [ -z "${HOP_PROJECT_NAME}" ]; then
    log "Error: please set variable HOP_PROJECT_NAME to create a project"
    exitWithCode 9
  else
    log "The project folder for ${HOP_PROJECT_NAME} is set to: ${HOP_PROJECT_FOLDER}"
  fi

  # The project folder should exist
  #
  if [ ! -d "${HOP_PROJECT_FOLDER}" ]; then
    log "Error: the folder specified in variable HOP_PROJECT_FOLDER does not exist: ${HOP_PROJECT_FOLDER}"
    exitWithCode 9
  else
    log "The specified project folder exists"
  fi

  # Optional one-level parent project (issue #2596). Register the parent first so
  # metadata inheritance and PARENT_PROJECT_HOME resolve when the child is enabled.
  #
  HOP_PARENT_PROJECT_CONFIG_FILE_NAME="${HOP_PARENT_PROJECT_CONFIG_FILE_NAME:-project-config.json}"
  if [ -n "${HOP_PARENT_PROJECT_FOLDER}" ] || [ -n "${HOP_PARENT_PROJECT_NAME}" ]; then
    if [ -z "${HOP_PARENT_PROJECT_FOLDER}" ] || [ -z "${HOP_PARENT_PROJECT_NAME}" ]; then
      log "Error: both HOP_PARENT_PROJECT_NAME and HOP_PARENT_PROJECT_FOLDER must be set to register a parent project"
      exitWithCode 9
    fi
    if [ ! -d "${HOP_PARENT_PROJECT_FOLDER}" ]; then
      log "Error: the folder specified in variable HOP_PARENT_PROJECT_FOLDER does not exist: ${HOP_PARENT_PROJECT_FOLDER}"
      exitWithCode 9
    else
      log "The specified parent project folder exists"
    fi
    register_hop_project \
      "${HOP_PARENT_PROJECT_NAME}" \
      "${HOP_PARENT_PROJECT_FOLDER}" \
      "${HOP_PARENT_PROJECT_CONFIG_FILE_NAME}"
  fi

  HOP_PROJECT_CONFIG_FILE_NAME="${HOP_PROJECT_CONFIG_FILE_NAME:-project-config.json}"
  register_hop_project \
    "${HOP_PROJECT_NAME}" \
    "${HOP_PROJECT_FOLDER}" \
    "${HOP_PROJECT_CONFIG_FILE_NAME}" \
    "${HOP_PARENT_PROJECT_NAME:-}"

  HOP_EXEC_OPTIONS="${HOP_EXEC_OPTIONS} --project=${HOP_PROJECT_NAME}"

  # If we have environment files specified we want to create an environment as well:
  #
  if [ -n "${HOP_ENVIRONMENT_CONFIG_FILE_NAME_PATHS}" ]; then

    if [ -z "${HOP_ENVIRONMENT_NAME}" ]; then
      log "Error: please set variable HOP_ENVIRONMENT_NAME to create an environment"
      exitWithCode 9
    fi

    log "Registering environment ${HOP_ENVIRONMENT_NAME} in the Hop container configuration"
    log "${DEPLOYMENT_PATH}/hop-conf.sh --environment-create --environment=${HOP_ENVIRONMENT_NAME} --environment-project=${HOP_PROJECT_NAME} --environment-config-files='${HOP_ENVIRONMENT_CONFIG_FILE_NAME_PATHS}'"

    if $("${DEPLOYMENT_PATH}"/hop-conf.sh -el | grep -q -E -x "^  ${HOP_ENVIRONMENT_NAME}"); then
      log "environment ${HOP_ENVIRONMENT_NAME} already exists"
    else
      "${DEPLOYMENT_PATH}"/hop-conf.sh \
        --environment="${HOP_ENVIRONMENT_NAME}" \
        --environment-create \
        --environment-project="${HOP_PROJECT_NAME}" \
        --environment-purpose="Apache Hop docker container" \
        --environment-config-files="${HOP_ENVIRONMENT_CONFIG_FILE_NAME_PATHS}"
    fi

    HOP_EXEC_OPTIONS="${HOP_EXEC_OPTIONS} --environment=${HOP_ENVIRONMENT_NAME}"
  else
    log "Not creating an environment in the container"
  fi

else
  log "Not creating a project or environment in the container"
fi

# Download requested Marketplace plugins (HOP_PLUGINS_DOWNLOAD) before Tomcat starts.
# Plugins go first: 'hop driver install' only knows the drivers of database plugins that are
# installed, so a database plugin from the marketplace has to be there before its driver is.
install_marketplace_plugins

# Download requested JDBC drivers (HOP_DRIVERS_DOWNLOAD) before Tomcat starts.
install_jdbc_drivers

# Apply the plugin changes the marketplace could not make while Hop Web was running, before Tomcat
# loads WEB-INF/lib and the plugins. The Hop scripts above do this as well; Tomcat does not.
if [ -f "${DEPLOYMENT_PATH}/lib/apply-pending-changes.sh" ]; then
  (cd "${DEPLOYMENT_PATH}" && sh lib/apply-pending-changes.sh "${HOP_PLUGIN_BASE_FOLDERS:-}")
fi

# if we have a /config/tomcat-users.xml file, copy it to the conf folder.
if [ -f "/config/tomcat-users.xml" ]; then
    log "copying users file to /usr/local/tomcat/conf/"
    cp /config/tomcat-users.xml /usr/local/tomcat/conf/
fi

# if we have a /config/web.xml file, copy it to the WEB-INF folder.
if [ -f "/config/web.xml" ]; then
    log "copying web.xml file to /usr/local/tomcat/conf/"
    cp /config/web.xml /usr/local/tomcat/webapps/ROOT/WEB-INF/
fi

#
# Stopping a running hop web container with 'docker stop' is obviously possible.
# Doing it with CTRL-C is just more convenient.
# So we'll start the catalina.sh script in the background and wait until
# we trap SIGINT or SIGTERM. At that point we'll simply stop Tomcat.
#

catalina.sh run &
pid="$!"
log "Running Apache Tomcat / Hop Web with PID ${pid}"
trap "log 'Stopping Tomcat'; catalina.sh stop" SIGINT SIGTERM

while kill -0 $pid > /dev/null 2>&1; do
    wait
done
