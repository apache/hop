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

set -euo pipefail

PROJECT_HOME="$(cd "$(dirname "$0")" && pwd)"
export HOP_CONFIG_FOLDER="${PROJECT_HOME}"

# Use a fresh cache, so an earlier run cannot satisfy the assertion. Do not select dev:
# that environment points CACHING_FILE_LOCATION at the shared cache for the other tests.
test_dir="$(mktemp -d)"
trap 'rm -rf -- "${test_dir}"' EXIT
cache_dir="${test_dir}/cache"
output_file="${test_dir}/executions"
mkdir -- "${cache_dir}"

hop-run.sh -j default -s "CACHING_FILE_LOCATION=${cache_dir}" -r local-caching-file \
  -f "${PROJECT_HOME}/001-caching-file-location-basic.hpl"
hop-run.sh -j default -s "CACHING_FILE_LOCATION=${cache_dir}" -r local-caching-file \
  -f "${PROJECT_HOME}/004-cli-workflow.hwf"
hop-run.sh -j default -s "CACHING_FILE_LOCATION=${cache_dir},CLI_EXECUTIONS_OUTPUT=${output_file}" \
  -r local -f "${PROJECT_HOME}/004-list-root-executions.hpl"

# The last column is parentId. Compare the entire result, ignoring row order.
printf '%s\n' '001-caching-file-location-basic;Pipeline;' '004-cli-workflow;Workflow;' > "${test_dir}/expected"
LC_ALL=C sort "${output_file}.txt" > "${test_dir}/actual"
diff -u "${test_dir}/expected" "${test_dir}/actual"
echo 'Execution Information lists the CLI pipeline and workflow with empty parent IDs.'
