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

# Checks what main-0003-lineage-publish published to the stand-in, then stops it: the
# OpenLineage collector got job events of the published pipeline and no run of it, and DataHub got
# the pipeline, its tasks and datasets, and no run instance.

LOG=/tmp/lineage-sinks-proposals.log
OPENLINEAGE_LOG=/tmp/lineage-sinks-openlineage.log

python3 -I "$(dirname "$0")/0012-check-published.py" "${LOG}" "${OPENLINEAGE_LOG}"
RESULT=$?

if [ -f /tmp/lineage-sinks-stub.pid ]; then
  kill "$(cat /tmp/lineage-sinks-stub.pid)" 2>/dev/null
  rm -f /tmp/lineage-sinks-stub.pid
fi
exit ${RESULT}
