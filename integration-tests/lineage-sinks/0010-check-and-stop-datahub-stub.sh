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

# Checks that the pipelines main-0002 ran on Beam and on native Spark reported their transforms,
# and the datasets those declare, to the DataHub stand-in, then stops it. Before #9688 such a run
# reported the pipeline only. Arguments: none.

LOG=/tmp/lineage-sinks-proposals.log

python3 -I "$(dirname "$0")/0010-check-engine-proposals.py" "${LOG}"
RESULT=$?

if [ -f /tmp/lineage-sinks-stub.pid ]; then
  kill "$(cat /tmp/lineage-sinks-stub.pid)" 2>/dev/null
  rm -f /tmp/lineage-sinks-stub.pid
fi
exit ${RESULT}
