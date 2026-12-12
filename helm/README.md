<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Helm chart

The Apache Hop Helm chart is in [hop](hop): see [hop/README.md](hop/README.md) to install and configure it.

## Releasing the chart

The chart has its own version (`version` in `hop/Chart.yaml`), separate from Hop.
Raise it with every change to the chart, and set `appVersion` to the Hop release the chart is released with: the images default to that tag.
A chart release is an Apache release: it is voted on, usually together with a Hop release.
See *Creating the Helm chart* in the [release guide](../docs/hop-dev-manual/modules/ROOT/pages/apache-release/creating-a-release.adoc).

## Testing changes

```bash
helm lint --strict hop
for values in hop/ci/*-values.yaml; do helm lint --strict hop -f "$values"; done
helm template test hop -f hop/ci/features-values.yaml
```

The `Hop PR Build (Helm chart)` workflow also validates the rendered manifests against a Kubernetes API server.
