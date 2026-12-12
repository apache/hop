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

# Helm chart for Apache Hop

This chart runs [Apache Hop](https://hop.apache.org/) Server and Hop Web on Kubernetes 1.23 or later with Helm 3 or later.

## What persists

Hop has no database repository.
Projects, pipelines, workflows and metadata are files: keep them in git, and either build them into an image or clone them into a volume when the pod starts.
Everything else a pod writes is lost when it restarts, unless it is on a persistent volume:

| Component | Without persistence you lose | Enable |
|---|---|---|
| Hop Server | files under `/files` | `server.persistence.enabled` |
| Hop Web | project registrations, users, project access rules (`HOP_CONFIG_FOLDER`) and per-user UI state (`HOP_AUDIT_FOLDER`) | `web.persistence.enabled` |

Hop Server keeps the status of running pipelines and workflows in memory.
To keep run history, logs and data samples in a database such as PostgreSQL, use an execution information location of type *Caching Database location* in your project.

Hop Server and Hop Web keep state in the memory of one pod: run one replica of each, or enable session affinity (see `values.yaml`).

## Install

```bash
helm repo add apache-hop https://hop.apache.org
helm install hop apache-hop/hop \
  --set server.hop.existingSecret=hop-server-admin \
  --set server.persistence.enabled=true \
  --set web.persistence.enabled=true
```

with the Hop Server admin password in a secret:

```bash
kubectl create secret generic hop-server-admin --from-literal=pass=<password>
```

Without `server.hop.existingSecret` or `server.hop.password`, the chart reads the password from secret `<release>-server`, key `pass`.
`helm install` prints how to reach Hop Server and Hop Web.
`helm test <release>` checks that both services answer.

From a source checkout, use `helm install hop ./hop` in this folder.

## Examples

Hop Web with login and a persistent volume.
Put projects under `/hop/projects`:

```yaml
web:
  image:
    env:
      HOP_WEB_SECURITY_MODE: BASIC
      HOP_WEB_ADMIN_USER: admin
  extraEnv:
    - name: HOP_WEB_ADMIN_PASSWORD
      valueFrom:
        secretKeyRef:
          name: hop-web-admin
          key: password
  persistence:
    enabled: true
    size: 10Gi
```

Hop Server that clones a project from git on every start, with the environment file from a secret:

```yaml
server:
  image:
    env:
      HOP_PROJECT_NAME: my-project
      HOP_PROJECT_FOLDER: /files/projects/my-project
      HOP_ENVIRONMENT_NAME: production
      HOP_ENVIRONMENT_CONFIG_FILE_NAME_PATHS: /config/environment/production.json
  initContainers:
    - name: git-clone
      image: alpine/git:2.47.2
      args: ["clone", "--depth=1", "https://github.com/my-org/my-project.git", "/files/projects/my-project"]
      volumeMounts:
        - name: '{{ include "server.fullname" . }}-data'
          mountPath: /files
  extraVolumes:
    - name: environment
      secret:
        secretName: my-environment-json
  extraVolumeMounts:
    - name: environment
      mountPath: /config/environment
      readOnly: true
```

To build the project into an image instead, see [Project in a Docker image](https://hop.apache.org/manual/latest/hop-server/deploy-project-image.html).

## Values

`values.yaml` documents every value.
Both `server` and `web` take:

| Value | Default | Description |
|---|---|---|
| `enabled` | `true` | Deploy this component |
| `replicaCount` | `1` | Number of pods. Read the note on state above first |
| `image.name`, `image.tag`, `image.pullPolicy` | `apache/hop`, `apache/hop-web`; tag empty | An empty tag uses the chart's `appVersion` |
| `image.env` | `{}` | Environment variables as a `name: value` map |
| `extraEnv`, `envFrom` | `[]` | Environment variables in Kubernetes form, for values from secrets and config maps |
| `persistence.enabled` | `false` | Mount a persistent volume (`/files` for the server, `/hop` for web) |
| `persistence.existingClaim` | `""` | Use this claim. Empty creates `<fullname>-data` |
| `persistence.storageClass`, `size`, `accessModes`, `annotations` | `""`, `5Gi`, `[ReadWriteOnce]`, `{}` | For the claim the chart creates |
| `persistence.keepOnUninstall` | `true` | Keep that claim when the release is uninstalled |
| `probes` | on | Startup, readiness and liveness checks: TCP for the server, HTTP for web |
| `strategy` | `{}` | Deployment strategy. Empty: `RollingUpdate`, which with a chart-created ReadWriteOnce volume stops the old pod first (`maxSurge: 0`) |
| `resources` | `{}` | CPU and memory requests and limits |
| `terminationGracePeriodSeconds` | empty (30) | Seconds to wait for the pod to stop. For Hop Server, set it a little longer than `HOP_SERVER_SHUTDOWN_TIMEOUT` |
| `service.http.*` | | `type`, `port`, `targetPort`, `name`, `nodePort`, `sessionAffinity`, `annotations` |
| `ingress.*` | disabled | `enabled`, `className`, `annotations`, `path`, `pathType`, `hosts`, `tls`. Without hosts, the ingress matches every host |
| `autoscaling.*` | disabled | Creates a HorizontalPodAutoscaler |
| `serviceAccount.*` | not created | `create`, `name`, `annotations` (for a cloud identity), `automount` |
| `podAnnotations`, `podLabels` | `{}` | Added to the pods |
| `podSecurityContext`, `securityContext` | `{}` | Set `fsGroup: 501` when user `hop` cannot write to the volume |
| `nodeSelector`, `tolerations`, `affinity` | empty | Pod scheduling |
| `initContainers`, `sidecars`, `extraVolumes`, `extraVolumeMounts` | `[]` | Rendered with `tpl`, so they can use `{{ include "server.fullname" . }}` |
| `imagePullSecrets`, `nameOverride`, `fullnameOverride` | | |

Hop Server only:

| Value | Default | Description |
|---|---|---|
| `server.hop.user` | `admin` | Hop Server user |
| `server.hop.port` | `8081` | Hop Server port, keep equal to `service.http.targetPort` |
| `server.hop.password` | `""` | Let the chart create secret `<fullname>` with this password. Prefer `existingSecret` |
| `server.hop.existingSecret`, `existingSecretPasswordKey` | `""`, `pass` | Read the password from this secret and key |

With `web.persistence.enabled`, the chart sets `HOP_CONFIG_FOLDER=/hop/config` and `HOP_AUDIT_FOLDER=/hop/audit`, and adds `-DHOP_AUTO_CREATE_CONFIG=Y` to `HOP_OPTIONS` so Hop Web writes `hop-config.json` to the new volume.
Values you set in `web.image.env` win.

## Upgrading from chart 0.3.0 or older

Your values keep working, with these changes:

* **Image tag:** an empty `image.tag` now uses the chart's `appVersion` instead of `latest`. Set `image.tag: latest` to keep the old behaviour.
* **`persistence.existingClaim`:** the default was `my-claim`. It is now empty, and the chart creates claim `<fullname>-data`. If you enabled persistence and use a claim called `my-claim`, set `existingClaim: my-claim`.
* **Probes:** the pods now get startup, readiness and liveness probes. Hop Web with Tomcat (EXTERNAL) authentication needs `web.probes.httpGetPath: ""`. Disable them with `probes.enabled: false`.
* **Fixed:** `server.podAnnotations` (a top-level `podAnnotations` still works), `nodeSelector`, `tolerations`, `affinity` and `autoscaling` were ignored, the `helm test` hook had no port, and an ingress without hosts was invalid.

## Contributing

Want to help build Apache Hop? Check out our [contributing documentation](https://github.com/apache/hop/blob/main/CONTRIBUTING.md).
