{{/*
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
*/}}

{{/*
Expand the name of the chart.
*/}}

{{/*
hop-server
*/}}
{{- define "server.name" -}}
{{- default "server" .Values.server.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "server.fullname" -}}
{{- if .Values.server.fullnameOverride }}
{{- .Values.server.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default "server" .Values.server.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "server.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "server.labels" -}}
helm.sh/chart: {{ include "server.chart" . }}
{{ include "server.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "server.selectorLabels" -}}
app.kubernetes.io/name: {{ include "server.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "server.serviceAccountName" -}}
{{- if .Values.server.serviceAccount.create }}
{{- default (include "server.fullname" .) .Values.server.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.server.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Function to format extra environment variables
*/}}
{{- define "helpers.list-extra-env-variables"}}
{{- range $key, $val := .Values.server.image.env }}
- name: {{ $key }}
  value: {{ $val | quote }}
{{- end }}
{{- end }}

{{/*
hop-web
*/}}

{{- define "web.name" -}}
{{- default .Chart.Name .Values.web.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "web.fullname" -}}
{{- if .Values.web.fullnameOverride }}
{{- .Values.web.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default "web" .Values.web.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "web.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "web.labels" -}}
helm.sh/chart: {{ include "web.chart" . }}
{{ include "web.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "web.selectorLabels" -}}
app.kubernetes.io/name: {{ include "web.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "web.serviceAccountName" -}}
{{- if .Values.web.serviceAccount.create }}
{{- default (include "web.fullname" .) .Values.web.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.web.serviceAccount.name }}
{{- end }}
{{- end }}
{{/*
Shared helpers
*/}}

{{/*
Image reference. An empty tag falls back to the chart's appVersion.
Usage: include "hop.image" .Values.server.image ... with the root context as $
*/}}
{{- define "hop.image" -}}
{{- $image := index . 0 -}}
{{- $root := index . 1 -}}
{{- printf "%s:%s" $image.name (toString (default $root.Chart.AppVersion $image.tag)) -}}
{{- end }}

{{/*
Environment variables from a name -> value map.
*/}}
{{- define "hop.envMap" -}}
{{- range $key, $val := . }}
- name: {{ $key }}
  value: {{ $val | quote }}
{{- end }}
{{- end }}

{{/*
startup, readiness and liveness probes on the named container port.
Usage: include "hop.probes" (list .Values.server.probes "http")
*/}}
{{- define "hop.probes" -}}
{{- $probes := index . 0 -}}
{{- $port := index . 1 -}}
{{- if $probes.enabled }}
{{- $handler := dict "tcpSocket" (dict "port" $port) -}}
{{- if $probes.httpGetPath }}
{{- $handler = dict "httpGet" (dict "path" $probes.httpGetPath "port" $port) -}}
{{- end }}
{{- range $kind := list "startup" "readiness" "liveness" }}
{{- with (index $probes $kind) }}
{{ $kind }}Probe:
  {{- toYaml (merge (dict) $handler .) | nindent 2 }}
{{- end }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Deployment strategy. An explicit strategy wins. Otherwise a single
ReadWriteOnce volume created by the chart gets Recreate, because a rolling
update cannot attach that volume to the new pod while the old one runs.
Usage: include "hop.strategy" .Values.server
*/}}
{{- define "hop.strategy" -}}
{{- $strategy := dict -}}
{{- if .strategy }}
{{- $strategy = deepCopy .strategy -}}
{{- else if and .persistence.enabled (not .persistence.existingClaim) (has "ReadWriteOnce" (.persistence.accessModes | default list)) }}
{{- /* Stop the old pod before the new one starts: Recreate for one replica, without
       changing the type of a Deployment that existed before (server-side apply
       cannot drop the rollingUpdate defaults the API server set on it) */}}
{{- $strategy = dict "type" "RollingUpdate" "rollingUpdate" (dict "maxSurge" 0 "maxUnavailable" 1) -}}
{{- end }}
{{- if $strategy }}
{{- toYaml $strategy }}
{{- /* A Deployment that used RollingUpdate keeps its rollingUpdate settings, which Recreate refuses */}}
{{- if and (eq (toString $strategy.type) "Recreate") (not (hasKey $strategy "rollingUpdate")) }}
rollingUpdate: null
{{- end }}
{{- end }}
{{- end }}

{{/*
PersistentVolumeClaim created by the chart.
Usage: include "hop.pvc" (list $persistence $name $labels)
*/}}
{{- define "hop.pvc" -}}
{{- $persistence := index . 0 -}}
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: {{ index . 1 }}
  labels:
    {{- index . 2 | nindent 4 }}
  annotations:
    {{- if $persistence.keepOnUninstall }}
    helm.sh/resource-policy: keep
    {{- end }}
    {{- with $persistence.annotations }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  accessModes:
    {{- toYaml $persistence.accessModes | nindent 4 }}
  {{- if $persistence.storageClass }}
  {{- if eq "-" $persistence.storageClass }}
  storageClassName: ""
  {{- else }}
  storageClassName: {{ $persistence.storageClass | quote }}
  {{- end }}
  {{- end }}
  resources:
    requests:
      storage: {{ $persistence.size | quote }}
{{- end }}

{{/*
hop-server extras
*/}}

{{- define "server.secretName" -}}
{{- default (include "server.fullname" .) .Values.server.hop.existingSecret }}
{{- end }}

{{- define "server.claimName" -}}
{{- default (printf "%s-data" (include "server.fullname" .)) .Values.server.persistence.existingClaim }}
{{- end }}

{{/*
hop-web extras
*/}}

{{- define "web.claimName" -}}
{{- default (printf "%s-data" (include "web.fullname" .)) .Values.web.persistence.existingClaim }}
{{- end }}
