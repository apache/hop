# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

################################################################################
# Unified Multi-Stage Dockerfile for Apache Hop
# 
# This Dockerfile can build all Hop container images using multi-stage builds:
# - hop (client/server)
# - hop-web
# - hop-dataflow-template
#
# Build arguments:
#   HOP_BUILD_FROM_SOURCE: If "github", clones from GitHub; else uses local source
#   HOP_GIT_REPO: GitHub repository URL
#   HOP_GIT_TAG: Git tag/branch to build from
#   HOP_VERSION: Version string for labeling
#   TARGET_IMAGE: Which image to build (client, web, dataflow)
#   BUILDER_TYPE: Builder flavor (full, fast)
################################################################################

# Global build arguments (must be declared before any FROM to use in FROM statements)
ARG BUILDER_TYPE=full

################################################################################
# Stage 1: Source preparation
################################################################################
FROM alpine:latest AS source-github
ARG HOP_GIT_REPO=https://github.com/apache/hop.git
ARG HOP_GIT_TAG=main

RUN apk add --no-cache git
WORKDIR /build
RUN git clone --depth 1 --branch ${HOP_GIT_TAG} ${HOP_GIT_REPO} hop

################################################################################
# Stage 2a: Full Maven Builder (slower, complete build)
################################################################################
FROM maven:3.9-eclipse-temurin-21 AS builder-full
ARG HOP_BUILD_FROM_SOURCE=local
ARG MAVEN_OPTS="-XX:+TieredCompilation -XX:TieredStopAtLevel=1"
ARG MAVEN_THREADS="1C"

# Copy source - either from git clone or local context
# For GitHub builds, copy from the git clone stage
COPY --from=source-github /build/hop /tmp/github-hop

# For local builds, copy directly to /build first (more efficient)
COPY . /build

# If building from GitHub, replace /build with GitHub source
RUN if [ "${HOP_BUILD_FROM_SOURCE}" = "github" ]; then \
        rm -rf /build/* /build/.* 2>/dev/null || true; \
        cp -a /tmp/github-hop/. /build/; \
    fi

WORKDIR /build

# Verify pom.xml exists
RUN if [ ! -f "pom.xml" ]; then \
        echo "ERROR: pom.xml not found in /build"; \
        echo "Contents of /build:"; \
        ls -la /build/ || true; \
        exit 1; \
    fi

# Build with Maven - produces artifacts in target/ folders.
# config-doc rewrites the manual. It is on unless this property is false, and
# the image does not ship that output. Same switch the release build uses.
RUN mvn clean install -T ${MAVEN_THREADS} -B -C -e -V \
    -Djacoco.skip=true \
    -Drat.skip=true \
    -Dcheckstyle.skip=true \
    -Dspotless.skip=true \
    -DskipTests=true \
    -Dconfig-doc=false \
    -Daether.syncContext.named.time=300 \
    --file pom.xml



################################################################################
# Stage 2b: Fast Builder (uses pre-built artifacts, for local dev)
################################################################################
# This builder skips Maven and just copies pre-built artifacts
# Use this when you've already run "mvn clean install" locally
# Expects the project to be built with artifacts in target/ folders
FROM alpine:latest AS builder-fast

WORKDIR /build

# Copy pre-built artifacts from context (must exist!)
COPY ./assemblies/client/target/hop-client-*.zip /build/assemblies/client/target/
COPY ./assemblies/web-war/target/hop-web-*.war /build/assemblies/web-war/target/
COPY ./assemblies/web-war/target/hop-web-*-plugins.zip /build/assemblies/web-war/target/
COPY ./assemblies/plugins/target/hop-assemblies-*.zip /build/assemblies/plugins/target/
COPY ./docker/resources/ /build/docker/resources/

# builder-fast produces the same artifacts as builder-full:
# - /build/assemblies/client/target/hop-client-*.zip
# - /build/assemblies/web-war/target/hop-web-*.war and hop-web-*-plugins.zip
# - /build/assemblies/plugins/target/hop-assemblies-*.zip
# - /build/docker/resources/*
#
# These will be extracted and prepared in Stage 3

################################################################################
# Stage 2b': Fast Builder + marketplace-optional plugins
################################################################################
# Same as builder-fast, plus everything Stage 3 needs to install the optional ("Wave 1")
# plugins from the local reactor output: the helper scripts, the registry they read, and the
# plugin zips themselves. Docker COPY flattens globs, so the zips land in a single directory
# and Stage 3 resolves them by file name through HOP_PLUGIN_ZIP_DIR.
#
# This is a separate flavor on purpose: the zip glob fails the build when nothing matches, and
# a plain "fast" build must not start requiring plugins/**/target/*.zip to be present.
FROM builder-fast AS builder-fast-plugins

COPY ./tools/ /build/tools/
COPY ./plugins/misc/marketplace/src/main/resources/org/apache/hop/marketplace/optional-plugins.yaml \
     /build/plugins/misc/marketplace/src/main/resources/org/apache/hop/marketplace/optional-plugins.yaml
COPY ./plugins/*/*/target/*.zip /build/optional-plugin-zips/

################################################################################
# Stage 2c: Builder Selector
################################################################################
# This stage selects which builder to use based on BUILDER_TYPE build arg
# Default is "full" for complete Maven build
# NOTE: BUILDER_TYPE is declared globally at the top of this file
FROM builder-${BUILDER_TYPE} AS builder-selected

################################################################################
# Stage 3: Common Preparation Stage (ALL preparation logic in ONE place!)
################################################################################
# This stage:
# 1. Extracts/unzips artifacts from Stage 2
# 2. Generates fat jar
# 3. Prepares optimized directory structures for final images
#
# ANY new builder flavor just needs to produce the same artifacts as Stage 2,
# and this stage will handle everything else!
################################################################################
FROM alpine:latest AS builder

# Install tools needed for preparation
RUN apk add --no-cache unzip zip bash openjdk21-jre

WORKDIR /build

# Copy artifacts from selected builder
COPY --from=builder-selected /build/ /build/

# Step 1: Unzip and extract all assemblies
RUN echo "=== Extracting assemblies ===" && \
    # Unzip client assembly
    if [ -f assemblies/client/target/hop-client-*.zip ]; then \
        cd assemblies/client/target && \
        unzip -q hop-client-*.zip && \
        cd /build; \
    else \
        echo "ERROR: Client assembly not found" && exit 1; \
    fi && \
    # Unzip Hop Web: the war and the plugins zip from assemblies/web-war
    if ls assemblies/web-war/target/hop-web-*-plugins.zip 1> /dev/null 2>&1; then \
        cd assemblies/web-war/target && \
        rm -rf webapp tomcat && \
        unzip -q "$(ls hop-web-*.war | head -1)" -d webapp && \
        unzip -q "$(ls hop-web-*-plugins.zip | head -1)" -d tomcat && \
        cd /build; \
    else \
        echo "WARNING: Hop Web assembly not found, skipping"; \
    fi && \
    # Unzip plugins assembly
    if [ -d assemblies/plugins/target ] && ls assemblies/plugins/target/hop-assemblies-*.zip 1> /dev/null 2>&1; then \
        cd assemblies/plugins/target && \
        unzip -q hop-assemblies-*.zip && \
        cd /build; \
    else \
        echo "WARNING: Plugins assembly not found, will use built plugins directly"; \
    fi

# Step 1b: Install the marketplace-optional ("Wave 1") plugins into the extracted client
#
# These plugins are released to Maven but deliberately kept out of hop-client.zip, so they are
# absent from the images unless requested. The list is read from optional-plugins.yaml, the same
# source of truth Jenkins and the integration tests use (tools/install-wave1-plugins.sh).
#
# Note: the Beam engine is one of these plugins and it owns the --generate-fat-jar option, so the
# dataflow and web-beam targets require this to be enabled (build-hop-images.sh does that for you).
#
# Works with both builders: "full" resolves the zips from the reactor it just built, "fast" from
# the flat directory it copied out of the local plugins/**/target/ folders (HOP_PLUGIN_ZIP_DIR).
ARG INCLUDE_OPTIONAL_PLUGINS=false
RUN if [ "${INCLUDE_OPTIONAL_PLUGINS}" = "true" ]; then \
        echo "=== Installing marketplace-optional plugins ===" && \
        if [ ! -f /build/tools/install-wave1-plugins.sh ]; then \
            echo "ERROR: tools/install-wave1-plugins.sh is not present in this builder." && \
            exit 1; \
        fi && \
        HOP_VERSION="$(ls /build/assemblies/client/target/hop-client-*.zip | head -1 | sed -e 's#.*/hop-client-##' -e 's#\.zip$##')" && \
        echo "Hop version: ${HOP_VERSION}" && \
        export HOP_VERSION && \
        export HOP_PLUGIN_ZIP_DIR=/build/optional-plugin-zips && \
        bash /build/tools/install-wave1-plugins.sh /build/assemblies/client/target/hop && \
        mkdir -p /build/assemblies/web-war/target/optional && \
        bash /build/tools/install-wave1-plugins.sh /build/assemblies/web-war/target/optional; \
    else \
        echo "=== Skipping marketplace-optional plugins (INCLUDE_OPTIONAL_PLUGINS=false) ==="; \
    fi

# Step 2: Generate fat jar for dataflow template (only if needed)
ARG SKIP_FAT_JAR=false
RUN if [ "${SKIP_FAT_JAR}" = "false" ]; then \
        echo "=== Generating fat jar ===" && \
        if [ ! -f /build/assemblies/client/target/hop/hop-conf.sh ]; then \
            echo "ERROR: hop-conf.sh not found" && exit 1; \
        fi && \
        # --generate-fat-jar is contributed by the Beam engine plugin, which is marketplace-optional.
        # Without it hop-conf silently produces nothing usable, so fail loudly instead.
        if [ ! -d /build/assemblies/client/target/hop/plugins/engines/beam ]; then \
            echo "ERROR: the Beam engine plugin is missing, so the fat jar cannot be generated." && \
            echo "       Rebuild with --with-optional-plugins (INCLUDE_OPTIONAL_PLUGINS=true)." && \
            exit 1; \
        fi && \
        /build/assemblies/client/target/hop/hop-conf.sh \
        --generate-fat-jar=/tmp/hop-fatjar.jar; \
    else \
        echo "=== Skipping fat jar generation (not needed) ===" && \
        touch /tmp/hop-fatjar.jar; \
    fi

# Step 3: Prepare optimized directory structures for final images
# Hop Web is the war plus the plugins zip from assemblies/web-war, and the optional plugins when
# step 1b installed them: their plugins next to the others, their lib/core jars (the Beam SDKs,
# for one) in WEB-INF/lib, their JDBC drivers and their sample projects.
RUN OPTIONAL=/build/assemblies/web-war/target/optional && \
    mkdir -p /build/hop-web-prepared/webapps/ROOT \
             "${OPTIONAL}/config" "${OPTIONAL}/plugins" "${OPTIONAL}/lib/core" "${OPTIONAL}/lib/jdbc" && \
    cp -r /build/assemblies/web-war/target/webapp/. /build/hop-web-prepared/webapps/ROOT/ && \
    cp -r /build/assemblies/web-war/target/tomcat/. /build/hop-web-prepared/ && \
    cp -r "${OPTIONAL}/plugins/." /build/hop-web-prepared/plugins/ && \
    cp -r "${OPTIONAL}/lib/core/." /build/hop-web-prepared/webapps/ROOT/WEB-INF/lib/ && \
    cp -r "${OPTIONAL}/lib/jdbc/." /build/hop-web-prepared/jdbc-drivers/ && \
    cp -r "${OPTIONAL}/config/." /build/hop-web-prepared/webapps/ROOT/config/ && \
    cp /build/docker/resources/run-web.sh /build/hop-web-prepared/run-web.sh && \
    chmod +x /build/hop-web-prepared/run-web.sh && \
    # Tomcat configuration with response compression (see the comments in the file)
    mkdir -p /build/hop-web-prepared/conf && \
    cp /build/docker/resources/server.xml /build/hop-web-prepared/conf/server.xml

# Make scripts executable
RUN chmod +x /build/hop-web-prepared/webapps/ROOT/hop /build/hop-web-prepared/webapps/ROOT/*.sh

# Prepare Hop Client directory structure
RUN mkdir -p /build/hop-client-prepared && \
    # Copy entire hop installation
    cp -r /build/assemblies/client/target/hop/* /build/hop-client-prepared/ && \
    # Copy run scripts
    cp /build/docker/resources/run.sh /build/hop-client-prepared/run.sh && \
    cp /build/docker/resources/load-and-execute.sh /build/hop-client-prepared/load-and-execute.sh && \
    chmod +x /build/hop-client-prepared/run.sh /build/hop-client-prepared/load-and-execute.sh

################################################################################
# Stage 4a: Hop Client/Server Image (Standard)
################################################################################
FROM alpine:latest AS client

# Build arguments
ARG HOP_UID=501
ARG HOP_GID=501

# Environment variables
ENV DEPLOYMENT_PATH=/opt/hop
ENV VOLUME_MOUNT_POINT=/files
ENV HOP_LOG_LEVEL=Basic
ENV HOP_FILE_PATH=
ENV HOP_LOG_PATH=${DEPLOYMENT_PATH}/hop.err.log
ENV HOP_SHARED_JDBC_FOLDERS=
ENV HOP_DRIVERS_DOWNLOAD=
ENV HOP_DRIVERS_ACCEPT_LICENSE=
ENV HOP_DRIVERS_MAVEN_REPO=
ENV HOP_PLUGINS_DOWNLOAD=
ENV HOP_PLUGINS_MAVEN_REPO=
ENV HOP_PLUGINS_REPO_ID=
ENV HOP_PLUGINS_REPO_USERNAME=
ENV HOP_PLUGINS_REPO_PASSWORD=
ENV HOP_PLUGINS_REPO_AUTH_TYPE=
ENV HOP_PLUGINS_REPO_TYPE=
ENV HOP_PLUGINS_ENV_FILE=
ENV HOP_PROJECT_NAME=
ENV HOP_PROJECT_DIRECTORY=
ENV HOP_PROJECT_FOLDER=
ENV HOP_PROJECT_CONFIG_FILE_NAME=project-config.json
ENV HOP_PARENT_PROJECT_NAME=
ENV HOP_PARENT_PROJECT_FOLDER=
ENV HOP_PARENT_PROJECT_CONFIG_FILE_NAME=project-config.json
ENV HOP_ENVIRONMENT_NAME=
ENV HOP_ENVIRONMENT_CONFIG_FILE_NAME_PATHS=
# Metadata export JSON itself. No file and no volume. Leave empty to skip.
ENV HOP_SHARED_METADATA_IMPORT_JSON=
# Path of that same export when it is already a file. Set only one of the two.
ENV HOP_SHARED_METADATA_IMPORT_FILE=
ENV HOP_RUN_CONFIG=
ENV HOP_RUN_PARAMETERS=
ENV HOP_START_ACTION=
ENV HOP_RUN_METADATA_EXPORT=
ENV HOP_SYSTEM_PROPERTIES=
ENV HOP_OPTIONS=-XX:+AggressiveHeap
ENV HOP_CUSTOM_ENTRYPOINT_EXTENSION_SHELL_FILE_PATH=
ENV HOP_SERVER_USER=cluster
ENV HOP_SERVER_PASSWORD=cluster
ENV HOP_SERVER_HOSTNAME=0.0.0.0
ENV HOP_SERVER_PORT=8080
ENV HOP_SERVER_METADATA_FOLDER=
ENV HOP_SERVER_KEYSTORE=
ENV HOP_SERVER_KEYSTORE_PASSWORD=
ENV HOP_SERVER_KEY_PASSWORD=
ENV HOP_SERVER_MAX_LOG_LINES=
ENV HOP_SERVER_MAX_LOG_TIMEOUT=
ENV HOP_SERVER_MAX_OBJECT_TIMEOUT=
ENV HOP_CONFIG_OPTIONS=

# Install required packages
RUN addgroup -g ${HOP_GID} -S hop \
    && adduser -u ${HOP_UID} -S -D -G hop hop \
    && chmod 777 -R /tmp && chmod o+t -R /tmp \
    && apk update \
    && apk --no-cache add bash curl fontconfig font-dejavu font-noto-cjk openjdk21-jre procps \
    && fc-cache -f \
    && rm -rf /var/cache/apk/* \
    && mkdir ${DEPLOYMENT_PATH} \
    && mkdir ${VOLUME_MOUNT_POINT} \
    && chown hop:hop ${DEPLOYMENT_PATH} \
    && chown hop:hop ${VOLUME_MOUNT_POINT}

# Copy pre-assembled Hop Client structure from builder (SINGLE layer!)
COPY --from=builder --chown=hop:hop /build/hop-client-prepared/ ${DEPLOYMENT_PATH}/

# Expose ports
EXPOSE 8080

# Configure
VOLUME ["/files"]
USER hop
ENV PATH=${PATH}:${DEPLOYMENT_PATH}/hop

# Class data sharing: hop-conf and hop-run map the classes of an archive written now,
# instead of loading them at every start. Containers only read it (HOP_CDS=use).
# See lib/hop-cds.sh in the installation. The archives are part of the image, in a
# fixed folder: an audit folder set or mounted at run time doesn't hide them.
ENV HOP_CDS_FOLDER=${DEPLOYMENT_PATH}/cds
RUN ${DEPLOYMENT_PATH}/lib/generate-cds-archives.sh
ENV HOP_CDS=use
WORKDIR /home/hop

ENTRYPOINT ["/bin/bash", "/opt/hop/run.sh"]

################################################################################
# Stage 4b: Hop Web Image
################################################################################
FROM tomcat:10-jdk21 AS web

# Build arguments
ARG HOP_UID=501
ARG HOP_GID=501

# Environment variables
ENV DEPLOYMENT_PATH=/usr/local/tomcat/webapps/ROOT
ENV HOP_AES_ENCODER_KEY=""
ENV HOP_AES_ENCODER_KEY_FILE=""
ENV HOP_AUDIT_FOLDER="/tmp/hop-web-audit"
ENV HOP_CONFIG_FOLDER="${CATALINA_HOME}/webapps/ROOT/config"
ENV HOP_LOG_LEVEL="Basic"
ENV HOP_OPTIONS="-XX:+AggressiveHeap"
# Leave empty to use the value in hop-config.json (Hop by default)
ENV HOP_PASSWORD_ENCODER_PLUGIN=""
ENV HOP_PLUGIN_BASE_FOLDERS=${CATALINA_HOME}/plugins
ENV HOP_SHARED_JDBC_FOLDERS="${CATALINA_HOME}/jdbc-drivers"
ENV HOP_DRIVERS_DOWNLOAD=
ENV HOP_DRIVERS_ACCEPT_LICENSE=
ENV HOP_DRIVERS_MAVEN_REPO=
ENV HOP_PLUGINS_DOWNLOAD=
ENV HOP_PLUGINS_MAVEN_REPO=
ENV HOP_PLUGINS_REPO_ID=
ENV HOP_PLUGINS_REPO_USERNAME=
ENV HOP_PLUGINS_REPO_PASSWORD=
ENV HOP_PLUGINS_REPO_AUTH_TYPE=
ENV HOP_PLUGINS_REPO_TYPE=
ENV HOP_PLUGINS_ENV_FILE=
ENV HOP_GUI_ZOOM_FACTOR=1.0
ENV HOP_PROJECT_FOLDER=
ENV HOP_PROJECT_CONFIG_FILE_NAME=project-config.json
ENV HOP_PARENT_PROJECT_NAME=
ENV HOP_PARENT_PROJECT_FOLDER=
ENV HOP_PARENT_PROJECT_CONFIG_FILE_NAME=project-config.json
ENV HOP_ENVIRONMENT_NAME=environment1
ENV HOP_ENVIRONMENT_CONFIG_FILE_NAME_PATHS=
# Metadata export JSON itself. No file and no volume. Leave empty to skip.
ENV HOP_SHARED_METADATA_IMPORT_JSON=
# Path of that same export when it is already a file. Set only one of the two.
ENV HOP_SHARED_METADATA_IMPORT_FILE=

# Set TOMCAT start variables
ENV CATALINA_OPTS='${HOP_OPTIONS} \
  -DHOP_AES_ENCODER_KEY="${HOP_AES_ENCODER_KEY}" \
  -DHOP_AES_ENCODER_KEY_FILE="${HOP_AES_ENCODER_KEY_FILE}" \
  -DHOP_AUDIT_FOLDER="${HOP_AUDIT_FOLDER}" \
  -DHOP_CONFIG_FOLDER="${HOP_CONFIG_FOLDER}" \
  -DHOP_LOG_LEVEL="${HOP_LOG_LEVEL}" \
  -DHOP_PASSWORD_ENCODER_PLUGIN="${HOP_PASSWORD_ENCODER_PLUGIN}" \
  -DHOP_PLUGIN_BASE_FOLDERS="${HOP_PLUGIN_BASE_FOLDERS}" \
  -DHOP_SHARED_JDBC_FOLDERS="${HOP_SHARED_JDBC_FOLDERS}" \
  -DHOP_GUI_ZOOM_FACTOR="${HOP_GUI_ZOOM_FACTOR}"'

# Create Hop user
# fonts-noto-cjk: the canvas is painted server-side; without a CJK font the JVM measures
# Chinese/Japanese/Korean names as missing-glyph boxes and lays them out too narrow (#8528)
RUN apt-get update \
    && apt-get install -y --no-install-recommends fonts-noto-cjk \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -r hop -g ${HOP_GID} \
    && useradd -d /home/hop -u ${HOP_UID} -m -s /bin/bash -g hop hop \
    && rm -rf webapps/* \
    && mkdir "${CATALINA_HOME}"/webapps/ROOT \
    && mkdir -p "${HOP_AUDIT_FOLDER}" \
    && chown hop:hop "${HOP_AUDIT_FOLDER}" \
    && chown -R hop:hop /usr/local/tomcat

# Copy resources (matching original Dockerfile.web layer structure)
COPY --from=builder --chown=hop /build/hop-web-prepared/ "${CATALINA_HOME}"

USER hop

CMD ["/bin/bash", "/usr/local/tomcat/run-web.sh"]


################################################################################
# Stage 4d: Hop Dataflow Template Image
################################################################################
FROM gcr.io/dataflow-templates-base/java21-template-launcher-base AS dataflow

ARG WORKDIR=/dataflow/template
RUN mkdir -p ${WORKDIR}
WORKDIR ${WORKDIR}

# Copy fat jar from builder
COPY --from=builder /tmp/hop-fatjar.jar ./

ENV FLEX_TEMPLATE_JAVA_MAIN_CLASS="org.apache.hop.beam.run.MainDataflowTemplate"
ENV FLEX_TEMPLATE_JAVA_CLASSPATH="${WORKDIR}/*"

ENTRYPOINT ["/opt/google/dataflow/java_template_launcher"]

################################################################################
# Image Variants/Flavors
################################################################################
# These stages extend base stages to create variants with additional features
# Stage names follow pattern: <base>-<variant> (e.g., web-beam, client-minimal)
################################################################################

################################################################################
# Stage 4f: Hop Web with Beam (includes fat jar for Dataflow)
################################################################################
FROM web AS web-beam
LABEL variant="beam"

# Copy fat jar from builder into web image for Dataflow integration
COPY --from=builder /tmp/hop-fatjar.jar /root/hop-fatjar.jar