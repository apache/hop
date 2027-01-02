/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.core.plugins.installspec;

/**
 * A plugin that {@link IPluginInstallService} can install.
 *
 * @param groupId the group id of its artifact
 * @param artifactId the artifact id, such as {@code hop-tech-parquet}
 * @param version the version that goes with this Hop
 * @param name what it is called, may be empty
 * @param category its category, may be empty
 * @param description what it is, may be empty
 * @param source where it is offered: {@code apache}, or the id of a repository
 * @param installed whether it is installed, in any version
 */
public record AvailablePlugin(
    String groupId,
    String artifactId,
    String version,
    String name,
    String category,
    String description,
    String source,
    boolean installed) {}
