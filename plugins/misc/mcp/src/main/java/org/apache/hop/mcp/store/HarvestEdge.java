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

package org.apache.hop.mcp.store;

/**
 * A relation between two nodes, for example a pipeline that contains a transform. The edge belongs
 * to the source of the node it starts from.
 *
 * @param fromId the id of the node the edge starts from
 * @param type what the relation is, for example {@code CONTAINS} or {@code USES}
 * @param toId the id of the node the edge points to, which may live in another source
 */
public record HarvestEdge(String fromId, String type, String toId) {}
