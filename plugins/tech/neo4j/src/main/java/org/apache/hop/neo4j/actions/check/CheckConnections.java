/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package org.apache.hop.neo4j.actions.check;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.annotations.ActionTransformType;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.neo4j.shared.NamedGraphConnection;
import org.apache.hop.neo4j.shared.NeoConnectionUtils;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.IAction;

@Action(
    id = "NEO4J_CHECK_CONNECTIONS",
    name = "Check graph database connections",
    description = "Check to see if we can connect to the listed graph databases",
    image = "graph_check.svg",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.Conditions",
    keywords = "i18n::CheckConnections.keyword",
    documentationUrl = "/workflow/actions/check-graph-database-connections.html",
    actionTransformTypes = {ActionTransformType.ENV_CHECK, ActionTransformType.GRAPH})
public class CheckConnections extends ActionBase implements IAction {

  public static final String CONST_CONNECTIONS = "connections";

  @HopMetadataProperty(
      key = "connection",
      groupKey = "connections",
      hopMetadataPropertyType = HopMetadataPropertyType.GRAPH_CONNECTION)
  private List<String> connectionNames;

  public CheckConnections() {
    this.connectionNames = new ArrayList<>();
  }

  public CheckConnections(String name) {
    this(name, "");
  }

  public CheckConnections(String name, String description) {
    super(name, description);
    connectionNames = new ArrayList<>();
  }

  @Override
  public Result execute(Result result, int nr) throws HopException {
    ExecutionAttributes.merge(
        this,
        java.util.Map.of(
            "hop.graph.check.connection_count",
            (long) (getConnectionNames() == null ? 0 : getConnectionNames().size())));

    // Success unless something goes wrong, whatever the result of the previous action
    result.setResult(true);

    // Replace variables & parameters
    //
    List<String> realConnectionNames = new ArrayList<>();
    for (String connectionName : connectionNames) {
      realConnectionNames.add(resolve(connectionName));
    }

    // Check all the connections.  If any one fails, fail the transform
    // Check 'm all though, report on all, nr of errors is nr of failed connections
    //
    int testCount = 0;
    int nrErrors = 0;
    for (String connectionName : realConnectionNames) {
      testCount++;
      try {
        NamedGraphConnection connection =
            NeoConnectionUtils.findGraphConnection(getMetadataProvider(), connectionName);
        if (connection == null) {
          throw new HopException("Unable to find connection with name '" + connectionName + "'");
        }

        connection.test(this);

      } catch (Exception e) {
        // Something bad happened, log the error, flag error
        //
        nrErrors++;
        logError("Error on connection: " + connectionName, e);
      }
    }

    if (nrErrors == 0) {
      logBasic(testCount + " graph database connections tested without error");
    } else {
      // Like Check Db connections: the number of errors is the number of failed connections
      //
      result.setNrErrors(nrErrors);
      result.setResult(false);
      logBasic(testCount + " graph database connections tested with " + nrErrors + " error(s)");
    }

    return result;
  }

  @Override
  public String getDialogClassName() {
    return super.getDialogClassName();
  }

  /**
   * Gets connectionNames
   *
   * @return value of connectionNames
   */
  public List<String> getConnectionNames() {
    return connectionNames;
  }

  /**
   * @param connectionNames The connectionNames to set
   */
  public void setConnectionNames(List<String> connectionNames) {
    this.connectionNames = connectionNames;
  }

  @Override
  public boolean isEvaluation() {
    return true;
  }

  @Override
  public boolean isUnconditional() {
    return false;
  }
}
