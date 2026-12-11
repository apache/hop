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
 */

package org.apache.hop.neo4j.actions.cypherscript;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Result;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.graph.IGraphConnection;
import org.apache.hop.core.graph.IGraphDialect;
import org.apache.hop.execution.context.ExecutionAttribute;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.neo4j.shared.NamedGraphConnection;
import org.apache.hop.neo4j.shared.NeoConnectionUtils;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.IAction;

@Action(
    id = "NEO4J_CYPHER_SCRIPT",
    name = "Graph script",
    description = "Execute a script of Cypher statements or Gremlin traversals on a graph database",
    image = "graph_script.svg",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.Scripting",
    keywords = "i18n::CypherScript.keyword",
    documentationUrl = "/workflow/actions/graph-script.html")
public class CypherScript extends ActionBase implements IAction {
  @HopMetadataProperty(
      key = "connection",
      hopMetadataPropertyType = HopMetadataPropertyType.GRAPH_CONNECTION)
  private String connectionName;

  @HopMetadataProperty(key = "script")
  private String script;

  @HopMetadataProperty(key = "replace_variables")
  @ExecutionAttribute(key = "hop.graph.script.variable_substitution")
  private boolean replacingVariables;

  public CypherScript() {
    this("", "");
  }

  public CypherScript(String name) {
    this(name, "");
  }

  public CypherScript(String name, String description) {
    super(name, description);
  }

  @Override
  public Result execute(Result result, int nr) throws HopException {
    // Success unless something goes wrong, whatever the result of the previous action
    result.setResult(true);
    // Replace variables & parameters
    //
    String realScript;
    if (replacingVariables) {
      realScript = resolve(script);
    } else {
      realScript = script;
    }
    List<String> statements = splitScript(realScript);

    int nrExecuted;

    // A connection which is empty, unknown, can't be reached or refuses the login fails the action
    // like a failing statement does.
    //
    try {
      NamedGraphConnection graphConnection =
          NeoConnectionUtils.getGraphConnection(getMetadataProvider(), resolve(connectionName));
      try (IGraphConnection connection = graphConnection.connect(getLogChannel(), this)) {
        nrExecuted = execute(connection, statements, result);
      }
    } catch (Exception e) {
      logError("Error executing cypher statements", e);
      fail(result);
      nrExecuted = 0;
    }

    if (result.isResult()) {
      if (isBasic()) {
        logBasic("Neo4j script executed " + nrExecuted + " statements without error");
      }
    } else {
      if (isBasic()) {
        logBasic("Neo4j script executed with error(s)");
      }
    }

    return result;
  }

  /** Run the statements on an open connection, the way the database supports. */
  private int execute(IGraphConnection connection, List<String> statements, Result result)
      throws HopException {
    IGraphDialect dialect = connection.getGraphDialect();
    if (dialect.isSupportingSchemaChangesInTransactions()
        && connection.isSupportingTransactions()
        && statements.stream().anyMatch(dialect::isRequiringAutoCommit)) {
      // Statements like CALL { ... } IN TRANSACTIONS can't run in an explicit transaction
      //
      if (isBasic()) {
        logBasic(
            "Some statements run on their own in auto-commit transactions: the script doesn't"
                + " run in a single transaction");
      }
      return executeAroundAutoCommit(connection, dialect, statements, result);
    }
    if (dialect.isSupportingSchemaChangesInTransactions()
        && connection.isSupportingTransactions()) {
      try {
        // The transaction is committed when the work returns, and rolled back when it throws: a
        // failed script keeps none of its statements.
        return executeInTransaction(connection, statements);
      } catch (Exception e) {
        logError("Error executing cypher statements, the transaction is rolled back", e);
        fail(result);
        return 0;
      }
    }
    // Index and constraint changes can't run in an explicit transaction here, or there are no
    // transactions at all: run each statement on its own.
    //
    return executeAutoCommit(connection, statements, result);
  }

  /**
   * Fail the action with one more error than the previous actions had. A failure is counted once,
   * also when closing the connection fails after a failed statement.
   */
  private static void fail(Result result) {
    if (result.isResult()) {
      result.setResult(false);
      result.increaseErrors(1L);
    }
  }

  /** Split the script into statements: a semicolon at the start of a separate line. */
  private static List<String> splitScript(String script) {
    List<String> statements = new ArrayList<>();
    for (String command : script.split("\\r?\\n;")) {
      // Cleanup command: replace leading and trailing whitespaces and newlines
      //
      String cypher = command.replaceFirst("^\\s+", "").replaceFirst("\\s+$", "");
      if (StringUtils.isNotEmpty(cypher)) {
        statements.add(cypher);
      }
    }
    return statements;
  }

  @Override
  public boolean isEvaluation() {
    return true;
  }

  @Override
  public boolean isUnconditional() {
    return false;
  }

  /**
   * Gets connectionName
   *
   * @return value of connectionName
   */
  public String getConnectionName() {
    return connectionName;
  }

  /**
   * @param connectionName The connectionName to set
   */
  public void setConnectionName(String connectionName) {
    this.connectionName = connectionName;
  }

  /**
   * Gets script
   *
   * @return value of script
   */
  public String getScript() {
    return script;
  }

  /**
   * @param script The script to set
   */
  public void setScript(String script) {
    this.script = script;
  }

  /**
   * Gets replacingVariables
   *
   * @return value of replacingVariables
   */
  public boolean isReplacingVariables() {
    return replacingVariables;
  }

  /**
   * @param replacingVariables The replacingVariables to set
   */
  public void setReplacingVariables(boolean replacingVariables) {
    this.replacingVariables = replacingVariables;
  }

  /** Run the statements in one transaction, none if there are no statements. */
  private int executeInTransaction(IGraphConnection connection, List<String> statements)
      throws HopException {
    if (statements.isEmpty()) {
      return 0;
    }
    return connection.executeWrite(
        transaction -> {
          int executed = 0;
          for (String cypher : statements) {
            transaction.execute(cypher, Map.of());
            executed++;
            if (isDetailed()) {
              logDetailed("Executed cypher statement: " + cypher);
            }
          }
          return executed;
        });
  }

  /**
   * Run the statements which need an auto-commit transaction on their own, and the statements
   * between them in one transaction each, in the order of the script. An error stops the script:
   * what ran before the failed statement or transaction stays committed.
   */
  private int executeAroundAutoCommit(
      IGraphConnection connection, IGraphDialect dialect, List<String> statements, Result result) {
    int executed = 0;
    List<String> inTransaction = new ArrayList<>();
    try {
      for (String cypher : statements) {
        if (dialect.isRequiringAutoCommit(cypher)) {
          executed += executeInTransaction(connection, inTransaction);
          inTransaction.clear();
          connection.execute(cypher, Map.of());
          executed++;
          if (isDetailed()) {
            logDetailed("Executed cypher statement in an auto-commit transaction: " + cypher);
          }
        } else {
          inTransaction.add(cypher);
        }
      }
      executed += executeInTransaction(connection, inTransaction);
    } catch (Exception e) {
      logError(
          "Error executing cypher statements, the statements before the error stay committed", e);
      fail(result);
    }
    return executed;
  }

  private int executeAutoCommit(
      IGraphConnection connection, List<String> statements, Result result) {
    int executed = 0;
    try {
      for (String cypher : statements) {
        connection.execute(cypher, Map.of());
        executed++;
        if (isDetailed()) {
          logDetailed("Executed cypher statement: " + cypher);
        }
      }
    } catch (Exception e) {
      logError("Error executing cypher statements...", e);
      fail(result);
    }
    return executed;
  }
}
