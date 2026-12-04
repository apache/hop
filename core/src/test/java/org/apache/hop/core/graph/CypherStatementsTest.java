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

package org.apache.hop.core.graph;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class CypherStatementsTest {

  @Test
  void statementsCommittingThemselves() {
    assertTrue(
        CypherStatements.isCommittingItself(
            "MATCH (n:Person) CALL (n) { SET n.processed = true } IN TRANSACTIONS OF 10 ROWS"));
    assertTrue(
        CypherStatements.isCommittingItself(
            "MATCH (n:Person) CALL { WITH n SET n.processed = true } IN TRANSACTIONS"));
    assertTrue(CypherStatements.isCommittingItself("call () {\n  create (:A)\n}\nin transactions"));
    assertTrue(
        CypherStatements.isCommittingItself(
            "UNWIND $rows AS row CALL (*) { MERGE (p:Person {id: row.id}) }"
                + " IN 4 CONCURRENT TRANSACTIONS OF 1000 ROWS ON ERROR CONTINUE"));
    assertTrue(
        CypherStatements.isCommittingItself(
            "// batches\nCALL () { CREATE (:A {text: '}'}) } /* of rows */ IN TRANSACTIONS"));
    assertTrue(
        CypherStatements.isCommittingItself(
            "USING PERIODIC COMMIT 500 LOAD CSV FROM 'file:///a.csv' AS line CREATE (:A)"));
  }

  @Test
  void statementsRunningInATransaction() {
    assertFalse(CypherStatements.isCommittingItself(null));
    assertFalse(CypherStatements.isCommittingItself("SHOW INDEXES"));
    assertFalse(CypherStatements.isCommittingItself("MATCH (n) CALL (n) { SET n.x = 1 } RETURN n"));
    assertFalse(CypherStatements.isCommittingItself("CALL db.labels() YIELD label RETURN label"));
    assertFalse(
        CypherStatements.isCommittingItself(
            "MATCH (n) WHERE n.note = 'CALL { } IN TRANSACTIONS' RETURN n"));
    assertFalse(
        CypherStatements.isCommittingItself("// CALL () { } IN TRANSACTIONS\nMATCH (n) RETURN n"));
    assertFalse(
        CypherStatements.isCommittingItself("MATCH (n:`CALL {} IN TRANSACTIONS`) RETURN n"));
  }

  @Test
  void literalsAndCommentsAreBlanked() {
    String statement = "MATCH (n {a: 'x}'}) // c\nRETURN `n` /* d */";
    String blanked = CypherStatements.blankLiteralsAndComments(statement);
    assertEquals(statement.length(), blanked.length());
    assertEquals("MATCH (n {a:     })     \nRETURN            ", blanked);
  }
}
