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

package org.apache.hop.workflow.actions.qlikview;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.Authenticator.RequestorType;
import java.net.PasswordAuthentication;
import java.net.URI;
import java.net.URL;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.i18n.BaseMessages;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Calls a fake QMS answering as the QMS API documents its EDX operations. */
class QmsClientTest {

  private static final String QDS = "4ce9e5d9-0b8f-4c2a-9a4c-2f2d2a6c1e01";

  private static final String EXECUTION = "b1f1c6a2-7d3e-4f55-8a51-0e6f2c9d7a10";

  private static final String TASK = "Folder/Report.qvf";

  private Server server;

  private QmsClient qms;

  /** The operations called, with their service key: {@code operation key}. */
  private final List<String> calls = new ArrayList<>();

  /** The bodies of the requests. */
  private final List<String> requests = new ArrayList<>();

  /** What the next TriggerEDXTask answers. */
  private String startResult = "Success";

  /** The id of the execution TriggerEDXTask answers, none when null. */
  private String executionId = EXECUTION;

  /** Whether the QMS lists a distribution service. */
  private boolean distributionService = true;

  /** Whether the QMS gives a reload engine. */
  private boolean reloadEngine = true;

  /** The authentication the QMS asks for, none when null: it never accepts the answer. */
  private String authScheme;

  /** The Authorization headers received. */
  private final List<String> authorizations = new ArrayList<>();

  private int port;

  /** The statuses GetEDXTaskStatus answers, the last one repeated. */
  private final Deque<String> statuses = new ArrayDeque<>(List.of("Waiting", "Running"));

  @BeforeAll
  static void initHop() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void startQms() throws Exception {
    server = new Server(0);
    ServletContextHandler context = new ServletContextHandler("/");
    context.addServlet(new ServletHolder(new FakeQms()), "/QMS/Service");
    server.setHandler(context);
    server.start();
    port = ((ServerConnector) server.getConnectors()[0]).getLocalPort();
    qms = new QmsClient(url(), "DOMAIN\\hop", "secret", new LogChannel("test"));
  }

  @AfterEach
  void stopQms() throws Exception {
    server.stop();
  }

  @Test
  void aTaskIsStartedThenFollowedToItsEndWithANewServiceKeyEachTime() throws Exception {
    assertEquals(QDS, qms.findDistributionServiceId());
    assertEquals(EXECUTION, qms.triggerEdxTask(QDS, TASK, "EDX & co"));
    statuses.addLast("Completed");

    assertTrue(
        ActionQlikView.waitForEnd(
            qms, QDS, EXECUTION, TASK, 1, () -> false, new LogChannel("test")));

    assertEquals(
        List.of(
            "GetTimeLimitedServiceKey null",
            "GetServices key1",
            "GetTimeLimitedServiceKey null",
            "TriggerEDXTask key2"),
        calls.subList(0, 4));
    assertTrue(requests.get(3).contains("<taskNameOrID>Folder/Report.qvf</taskNameOrID>"));
    assertTrue(requests.get(3).contains("<password>EDX &amp; co</password>"));
    assertTrue(requests.get(1).contains("<serviceTypes>All</serviceTypes>"));
    assertTrue(requests.get(3).contains("xmlns=\"" + QmsClient.NAMESPACE + "\""));
  }

  @Test
  void theReloadEngineIsTakenWhenNoServiceIsADistributionService() throws Exception {
    distributionService = false;

    assertEquals(QDS, qms.findDistributionServiceId());
    assertTrue(calls.contains("GetReloadEngineServices key2"));
  }

  @Test
  void theServicesListedAreToldWhenNoneIsADistributionService() {
    distributionService = false;
    reloadEngine = false;

    HopException e = assertThrows(HopException.class, () -> qms.findDistributionServiceId());

    assertTrue(e.getMessage().contains("QMS@qlik (QlikViewManagementService)"));
    assertTrue(e.getMessage().contains("DOMAIN\\hop"));
  }

  @Test
  void theConnectionIsTestedByAskingAServiceKey() throws Exception {
    qms.testConnection();

    assertEquals(List.of("GetTimeLimitedServiceKey null"), calls);
  }

  @Test
  void anInvalidUrlIsRefusedAtOnce() {
    LogChannel log = new LogChannel("test");

    for (String url : List.of("localhost:4799/QMS/Service", "http://qlik :4799/QMS/Service")) {
      String message =
          assertThrows(HopException.class, () -> new QmsClient(url, "DOMAIN\\hop", "", log))
              .getMessage();
      assertTrue(message.contains("The URL of the QMS '" + url + "' isn't valid"), message);
    }
  }

  @Test
  void aUserIsRequired() {
    LogChannel log = new LogChannel("test");

    for (String username : Arrays.asList(null, "", " ")) {
      String message =
          assertThrows(HopException.class, () -> new QmsClient(url(), username, "secret", log))
              .getMessage();
      assertTrue(message.contains("is called without a user name"), message);
    }
  }

  @Test
  void theUserAnswersTheNtlmChallengeOfTheQms() throws Exception {
    authScheme = "NTLM";
    QmsClient user = new QmsClient(url(), "DOMAIN\\hop", "secret", new LogChannel("test"));

    // This fake QMS never sends the NTLM challenge, so the handshake stops after the first message
    assertThrows(HopException.class, user::testConnection);

    assertFalse(authorizations.isEmpty());
    assertTrue(
        authorizations.stream().allMatch(a -> a.startsWith("NTLM ")), authorizations::toString);
  }

  @Test
  void thePasswordIsNeverSentInClear() throws Exception {
    authScheme = "Basic realm=\"QMS\"";
    QmsClient user = new QmsClient(url(), "DOMAIN\\hop", "secret", new LogChannel("test"));

    String message = assertThrows(HopException.class, user::testConnection).getMessage();

    assertEquals(List.of(), authorizations);
    assertTrue(message.contains("refused user DOMAIN\\hop (HTTP 401)"), message);
  }

  @Test
  void theUserIsGivenToTheWindowsAuthenticationOfTheQmsOnly() throws Exception {
    QmsClient.WindowsAuthenticator authenticator =
        new QmsClient.WindowsAuthenticator("qlik", "DOMAIN\\hop", "secret");
    URL qms = URI.create("http://qlik:4799/QMS/Service").toURL();

    PasswordAuthentication ntlm =
        authenticator.requestPasswordAuthenticationInstance(
            "qlik", null, 4799, "http", "", "NTLM", qms, RequestorType.SERVER);
    assertEquals("DOMAIN\\hop", ntlm.getUserName());
    assertEquals("secret", new String(ntlm.getPassword()));
    assertNotNull(
        authenticator.requestPasswordAuthenticationInstance(
            "QLIK", null, 4799, "http", "", "Negotiate", qms, RequestorType.SERVER));

    assertNull(
        authenticator.requestPasswordAuthenticationInstance(
            "qlik", null, 4799, "http", "QMS", "Basic", qms, RequestorType.SERVER));
    assertNull(
        authenticator.requestPasswordAuthenticationInstance(
            "other", null, 4799, "http", "", "NTLM", qms, RequestorType.SERVER));
    assertNull(
        authenticator.requestPasswordAuthenticationInstance(
            "qlik", null, 8080, "http", "", "NTLM", qms, RequestorType.PROXY));
  }

  @Test
  void theMessagesShowTheirBackslashes() {
    assertTrue(
        BaseMessages.getString(QlikViewConnection.class, "QlikViewConnection.Username.Tooltip")
            .contains("DOMAIN\\user"));
    assertTrue(
        BaseMessages.getString(QlikViewConnection.class, "QlikViewConnection.QdsId.Tooltip")
            .contains("C:\\ProgramData\\QlikTech\\ManagementService\\QVPR\\DSCluster.xml"));
  }

  private String url() {
    return "http://localhost:" + port + "/QMS/Service";
  }

  @Test
  void aFailedTaskFailsTheWait() throws Exception {
    statuses.addLast("Failed");

    assertFalse(
        ActionQlikView.waitForEnd(
            qms, QDS, EXECUTION, TASK, 1, () -> false, new LogChannel("test")));
  }

  @Test
  void aTaskEndedWithWarningsEndsTheWaitWithoutFailing() throws Exception {
    statuses.addLast("Running");
    statuses.addLast("Warning");

    assertTrue(
        ActionQlikView.waitForEnd(
            qms, QDS, EXECUTION, TASK, 1, () -> false, new LogChannel("test")));
  }

  @Test
  void aStoppedWorkflowStopsTheWait() throws Exception {
    assertFalse(
        ActionQlikView.waitForEnd(
            qms, QDS, EXECUTION, TASK, 1, () -> true, new LogChannel("test")));
  }

  @Test
  void theDistributionServiceIsIdentifiedByAGuidNotByAName() {
    assertTrue(ActionQlikView.isGuid(QDS));
    assertTrue(ActionQlikView.isGuid("{" + QDS.toUpperCase() + "}"));
    assertFalse(ActionQlikView.isGuid("QMS"));
    assertFalse(ActionQlikView.isGuid(QDS + "0"));
  }

  @Test
  void aTaskNotStartedOrAFaultIsAnError() {
    startResult = "NoEDXTriggerFound";
    assertTrue(
        assertThrows(HopException.class, () -> qms.triggerEdxTask(QDS, TASK, "wrong"))
            .getMessage()
            .contains("QlikView task 'Folder/Report.qvf' isn't started: NoEDXTriggerFound"));

    assertTrue(
        assertThrows(HopException.class, () -> qms.getEdxTaskStatus("fault", EXECUTION))
            .getMessage()
            .contains("The QMS refused GetEDXTaskStatus: Access denied"));
  }

  @Test
  void aTaskStartedWithoutAnExecutionIdIsAnError() {
    executionId = null;

    assertTrue(
        assertThrows(HopException.class, () -> qms.triggerEdxTask(QDS, TASK, ""))
            .getMessage()
            .contains("QlikView task 'Folder/Report.qvf' without giving the id of its execution"));
  }

  /** Answers the EDX operations by their SOAP action, as the QMS does. */
  private final class FakeQms extends HttpServlet {

    @Override
    protected void doPost(HttpServletRequest request, HttpServletResponse response)
        throws IOException {
      if (authScheme != null) {
        String authorization = request.getHeader("Authorization");
        if (authorization != null) {
          authorizations.add(authorization);
        }
        response.setHeader("WWW-Authenticate", authScheme);
        response.sendError(HttpServletResponse.SC_UNAUTHORIZED);
        return;
      }
      String action = request.getHeader("SOAPAction");
      String operation = action.substring(action.lastIndexOf('/') + 1, action.length() - 1);
      String body = new String(request.getInputStream().readAllBytes(), UTF_8);
      calls.add(operation + " " + request.getHeader("X-Service-Key"));
      requests.add(body);
      if (!action.equals("\"" + QmsClient.NAMESPACE + "IQMS2/" + operation + "\"")) {
        response.sendError(HttpServletResponse.SC_BAD_REQUEST);
        return;
      }
      String data = "xmlns:a=\"http://schemas.datacontract.org/2004/07/PIX.QMSAPI.DataObjects\"";
      String result =
          switch (operation) {
            case "GetTimeLimitedServiceKey" -> "key" + (calls.size() / 2 + 1);
            case "GetServices" ->
                "<a:ServiceInfo><a:ID>11111111-2222-3333-4444-555555555555</a:ID>"
                    + "<a:Name>QMS@qlik</a:Name><a:Type>QlikViewManagementService</a:Type>"
                    + "</a:ServiceInfo>"
                    + (distributionService
                        ? "<a:ServiceInfo><a:Address>http://qlik:4720/QDS/Service</a:Address><a:ID>"
                            + QDS
                            + "</a:ID><a:Name>QDS@qlik</a:Name>"
                            + "<a:Type>QlikViewDistributionService</a:Type></a:ServiceInfo>"
                        : "");
            case "GetReloadEngineServices" ->
                reloadEngine
                    ? "<a:ServiceInfo><a:ID>"
                        + QDS
                        + "</a:ID><a:Name>QDS@qlik</a:Name>"
                        + "<a:Type>QlikViewDistributionService</a:Type></a:ServiceInfo>"
                    : "";
            case "TriggerEDXTask" ->
                "<a:EDXTaskStartResult>"
                    + startResult
                    + "</a:EDXTaskStartResult>"
                    + (executionId == null ? "" : "<a:ExecId>" + executionId + "</a:ExecId>");
            default -> {
              if (body.contains("<qdsID>fault</qdsID>")) {
                yield null;
              }
              String status = statuses.size() > 1 ? statuses.removeFirst() : statuses.getFirst();
              yield "<a:TaskStatus>"
                  + status
                  + "</a:TaskStatus><a:LogFileFullPath>C:\\QDS\\log.txt</a:LogFileFullPath>";
            }
          };
      String answer =
          result == null
              ? "<s:Fault><faultcode>s:Client</faultcode>"
                  + "<faultstring>Access denied</faultstring></s:Fault>"
              : "<"
                  + operation
                  + "Response xmlns=\""
                  + QmsClient.NAMESPACE
                  + "\"><"
                  + operation
                  + "Result "
                  + data
                  + ">"
                  + result
                  + "</"
                  + operation
                  + "Result></"
                  + operation
                  + "Response>";
      response.setStatus(result == null ? 500 : 200);
      response.setContentType("text/xml; charset=utf-8");
      response
          .getOutputStream()
          .write(
              ("<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body>"
                      + answer
                      + "</s:Body></s:Envelope>")
                  .getBytes(UTF_8));
    }
  }
}
