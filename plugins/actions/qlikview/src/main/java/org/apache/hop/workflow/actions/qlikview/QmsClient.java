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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Authenticator;
import java.net.HttpURLConnection;
import java.net.MalformedURLException;
import java.net.PasswordAuthentication;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.core.xml.XmlParserFactoryProducer;
import org.apache.hop.i18n.BaseMessages;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/**
 * Calls the EDX operations of the QlikView Management Service API (QMS API), a SOAP web service of
 * QlikView Server, through its {@code IQMS2} interface (QlikView 12.10 and later).
 *
 * <p>The QMS authenticates with Windows: the requests are sent with {@link HttpURLConnection}, the
 * only client of the JDK which answers the NTLM challenge, with the user name and the password of a
 * Windows account, on any OS. Every operation but {@code GetTimeLimitedServiceKey} needs a service
 * key in the header {@code X-Service-Key}: valid about one minute, a new one is asked for each
 * operation.
 *
 * <pre>{@code
 * QmsClient qms = new QmsClient("http://qlik:4799/QMS/Service", "DOMAIN\\hop", password, log);
 * String qdsId = qms.findDistributionServiceId();
 * String executionId = qms.triggerEdxTask(qdsId, "report.qvf", "passwordedx");
 * QmsClient.EdxStatus status = qms.getEdxTaskStatus(qdsId, executionId);
 * }</pre>
 */
public final class QmsClient {

  private static final Class<?> PKG = QmsClient.class;

  /** The XML namespace of the {@code IQMS2} interface. */
  public static final String NAMESPACE = "http://ws.qliktech.com/QMS/12/2/";

  private static final String SOAP_ACTION_PREFIX = NAMESPACE + "IQMS2/";

  private static final String ENVELOPE =
      """
      <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>\
      <%1$s xmlns="%2$s">%3$s</%1$s></s:Body></s:Envelope>""";

  private static final String ARRAYS_NAMESPACE =
      "http://schemas.microsoft.com/2003/10/Serialization/Arrays";

  private static final String SERVICE_KEY_HEADER = "X-Service-Key";

  /** The type of the QlikView Distribution Service in a ServiceInfo. */
  private static final String DISTRIBUTION_SERVICE = "QlikViewDistributionService";

  private static final int CONNECT_TIMEOUT_MILLIS = 30_000;

  private static final int READ_TIMEOUT_MILLIS = 120_000;

  /** The values of {@code TaskStatus} once the task has ended. */
  private static final Set<String> END_STATUSES = Set.of("Completed", "Warning", "Failed");

  private final URL url;

  /** The user name the QMS is called with. */
  private final String username;

  /** Answers the challenge of the QMS with the user name and the password. */
  private final Authenticator authenticator;

  private final ILogChannel log;

  /**
   * The status of an execution of an EDX task.
   *
   * @param taskStatus {@code Waiting}, {@code Running}, {@code Aborting}, {@code Completed}, {@code
   *     Warning} or {@code Failed}; null while the QDS doesn't know the execution yet
   * @param logFile the log file of the task on the Distribution Service, may be null
   */
  public record EdxStatus(String taskStatus, String logFile) {

    /**
     * Tells if the task has ended, whatever its result.
     *
     * @return true when the task is completed, with or without warning, or failed
     */
    public boolean isEnded() {
      return END_STATUSES.contains(taskStatus);
    }

    /**
     * Tells if the task has failed.
     *
     * @return true when the task has ended in failure
     */
    public boolean isFailed() {
      return "Failed".equals(taskStatus);
    }
  }

  /**
   * Creates a client of a QMS.
   *
   * @param url the URL of the service, {@code http://<host>:4799/QMS/Service} by default
   * @param username the Windows user, DOMAIN&#92;user
   * @param password the password of the user, not encrypted
   * @param log logs the answers of the QMS at the debug level
   * @throws HopException if the URL isn't valid or the user name is empty
   */
  public QmsClient(String url, String username, String password, ILogChannel log)
      throws HopException {
    try {
      this.url = URI.create(url).toURL();
    } catch (IllegalArgumentException | MalformedURLException e) {
      throw new HopException(BaseMessages.getString(PKG, "QmsClient.Error.Url", url), e);
    }
    this.username = StringUtils.trimToNull(username);
    if (this.username == null) {
      throw new HopException(BaseMessages.getString(PKG, "QmsClient.Error.Username", url));
    }
    this.authenticator =
        new WindowsAuthenticator(
            this.url.getHost(), this.username, StringUtils.defaultString(password));
    this.log = log;
  }

  /**
   * Gives the user name and the password to the Windows authentication of the QMS only: NTLM or
   * Negotiate, from the host of the QMS, never Basic or Digest, which would send the password in
   * clear over HTTP, nor a proxy. Its own instance per client keeps the authentication cache of the
   * JVM apart from the other users.
   */
  static final class WindowsAuthenticator extends Authenticator {

    private final String host;

    private final String username;

    private final char[] password;

    WindowsAuthenticator(String host, String username, String password) {
      this.host = host;
      this.username = username;
      this.password = password.toCharArray();
    }

    @Override
    protected PasswordAuthentication getPasswordAuthentication() {
      String scheme = getRequestingScheme();
      if (getRequestorType() != RequestorType.SERVER
          || !host.equalsIgnoreCase(getRequestingHost())
          || !("NTLM".equalsIgnoreCase(scheme) || "Negotiate".equalsIgnoreCase(scheme))) {
        return null;
      }
      return new PasswordAuthentication(username, password.clone());
    }
  }

  /**
   * Gives the URL of the QMS.
   *
   * @return the URL of the service
   */
  public String getUrl() {
    return url.toString();
  }

  /**
   * Tests the connection: asks the QMS for a service key, which needs the URL to be right and the
   * account to be a member of a QlikView group of the QMS host.
   *
   * @throws HopException if the QMS can't be called, refuses the account, or fails
   */
  public void testConnection() throws HopException {
    serviceKey();
  }

  /**
   * Finds the QlikView Distribution Service managed by the QMS. Needs the group {@code QlikView
   * Management API}, unlike the EDX operations. Some QMS leave it out of the services they list and
   * give it as a reload engine only: these are asked then.
   *
   * @return the id of the first distribution service
   * @throws HopException if the QMS has no distribution service, refuses the account, or fails
   */
  public String findDistributionServiceId() throws HopException {
    List<String> found = new ArrayList<>();
    try {
      // All the services, filtered here: the error then tells what the QMS knows
      String serviceKey = serviceKey();
      Element services = call("GetServices", "<serviceTypes>All</serviceTypes>", serviceKey);
      String id = distributionServiceId(services, true, found);
      if (id == null) {
        id = distributionServiceId(call("GetReloadEngineServices", "", serviceKey()), false, found);
      }
      if (id != null) {
        return id;
      }
    } catch (HopException e) {
      // Most often the account isn't in the group: tell how to do without it
      throw new HopException(
          BaseMessages.getString(PKG, "QmsClient.Error.GetServices", e.getMessage().trim()), e);
    }
    throw new HopException(
        BaseMessages.getString(
            PKG,
            "QmsClient.Error.NoDistributionService",
            username,
            found.isEmpty() ? "-" : String.join(", ", found)));
  }

  /**
   * The id of the first distribution service of a list of {@code ServiceInfo}, adding the others to
   * the services found.
   *
   * @param result the list
   * @param ofType true to keep only a service of the distribution type, false for any service
   * @param found the services that aren't a distribution service, as name (type)
   * @return the id, null if there is none
   */
  private static String distributionServiceId(Element result, boolean ofType, List<String> found) {
    NodeList services = result.getElementsByTagNameNS("*", "ServiceInfo");
    for (int i = 0; i < services.getLength(); i++) {
      Element service = (Element) services.item(i);
      String type = StringUtils.defaultString(text(service, "Type"));
      String id = text(service, "ID");
      // The type is a list of flags, separated by spaces
      if (id != null && (!ofType || Set.of(type.split("\s+")).contains(DISTRIBUTION_SERVICE))) {
        return id;
      }
      found.add(text(service, "Name") + " (" + type + ")");
    }
    return null;
  }

  /**
   * Starts an EDX task on the Distribution Service.
   *
   * @param qdsId the id of the distribution service
   * @param taskNameOrId the name or the id of the task, whose trigger is an EDX one
   * @param password the password of its EDX trigger, may be empty
   * @return the id of the execution started
   * @throws HopException if the task isn't started: not found, ambiguous, already running, no EDX
   *     trigger, wrong password, the QMS fails, or it answers without the id of the execution
   */
  public String triggerEdxTask(String qdsId, String taskNameOrId, String password)
      throws HopException {
    Element result =
        call(
            "TriggerEDXTask",
            element("qdsID", qdsId)
                + element("taskNameOrID", taskNameOrId)
                + element("password", password)
                + "<variableName/><variableValues xmlns:a=\""
                + ARRAYS_NAMESPACE
                + "\"/>",
            serviceKey());
    String startResult = text(result, "EDXTaskStartResult");
    if (!"Success".equals(startResult)) {
      throw new HopException(
          BaseMessages.getString(PKG, "QmsClient.Error.NotStarted", taskNameOrId, startResult));
    }
    String executionId = text(result, "ExecId");
    if (executionId == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "QmsClient.Error.NoExecutionId", taskNameOrId));
    }
    return executionId;
  }

  /**
   * Reads the status of an execution of an EDX task.
   *
   * @param qdsId the id of the distribution service
   * @param executionId the id returned by {@link #triggerEdxTask}
   * @return its status
   * @throws HopException if the QMS fails
   */
  public EdxStatus getEdxTaskStatus(String qdsId, String executionId) throws HopException {
    Element result =
        call(
            "GetEDXTaskStatus",
            element("qdsID", qdsId) + element("executionID", executionId),
            serviceKey());
    return new EdxStatus(text(result, "TaskStatus"), text(result, "LogFileFullPath"));
  }

  /** A new service key, to send with the next operation. */
  private String serviceKey() throws HopException {
    return StringUtils.trimToNull(call("GetTimeLimitedServiceKey", "", null).getTextContent());
  }

  /**
   * Calls an operation of the QMS.
   *
   * @return the result element of the answer, {@code <operation>Result}
   */
  private Element call(String operation, String parameters, String serviceKey) throws HopException {
    byte[] answer;
    int status;
    try {
      HttpURLConnection connection = open(operation, serviceKey);
      try (OutputStream out = connection.getOutputStream()) {
        out.write(ENVELOPE.formatted(operation, NAMESPACE, parameters).getBytes(UTF_8));
      }
      status = connection.getResponseCode();
      if (status == HttpURLConnection.HTTP_UNAUTHORIZED) {
        throw unauthorized();
      }
      answer = read(connection, status);
    } catch (IOException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "QmsClient.Error.Call", operation, url), e);
    }
    if (log.isDebug()) {
      log.logDebug(operation + ": HTTP " + status + " " + new String(answer, UTF_8));
    }
    return result(operation, status, answer);
  }

  /** A POST request of an operation, with the service key when there is one. */
  private HttpURLConnection open(String operation, String serviceKey) throws IOException {
    HttpURLConnection connection = (HttpURLConnection) url.openConnection();
    connection.setAuthenticator(authenticator);
    connection.setRequestMethod("POST");
    connection.setConnectTimeout(CONNECT_TIMEOUT_MILLIS);
    connection.setReadTimeout(READ_TIMEOUT_MILLIS);
    // Not streamed: the body is sent again after the NTLM challenge
    connection.setDoOutput(true);
    connection.setRequestProperty("Content-Type", "text/xml; charset=utf-8");
    connection.setRequestProperty("SOAPAction", "\"" + SOAP_ACTION_PREFIX + operation + "\"");
    if (serviceKey != null) {
      connection.setRequestProperty(SERVICE_KEY_HEADER, serviceKey);
    }
    return connection;
  }

  /** The QMS refused the account: tells how to fix it. */
  private HopException unauthorized() {
    return new HopException(
        BaseMessages.getString(PKG, "QmsClient.Error.Unauthorized", url, username));
  }

  /** The body of the answer, of an error included, empty when there is none. */
  private static byte[] read(HttpURLConnection connection, int status) throws IOException {
    try (InputStream in =
        status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
      return in == null ? new byte[0] : in.readAllBytes();
    }
  }

  /**
   * The result element of an answer, {@code <operation>Result}.
   *
   * @throws HopException if the answer is a SOAP fault, an HTTP error, or has no result
   */
  private Element result(String operation, int status, byte[] answer) throws HopException {
    Document document = status >= 400 && answer.length == 0 ? null : parse(answer);
    String fault = document == null ? null : text(document.getDocumentElement(), "faultstring");
    if (fault != null) {
      throw new HopException(
          BaseMessages.getString(PKG, "QmsClient.Error.Fault", operation, fault));
    }
    if (status >= 300 || document == null) {
      throw new HopException(
          BaseMessages.getString(PKG, "QmsClient.Error.Http", operation, url, status));
    }
    Element result = first(document.getDocumentElement(), operation + "Result");
    if (result == null) {
      throw new HopException(BaseMessages.getString(PKG, "QmsClient.Error.Answer", operation, url));
    }
    return result;
  }

  /** Parses an answer with the secure parser of Hop, so that it can't read local files. */
  private static Document parse(byte[] answer) throws HopException {
    try {
      DocumentBuilderFactory factory = XmlParserFactoryProducer.createSecureDocBuilderFactory();
      factory.setNamespaceAware(true);
      return factory.newDocumentBuilder().parse(new ByteArrayInputStream(answer));
    } catch (Exception e) {
      throw new HopException(BaseMessages.getString(PKG, "QmsClient.Error.Parse"), e);
    }
  }

  /** The first descendant element of this local name, whatever its namespace. */
  private static Element first(Element parent, String localName) {
    NodeList nodes = parent.getElementsByTagNameNS("*", localName);
    return nodes.getLength() == 0 ? null : (Element) nodes.item(0);
  }

  /** The text of the first descendant element of this local name, null when missing or empty. */
  private static String text(Element parent, String localName) {
    Element element = first(parent, localName);
    return element == null ? null : StringUtils.trimToNull(element.getTextContent());
  }

  /** An element of the default namespace, its value escaped, empty when the value is. */
  private static String element(String name, String value) {
    return XmlHandler.addTagValue(name, value, false);
  }
}
