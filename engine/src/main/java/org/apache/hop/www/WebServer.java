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

package org.apache.hop.www;

import jakarta.servlet.Servlet;
import java.awt.GraphicsEnvironment;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.lifecycle.HopLifecycle;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.plugins.HopServerPluginType;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.security.CrossSitePolicy;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.server.HopServerMeta;
import org.apache.hop.www.api.HopApiApplication;
import org.apache.hop.www.api.HopServerApiContext;
import org.eclipse.jetty.ee11.servlet.DefaultServlet;
import org.eclipse.jetty.ee11.servlet.ServletContextHandler;
import org.eclipse.jetty.ee11.servlet.ServletHolder;
import org.eclipse.jetty.ee11.servlet.security.ConstraintMapping;
import org.eclipse.jetty.ee11.servlet.security.ConstraintSecurityHandler;
import org.eclipse.jetty.http.HttpVersion;
import org.eclipse.jetty.security.Authenticator;
import org.eclipse.jetty.security.Constraint;
import org.eclipse.jetty.security.HashLoginService;
import org.eclipse.jetty.security.PropertyUserStore;
import org.eclipse.jetty.security.UserStore;
import org.eclipse.jetty.security.jaas.JAASLoginService;
import org.eclipse.jetty.server.Connector;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.HttpConfiguration;
import org.eclipse.jetty.server.HttpConnectionFactory;
import org.eclipse.jetty.server.LowResourceMonitor;
import org.eclipse.jetty.server.NetworkConnectionLimit;
import org.eclipse.jetty.server.SecureRequestCustomizer;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.server.SslConnectionFactory;
import org.eclipse.jetty.server.handler.ContextHandler;
import org.eclipse.jetty.server.handler.ContextHandlerCollection;
import org.eclipse.jetty.server.handler.ResourceHandler;
import org.eclipse.jetty.util.resource.Resource;
import org.eclipse.jetty.util.resource.ResourceFactory;
import org.eclipse.jetty.util.security.Password;
import org.eclipse.jetty.util.ssl.SslContextFactory;
import org.glassfish.jersey.servlet.ServletContainer;

public class WebServer {

  public static final int DEFAULT_PORT = 80;
  private static final int DEFAULT_DETECTION_TIMER = 20000;
  private static final Class<?> PKG = WebServer.class;
  public static final String CONST_WEB_SERVER_LOG_CONFIG_OPTIONS = "WebServer.Log.ConfigOptions";
  @Getter @Setter private ILogChannel log;

  /** value of variables */
  @Setter @Getter private IVariables variables;

  @Getter @Setter private Server server;
  @Getter @Setter private PipelineMap pipelineMap;
  @Setter @Getter private WorkflowMap workflowMap;

  /** the hostname */
  @Setter @Getter private String hostname;

  @Setter @Getter private int port;

  private String passwordFile;

  private final SslConfiguration sslConfig;

  /**
   * Which browser requests are accepted. Applied centrally in {@link #start()} by a {@link
   * CrossSiteRequestHandler} wrapped around every context.
   */
  @Setter @Getter private CrossSitePolicy crossSitePolicy = CrossSitePolicy.SAME_SITE;

  private HopLifecycle.Owner lifecycleOwner;

  public WebServer(
      ILogChannel log,
      PipelineMap pipelineMap,
      WorkflowMap workflowMap,
      String hostname,
      int port,
      String passwordFile)
      throws Exception {
    this(log, pipelineMap, workflowMap, hostname, port, passwordFile, null);
  }

  public WebServer(
      ILogChannel log,
      PipelineMap pipelineMap,
      WorkflowMap workflowMap,
      String hostname,
      int port,
      String passwordFile,
      SslConfiguration sslConfig)
      throws Exception {
    this.log = log;
    this.pipelineMap = pipelineMap;
    this.workflowMap = workflowMap;
    if (pipelineMap != null) {
      variables = pipelineMap.getHopServerConfig().getVariables();
    } else if (workflowMap != null) {
      variables = workflowMap.getHopServerConfig().getVariables();
    } else {
      variables = Variables.getADefaultVariableSpace();
    }
    this.hostname = hostname;
    this.port = port;
    this.passwordFile = passwordFile;
    this.sslConfig = sslConfig;
  }

  public WebServer(
      ILogChannel log, PipelineMap pipelineMap, WorkflowMap workflowMap, String hostname, int port)
      throws Exception {
    this(log, pipelineMap, workflowMap, hostname, port, null, null);
  }

  /** Start the web server. This method is idempotent: a started server is not started again. */
  public synchronized void start() throws Exception {
    if (server != null && (server.isStarting() || server.isStarted())) {
      return;
    }

    server = new Server();
    HopServerMeta hopServer = pipelineMap.getHopServerConfig().getHopServer();
    String webAppPath = resolveWebAppPath(hopServer);

    // Every servlet context, the static resources and the JSON API.
    ContextHandlerCollection contexts = createContexts();

    Handler innerHandler;

    if (hopServer.isEnableAuth()) {
      Constraint.Builder constraintBuilder =
          new Constraint.Builder()
              .name(Authenticator.BASIC_AUTH)
              .authorization(Constraint.Authorization.SPECIFIC_ROLE)
              .transport(Constraint.Transport.ANY);

      ConstraintSecurityHandler securityHandler = new ConstraintSecurityHandler();
      securityHandler.setAuthenticator(LoginEncoding.authenticator());

      // basic authentication
      if (System.getProperty("loginmodulename") != null
          && System.getProperty("java.security.auth.login.config") != null) {
        constraintBuilder.roles("*");
        JAASLoginService jaasLoginService = new JAASLoginService("Hop");
        jaasLoginService.setLoginModuleName(System.getProperty("loginmodulename"));
        securityHandler.setLoginService(jaasLoginService);
      } else {
        constraintBuilder.roles("default");
        HashLoginService hashLoginService;
        if (!Utils.isEmpty(hopServer.getPassword())) {
          hashLoginService = new HashLoginService("Hop");
          UserStore userStore = new UserStore();
          userStore.addUser(
              LoginEncoding.decode(hopServer.getUsername()),
              new Password(LoginEncoding.decode(hopServer.getPassword())),
              new String[] {"default"});
          hashLoginService.setUserStore(userStore);
        } else {
          if (Utils.isEmpty(passwordFile)) {
            passwordFile = Const.getHopLocalServerPasswordFile();
          }
          hashLoginService = new HashLoginService("Hop");
          PropertyUserStore userStore = LoginEncoding.userStore();
          userStore.setConfig(ResourceFactory.of(server).newResource(passwordFile));
          hashLoginService.setUserStore(userStore);
        }
        securityHandler.setLoginService(hashLoginService);
      }

      ConstraintMapping constraintMapping = new ConstraintMapping();
      constraintMapping.setPathSpec("/*");
      constraintMapping.setConstraint(constraintBuilder.build());
      securityHandler.setConstraintMappings(new ConstraintMapping[] {constraintMapping});

      ResourceHandler resourceHandler = new ResourceHandler();
      resourceHandler.setBaseResourceAsString("temp");

      securityHandler.setHandler(new Handler.Sequence(resourceHandler, contexts));
      innerHandler = securityHandler;
      log.logBasic("Hop Server: Basic authentication is ENABLED");
    } else {
      ResourceHandler resourceHandler = new ResourceHandler();
      resourceHandler.setBaseResourceAsString("temp");

      innerHandler = new Handler.Sequence(resourceHandler, contexts);
      log.logBasic("Hop Server: Basic authentication is DISABLED (enableAuth=false)");
    }

    // Keep cross-site browser requests away from the servlets, the static resources and the JSON
    // API alike, whether or not authentication was enabled above.
    Handler handler;
    if (crossSitePolicy == CrossSitePolicy.OFF) {
      log.logBasic(BaseMessages.getString(PKG, "WebServer.Log.CrossSiteCheckDisabled"));
      handler = innerHandler;
    } else {
      log.logBasic(
          BaseMessages.getString(PKG, "WebServer.Log.CrossSitePolicy", crossSitePolicy.getCode()));
      handler = new CrossSiteRequestHandler(innerHandler, crossSitePolicy, log);
    }

    // Publish everything under the web app path too, in front of every other check so they all
    // see the same paths.
    if (!webAppPath.isEmpty()) {
      log.logBasic(BaseMessages.getString(PKG, "WebServer.Log.WebAppPath", webAppPath));
      handler = new WebAppPathHandler(handler, webAppPath, getServedSegments(contexts));
    }

    final var owner = HopLifecycle.openOwner(HopLifecycle.OWNER_WEB_SERVER);
    lifecycleOwner = owner;
    server.setHandler(ServerRequestObservation.wrap(handler, log, owner));

    // Setup timeout to allow graceful timeout of server components
    server.setStopTimeout(1000L);

    // Start execution
    try {
      createListeners();
      server.start();
    } catch (Exception | Error failure) {
      owner.close();
      throw failure;
    }
  }

  private ContextHandlerCollection createContexts() throws HopPluginException {
    ContextHandlerCollection contexts = new ContextHandlerCollection();

    // Root
    ServletContextHandler root =
        new ServletContextHandler(GetRootServlet.CONTEXT_PATH, ServletContextHandler.SESSIONS);
    contexts.addHandler(root);
    GetRootServlet rootServlet = new GetRootServlet();
    // Gives the root page the server configuration, for the web app path in its links.
    rootServlet.setup(pipelineMap, workflowMap);
    rootServlet.setJettyMode(true);

    boolean graphicsEnvironment = supportGraphicEnvironment();
    PluginRegistry pluginRegistry = PluginRegistry.getInstance();
    List<IPlugin> plugins = pluginRegistry.getPlugins(HopServerPluginType.class);
    for (IPlugin plugin : plugins) {
      IHopServerPlugin servlet = pluginRegistry.loadClass(plugin, IHopServerPlugin.class);
      servlet.setup(pipelineMap, workflowMap);
      servlet.setJettyMode(true);
      HopServerPluginPermissions.register(servlet, log);

      ServletContextHandler servletContext =
          new ServletContextHandler(getContextPath(servlet), ServletContextHandler.SESSIONS);
      // Without this setting, Jetty may issue a 301 redirect when the request URL
      // does not exactly match the servlet context path (e.g. missing trailing "/")
      // servlet as /hop/foo -> /hop/foo/ (see Jetty ContextHandler#setAllowNullPathInContext).
      servletContext.setAllowNullPathInContext(true);
      contexts.addHandler(servletContext);
      ServletHolder servletHolder = new ServletHolder((Servlet) servlet);
      servletContext.addServlet(servletHolder, "/*");
      servletContext.setAttribute("GraphicsEnvironment", graphicsEnvironment);
    }

    // Shutdown servlet, used to gracefully stop the Hop server over HTTP.
    ServletContextHandler shutdownContext =
        new ServletContextHandler(ShutdownServlet.CONTEXT_PATH, ServletContextHandler.SESSIONS);
    shutdownContext.setAllowNullPathInContext(true);
    contexts.addHandler(shutdownContext);
    ShutdownServlet shutdownServlet = new ShutdownServlet();
    shutdownServlet.setup(pipelineMap, workflowMap);
    shutdownServlet.setJettyMode(true);
    shutdownContext.addServlet(new ServletHolder(shutdownServlet), "/*");

    // JSON API (JAX-RS/Jersey). Added inside this collection so it sits behind the same
    // security constraint as every servlet above it.
    ServletContextHandler apiContext =
        new ServletContextHandler(HopApiApplication.CONTEXT_PATH, ServletContextHandler.SESSIONS);
    apiContext.setAllowNullPathInContext(true);
    contexts.addHandler(apiContext);
    ServletHolder apiHolder =
        new ServletHolder(
            "hop-api",
            new ServletContainer(
                new HopApiApplication(new HopServerApiContext(pipelineMap, workflowMap, log))));
    apiHolder.setInitOrder(1);
    apiContext.addServlet(apiHolder, "/*");

    // Static resources
    ServletHolder staticHolder = new ServletHolder("static", DefaultServlet.class);
    // baseResource maps to the path relative to where hop-server is started
    Resource staticResource = ResourceFactory.of(server).newResource("static/");
    root.setInitParameter(DefaultServlet.CONTEXT_INIT + "baseResource", staticResource.toString());
    root.setInitParameter(DefaultServlet.CONTEXT_INIT + "dirAllowed", "true");
    root.setInitParameter(DefaultServlet.CONTEXT_INIT + "pathInfoOnly", "true");
    root.addServlet(staticHolder, "/static/*");

    root.addServlet(new ServletHolder(rootServlet), "/*");
    return contexts;
  }

  public String getContextPath(IHopServerPlugin servlet) {
    return servlet.getContextPath();
  }

  /**
   * The path the server is published under besides the root: the variable resolved {@code
   * webAppName} of the server configuration, such as {@code /myapp}.
   *
   * <p>A web app name that is not a plain URL path is logged and ignored: servers used to start
   * with any web app name, which they did not use.
   *
   * @param hopServer the server configuration
   * @return the web app path, or an empty string when no (valid) web app name is set
   */
  String resolveWebAppPath(HopServerMeta hopServer) {
    String webAppName = hopServer == null ? null : hopServer.getWebAppName();
    if (variables != null) {
      webAppName = variables.resolve(webAppName);
    }
    try {
      return WebAppPath.of(webAppName);
    } catch (IllegalArgumentException e) {
      log.logError(BaseMessages.getString(PKG, "WebServer.Error.InvalidWebAppName", webAppName));
      return "";
    }
  }

  /**
   * The first path segments the contexts serve, such as {@code hop}, {@code shutdown} and {@code
   * static} (served by the root context).
   */
  private static Set<String> getServedSegments(ContextHandlerCollection contexts) {
    Set<String> segments = new HashSet<>();
    segments.add(StatusServletUtils.STATIC_PATH.substring(1));
    for (Handler handler : contexts.getHandlers()) {
      if (handler instanceof ContextHandler contextHandler) {
        String contextPath = contextHandler.getContextPath();
        if (contextPath != null && contextPath.length() > 1) {
          int end = contextPath.indexOf('/', 1);
          segments.add(end < 0 ? contextPath.substring(1) : contextPath.substring(1, end));
        }
      }
    }
    return segments;
  }

  public void join() throws InterruptedException {
    server.join();
  }

  /** Stop the web server. This method is idempotent: a stopped server is not stopped again. */
  public synchronized void stop() {
    if (server == null || server.isStopping() || server.isStopped()) {
      return;
    }

    log.logBasic(BaseMessages.getString(PKG, "WebServer.Log.ShuttingDown"));

    try {
      // Stop the server...
      //
      server.stop();
    } catch (Exception e) {
      log.logError(
          BaseMessages.getString(PKG, "WebServer.Error.FailedToStop.Title"),
          BaseMessages.getString(PKG, "WebServer.Error.FailedToStop.Msg", "" + e));
    } finally {
      // The Jetty stop may have thrown; the host resources (telemetry SDKs, exporters) still get
      // their flush/close so nothing is left behind in a shared JVM.
      if (lifecycleOwner != null) {
        lifecycleOwner.close();
      }
    }
  }

  private void createListeners() {

    ServerConnector connector = getConnector();

    setupJettyOptions(connector);
    connector.setPort(port);
    connector.setHost(hostname);
    connector.setName(BaseMessages.getString(PKG, "WebServer.Log.HopHTTPListener", hostname));
    log.logBasic(BaseMessages.getString(PKG, "WebServer.Log.CreateListener", hostname, "" + port));

    server.setConnectors(new Connector[] {connector});
  }

  private ServerConnector getConnector() {
    if (sslConfig != null) {
      log.logBasic(BaseMessages.getString(PKG, "WebServer.Log.SslModeUsing"));

      HttpConfiguration httpConfig = new HttpConfiguration();
      httpConfig.setSecureScheme("https");
      httpConfig.setSecurePort(port);

      String keyStorePassword =
          Encr.decryptPasswordOptionallyEncrypted(sslConfig.getKeyStorePassword());
      String keyPassword = Encr.decryptPasswordOptionallyEncrypted(sslConfig.getKeyPassword());

      SslContextFactory.Server factory = new SslContextFactory.Server();
      factory.setKeyStorePath(sslConfig.getKeyStore());
      factory.setKeyStorePassword(keyStorePassword);
      factory.setKeyManagerPassword(keyPassword);
      factory.setKeyStoreType(sslConfig.getKeyStoreType());
      factory.setTrustStorePath(sslConfig.getKeyStore());
      factory.setTrustStorePassword(keyStorePassword);

      HttpConfiguration httpsConfig = new HttpConfiguration(httpConfig);
      httpsConfig.addCustomizer(new SecureRequestCustomizer());

      ServerConnector sslConnector =
          new ServerConnector(
              server,
              new SslConnectionFactory(factory, HttpVersion.HTTP_1_1.asString()),
              new HttpConnectionFactory(httpsConfig));
      sslConnector.setPort(port);

      return sslConnector;
    } else {
      return new ServerConnector(server);
    }
  }

  /**
   * Set up jetty options to the connector
   *
   * @param connector the connector to configure
   */
  protected void setupJettyOptions(ServerConnector connector) {
    LowResourceMonitor lowResourceMonitor = new LowResourceMonitor(server);
    if (validProperty(Const.HOP_SERVER_JETTY_ACCEPTORS)) {
      server.addBean(
          new NetworkConnectionLimit(
              Integer.parseInt(System.getProperty(Const.HOP_SERVER_JETTY_ACCEPTORS))));
      log.logBasic(
          BaseMessages.getString(
              PKG, CONST_WEB_SERVER_LOG_CONFIG_OPTIONS, "acceptors", connector.getAcceptors()));
    }

    if (validProperty(Const.HOP_SERVER_JETTY_ACCEPT_QUEUE_SIZE)) {
      connector.setAcceptQueueSize(
          Integer.parseInt(System.getProperty(Const.HOP_SERVER_JETTY_ACCEPT_QUEUE_SIZE)));
      log.logBasic(
          BaseMessages.getString(
              PKG,
              CONST_WEB_SERVER_LOG_CONFIG_OPTIONS,
              "acceptQueueSize",
              connector.getAcceptQueueSize()));
    }

    if (validProperty(Const.HOP_SERVER_JETTY_RES_MAX_IDLE_TIME)) {
      connector.setIdleTimeout(
          Integer.parseInt(System.getProperty(Const.HOP_SERVER_JETTY_RES_MAX_IDLE_TIME)));
      log.logBasic(
          BaseMessages.getString(
              PKG,
              CONST_WEB_SERVER_LOG_CONFIG_OPTIONS,
              "lowResourcesMaxIdleTime",
              connector.getIdleTimeout()));
    }
  }

  /**
   * Checks if the property is not null or not empty String that can be parseable as int and returns
   * true if it is, otherwise false
   *
   * @param property the property to check
   * @return true if the property is not null or not empty String that can be parseable as int,
   *     false otherwise
   */
  private boolean validProperty(String property) {
    boolean isValid = false;
    if (!Utils.isEmpty(System.getProperty(property))) {
      try {
        Integer.parseInt(System.getProperty(property));
        isValid = true;
      } catch (NumberFormatException nmbfExc) {
        log.logBasic(
            BaseMessages.getString(
                PKG, "WebServer.Log.ConfigOptionsInvalid", property, System.getProperty(property)));
      }
    }
    return isValid;
  }

  public String getPasswordFile() {
    return passwordFile;
  }

  public void setPasswordFile(String passwordFile) {
    this.passwordFile = passwordFile;
  }

  public int defaultDetectionTimer() {
    String sDetectionTimer = System.getProperty(Const.HOP_SERVER_DETECTION_TIMER);

    if (sDetectionTimer != null) {
      return Integer.parseInt(sDetectionTimer);
    } else {
      return DEFAULT_DETECTION_TIMER;
    }
  }

  private boolean supportGraphicEnvironment() {
    try {
      return GraphicsEnvironment.getLocalGraphicsEnvironment() != null;
    } catch (Error ignored) {
    }
    return false;
  }
}
