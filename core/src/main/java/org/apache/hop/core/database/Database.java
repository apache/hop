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

package org.apache.hop.core.database;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.sql.BatchUpdateException;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.Counter;
import org.apache.hop.core.Counters;
import org.apache.hop.core.DbCache;
import org.apache.hop.core.DbCacheEntry;
import org.apache.hop.core.IProgressMonitor;
import org.apache.hop.core.Result;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.database.map.DatabaseConnectionMap;
import org.apache.hop.core.database.types.DatabaseColumn;
import org.apache.hop.core.database.types.DatabaseTypeMapper;
import org.apache.hop.core.database.types.IValueBinding;
import org.apache.hop.core.database.types.ServerInfo;
import org.apache.hop.core.encryption.Encr;
import org.apache.hop.core.exception.HopDatabaseBatchException;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.extension.ExtensionPointHandler;
import org.apache.hop.core.extension.HopExtensionPoint;
import org.apache.hop.core.logging.DefaultLogLevel;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.logging.LoggingObjectType;
import org.apache.hop.core.logging.Metrics;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowDataUtil;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaBigNumber;
import org.apache.hop.core.row.value.ValueMetaBinary;
import org.apache.hop.core.row.value.ValueMetaBoolean;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaInternetAddress;
import org.apache.hop.core.row.value.ValueMetaNone;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;

/**
 * Database handles the process of connecting to, reading from, writing to and updating databases.
 * The database specific parameters are defined in DatabaseInfo.
 */
public class Database implements IVariables, ILoggingObject, AutoCloseable {
  private static final Class<?> PKG = Database.class;

  private static final Map<String, Set<String>> registeredDrivers = new HashMap<>();

  @Getter private final DatabaseMeta databaseMeta;

  private static final String DATA_SERVICES_PLUGIN_ID = "HopThin";
  private static final String CONST_INOUT = "INOUT";
  private static final String CONST_BETWEEN = "BETWEEN";
  private static final String CONST_IS_NULL = "IS NULL";
  private static final String CONST_IS_NOT_NULL = "IS NOT NULL";
  private static final String CONST_BETWEEN_AND = " BETWEEN ? AND ? ";
  private static final String CONST_TRUNCATE_NOT_SUPPORTED = "Truncate table not supported by ";
  private static final String CONST_TABLE_CAT = "TABLE_CAT";
  private static final String CONST_TABLE_SCHEM = "TABLE_SCHEM";
  private static final String CONST_READ = "read :";
  private static final String CONST_ERROR_UPDATING_BATCH = "Error updating batch";

  private int rowlimit;

  /**
   * When positive, applied to statements created in {@link #openQuery(String, IRowMeta, Object[],
   * int, boolean)} and {@link #execStatement(String, IRowMeta, Object[])} via {@link
   * Statement#setQueryTimeout(int)} (whole seconds). Zero leaves the JDBC driver default (typically
   * unlimited). Intended for short-lived GUI preview connections.
   */
  private int statementQueryTimeoutSeconds;

  private int commitsize;

  @Getter @Setter private Connection connection;

  /**
   * The lock of a connection shared by a transactional pipeline on a database that uses savepoints,
   * or null. See {@link #runInSavepoint(ISavepointWork)}.
   */
  @Getter
  @Setter(AccessLevel.PACKAGE)
  private SharedConnectionLock sharedConnectionLock;

  private Statement selStmt;
  private PreparedStatement pstmt;

  /**
   * The statement {@link #openQueryKeepingStatement} prepared, with what it was prepared for. While
   * {@link #pstmt} is still this statement and the same query is asked for with parameters of the
   * same types, it is executed again instead of being prepared again.
   */
  private KeptQuery keptQuery;

  @SuppressWarnings("java:S6218") // a value holder, never compared or hashed
  private record KeptQuery(
      PreparedStatement statement,
      String sql,
      int[] parameterTypes,
      int fetchMode,
      boolean lazyConversion,
      int rowLimit,
      int queryTimeoutSeconds) {}

  /**
   * The statement {@link #execStatement(String, IRowMeta, Object[])} or {@link
   * #executeStatement(String, int)} is running, so that {@link #cancelQuery()} can stop DDL and DML
   * from another thread as well as queries.
   */
  @SuppressWarnings("java:S3077") // thread-safe type, volatile only publishes it
  private volatile Statement runningStatement;

  @Getter private PreparedStatement prepStatementLookup;
  @Getter private PreparedStatement prepStatementUpdate;
  @Getter private PreparedStatement prepStatementInsert;
  private PreparedStatement pstmtSeq;
  private CallableStatement cstmt;

  /**
   * First result set of the current procedure call, when the caller asked to keep it. {@code
   * getMoreResults()} closes the current result set, so this is left open until the caller reads
   * it.
   */
  private ResultSet retainedProcedureResultSet;

  private DatabaseMetaData dbmd;

  private IRowMeta rowMeta;

  /** The layouts of the statements {@link #getLookup} executed, see {@link LookupRowMetaCache}. */
  private final LookupRowMetaCache lookupRowMetas = new LookupRowMetaCache();

  /**
   * The result row metadata derived by {@link #openQuery(PreparedStatement, IRowMeta, Object[])},
   * cached together with the prepared statement it was derived from. A prepared statement always
   * returns the same result layout, so transforms which re-execute the same statement once per
   * incoming row (Database Join) do not have to rebuild it for every single row.
   */
  private PreparedStatement openQueryStatement;

  private IRowMeta openQueryRowMeta;

  private int written;

  private final ILogChannel log;
  private final ILoggingObject parentLoggingObject;
  private static final String TABLES_META_DATA_TABLE_NAME = "TABLE_NAME";

  @Getter private volatile int opened;

  @Getter private volatile int copy;

  @Getter @Setter private String connectionGroup;
  @Getter @Setter private String partitionId;

  private IVariables variables = new Variables();

  private LogLevel logLevel = DefaultLogLevel.getLogLevel();

  @Setter private String containerObjectId;

  @Getter @Setter private int nrExecutedCommits;

  private SshTunnelManager sshTunnelManager;

  private static final List<IValueMeta> valueMetaPluginClasses;

  static {
    try {
      valueMetaPluginClasses = ValueMetaFactory.getValueMetaPluginClasses();
      Collections.sort(
          valueMetaPluginClasses,
          (o1, o2) ->
              // Reverse the sort list
              (Integer.valueOf(o1.getType()).compareTo(o2.getType())) * -1);
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Unable to get list of instantiated value meta plugin classes", e);
    }
  }

  /**
   * Construct a new Database Connection
   *
   * @param parentObject The parent
   * @param variables
   * @param databaseMeta The Database Connection Info to construct the connection with.
   */
  public Database(ILoggingObject parentObject, IVariables variables, DatabaseMeta databaseMeta) {
    this.parentLoggingObject = parentObject;
    this.variables = variables;
    this.databaseMeta = databaseMeta;

    log = new LogChannel(this, parentObject);
    this.containerObjectId = log.getContainerObjectId();
    this.logLevel = log.getLogLevel();
    if (parentObject != null) {
      log.setGatheringMetrics(parentObject.isGatheringMetrics());
    }

    pstmt = null;
    rowMeta = null;
    dbmd = null;

    rowlimit = 0;
    statementQueryTimeoutSeconds = 0;

    written = 0;

    opened = copy = 0;

    try {
      ExtensionPointHandler.callExtensionPoint(
          log, variables, HopExtensionPoint.DatabaseCreated.id, this);
    } catch (Exception e) {
      throw new HopRuntimeException(
          "Error calling extension point while creating database connection", e);
    }

    if (log.isDetailed()) {
      log.logDetailed("New database connection defined");
    }
  }

  /**
   * This implementation is NullPointerException subject, and may not follow fundamental equals
   * contract.
   *
   * <p>Databases equality is based on {@link DatabaseMeta} equality.
   */
  @Override
  public boolean equals(Object obj) {
    if (!(obj instanceof Database other)) {
      return false;
    }
    return Objects.equals(databaseMeta, other.databaseMeta);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(databaseMeta);
  }

  /**
   * Set the maximum number of records to retrieve from a query.
   *
   * @param rows
   */
  public void setQueryLimit(int rows) {
    rowlimit = rows;
  }

  /**
   * Sets the JDBC {@link Statement#setQueryTimeout(int)} (seconds) for statements opened by {@link
   * #openQuery(String, IRowMeta, Object[], int, boolean)} and {@link #execStatement(String,
   * IRowMeta, Object[])} until {@link #disconnect()}. Use {@code 0} to use the driver default.
   *
   * @param seconds query timeout in whole seconds; values {@code < 0} are treated as {@code 0}
   */
  public void setStatementQueryTimeoutSeconds(int seconds) {
    this.statementQueryTimeoutSeconds = Math.max(0, seconds);
  }

  private void applyStatementQueryTimeout(Statement statement) throws SQLException {
    if (statement != null && statementQueryTimeoutSeconds > 0) {
      statement.setQueryTimeout(statementQueryTimeoutSeconds);
    }
  }

  /**
   * Open the database connection.
   *
   * @throws HopDatabaseException if something went wrong.
   */
  public void connect() throws HopDatabaseException {
    try {

      log.snap(Metrics.METRIC_DATABASE_CONNECT_START, databaseMeta.getName());

      // Before anything else, let's see if we already have a connection defined
      // for this group/partition!
      // The group is called after the thread-name of the pipeline or workflow
      // that is running
      // The name of that thread name is expected to be unique (it is in Hop)
      // So the deal is that if there is another thread using that, we go for
      // it.
      //
      if (!Utils.isEmpty(connectionGroup)) {

        // Try to find the connection for the group
        Database lookup =
            DatabaseConnectionMap.getInstance()
                .getOrStoreIfAbsent(connectionGroup, partitionId, this);
        if (lookup == null) {
          // There was no mapped value before
          lookup = this;
        }
        lookup.shareConnectionWith(partitionId, this);
      } else {
        // Proceed with a normal connect
        normalConnect(partitionId);
      }

      try {
        ExtensionPointHandler.callExtensionPoint(
            log, this, HopExtensionPoint.DatabaseConnected.id, this);
      } catch (HopException e) {
        throw new HopDatabaseException(e);
      }

    } finally {
      log.snap(Metrics.METRIC_DATABASE_CONNECT_STOP, databaseMeta.getName());
    }
  }

  private synchronized void shareConnectionWith(String partitionId, Database anotherDb)
      throws HopDatabaseException {
    // inside synchronized block we can increment 'opened' directly
    this.opened++;

    if (this.connection == null) {
      normalConnect(partitionId);
      this.copy = this.opened;

      // If we have a connection group or transaction ID, disable auto commit!
      //
      setAutoCommit(false);

      // Transforms with an error hop set a savepoint per row on these databases. On a shared
      // connection those savepoints have to take turns, see SharedConnectionLock.
      //
      if (databaseMeta.getIDatabase().isUseSafePoints()) {
        this.sharedConnectionLock = SharedConnectionLock.wrap(this.connection);
        this.connection = this.sharedConnectionLock.getConnection();
      }
    }

    anotherDb.connection = this.connection;
    anotherDb.sharedConnectionLock = this.sharedConnectionLock;
    anotherDb.copy = this.opened;
  }

  /**
   * Open the database connection. The algorithm is:
   *
   * <ol>
   *   <li>If <code>databaseMeta.isUsingConnectionPool()</code>, then the connection's datasource is
   *       looked up in the pool
   *   <li>otherwise, the connection is established via {@linkplain DriverManager}
   * </ol>
   *
   * @param partitionId the partition ID in the cluster to connect to.
   * @throws HopDatabaseException if something went wrong.
   */
  public void normalConnect(String partitionId) throws HopDatabaseException {
    if (databaseMeta == null) {
      throw new HopDatabaseException("No valid database connection defined!");
    }

    try {

      // Connect to the database
      //
      connectUsingClass(databaseMeta.getDriverClass(this), partitionId);

      // Apply client info and the database plugin's session setup before the user's SQL.
      //
      initializeConnection();

      // See if we need to execute extra SQL statements...
      //
      String sql = resolve(databaseMeta.getConnectSql());

      // only execute if the SQL is not empty, null and is not just a bunch of
      // spaces, tabs, CR etc.
      if (!Utils.isEmpty(sql) && !Const.onlySpaces(sql)) {
        execStatements(sql);
        if (log.isDetailed()) {
          log.logDetailed("Executed connect time SQL statements:" + Const.CR + sql);
        }
      }
    } catch (Exception e) {
      throw new HopDatabaseException("Error occurred while trying to connect to the database", e);
    }
  }

  private void initializeConnection() throws HopDatabaseException {
    try {
      try {
        JdbcClientInfo.apply(connection, databaseMeta.getClientInfoProperties(this), log::logBasic);
      } catch (SQLException e) {
        throw new HopDatabaseException("Unable to set JDBC client info", e);
      }
      databaseMeta.getIDatabase().initializeConnection(connection, this, log);
    } catch (HopDatabaseException | RuntimeException e) {
      try {
        connection.close();
      } catch (SQLException closeError) {
        e.addSuppressed(closeError);
      }
      connection = null;
      throw e;
    }
  }

  /**
   * Connect using the correct classname
   *
   * @param classname for example "org.gjt.mm.mysql.Driver"
   * @return true if the connect was successful, false if something went wrong.
   */
  private void connectUsingClass(String classname, String partitionId) throws HopDatabaseException {
    // Install and load the jdbc Driver
    IPlugin plugin =
        PluginRegistry.getInstance()
            .getPlugin(DatabasePluginType.class, databaseMeta.getIDatabase());

    if (log.isDetailed()) {
      log.logDetailed("Loading JDBC driver class '" + classname + "'");
    }

    try {
      synchronized (DriverManager.class) {
        // Force the JDBC 4 driver ServiceLoader scan to run here, while we hold the lock.
        //
        // DriverManager only performs that scan once, lazily, the first time a connection is
        // opened. It instantiates every java.sql.Driver on the classpath, not just the one we
        // need. If that happens in DriverManager.getConnection() below, it runs unsynchronized
        // with the driver class loading of another transform's init thread: both threads then
        // initialize the same driver class hierarchy from opposite ends and deadlock on the
        // class initialization monitors, hanging the pipeline. Doing it here makes the scan
        // happen exactly once, single threaded, before any driver class can be initialized by
        // another route.
        DriverManager.getDrivers();

        ClassLoader classLoader = PluginRegistry.getInstance().getClassLoader(plugin);
        Class<?> driverClass = classLoader.loadClass(classname);

        // Only need DelegatingDriver for drivers not from our classloader
        if (driverClass.getClassLoader() != this.getClass().getClassLoader()) {
          String pluginId =
              PluginRegistry.getInstance()
                  .getPluginId(DatabasePluginType.class, databaseMeta.getIDatabase());
          Set<String> registeredDriversFromPlugin = registeredDrivers.get(pluginId);
          if (registeredDriversFromPlugin == null) {
            registeredDriversFromPlugin = new HashSet<>();
            registeredDrivers.put(pluginId, registeredDriversFromPlugin);
          }
          // Prevent registering multiple delegating drivers for same class, plugin
          if (!registeredDriversFromPlugin.contains(driverClass.getCanonicalName())) {
            DriverManager.registerDriver(
                new DelegatingDriver((Driver) driverClass.getDeclaredConstructor().newInstance()));
            registeredDriversFromPlugin.add(driverClass.getCanonicalName());
          }
        } else {
          // Trigger static register block in driver class
          Class.forName(classname);
        }
      }
    } catch (NoClassDefFoundError | ClassNotFoundException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(
              PKG,
              "Database.Exception.UnableToFindClassMissingDriver",
              classname,
              plugin.getName()),
          e);
    } catch (Exception e) {
      throw new HopDatabaseException("Exception while loading class", e);
    }

    try {
      // Open SSH tunnel if configured
      String url;
      if (databaseMeta.isSshTunnelEnabled() && !Utils.isEmpty(databaseMeta.getSshTunnelHost())) {
        sshTunnelManager = new SshTunnelManager();
        int localPort = sshTunnelManager.openTunnel(this, databaseMeta, log);
        url = buildSshTunnelUrl(localPort);
      } else {
        url = resolve(databaseMeta.getURL(this));
      }
      log.logDebug("Connecting to database using URL: " + url);

      String username = resolve(databaseMeta.getUsername());
      String password =
          Encr.decryptPasswordOptionallyEncrypted(resolve(databaseMeta.getPassword()));

      Properties properties = databaseMeta.getConnectionProperties(this);

      int connectionTimeout = applyLoginTimeout();

      if (log.isDetailed()) {
        log.logDetailed(
            "Opening JDBC connection..."
                + (connectionTimeout > 0 ? " (login timeout " + connectionTimeout + "s)" : ""));
      }

      if (databaseMeta.supportsOptionsInURL()) {
        if (!Utils.isEmpty(username) || !Utils.isEmpty(password)) {
          // Allow for empty username with given password, in this case username must be given with
          // one variables
          properties.put("user", Const.NVL(username, " "));
          properties.put("password", Const.NVL(password, ""));
          // Deprecated path. Building the URL is the dialect's job; this is here only because a
          // BaseDatabaseMeta subclass cannot resolve variables. It moves once it can.
          if (databaseMeta.getIDatabase().isMsSqlServerNativeVariant()) {
            // Handle MSSQL Instance name. Would rather this was handled in the dialect
            // but cannot (without refactor) get to variablespace for variable substitution from
            // a BaseDatabaseMeta subclass.
            String instance = resolve(databaseMeta.getSqlServerInstance());
            if (!Utils.isEmpty(instance)) {
              url += ";instanceName=" + instance;
            }
          }
          connection = DriverManager.getConnection(url, properties);
        } else {
          // Perhaps the username is in the URL or no username is required...
          connection = DriverManager.getConnection(url, properties);
        }
      } else {
        if (!Utils.isEmpty(username)) {
          properties.put("user", username);
        }
        if (!Utils.isEmpty(password)) {
          properties.put("password", password);
        }

        connection = DriverManager.getConnection(url, properties);
      }

      if (log.isDetailed()) {
        log.logDetailed("JDBC connection opened successfully");
      }

      applyNetworkTimeout();
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Error connecting to database: (using class " + classname + ")", e);
    }
  }

  /**
   * Builds the JDBC URL used to connect through an open SSH tunnel. The tunnel forwards a
   * dynamically allocated local port to the remote database, so the URL always points at {@code
   * localhost}.
   *
   * <p>When a manual JDBC URL is configured it is used as-is (it may reference {@code
   * ${sshTunnel.localPort}} to inject the dynamically allocated port, for example inside a complex
   * Oracle TCPS descriptor). Otherwise the standard URL is generated from the database dialect
   * using {@code localhost} and the forwarded port. The port variable is resolved against a child
   * variable space so it does not leak into the shared parent space.
   *
   * @param localPort the local port opened by the SSH tunnel
   * @return the resolved JDBC URL pointing at the local end of the tunnel
   * @throws HopDatabaseException if the standard URL cannot be generated
   */
  String buildSshTunnelUrl(int localPort) throws HopDatabaseException {
    IVariables tunnelVariables = new Variables();
    tunnelVariables.initializeFrom(this);
    tunnelVariables.setVariable(
        SshTunnelManager.VARIABLE_SSH_TUNNEL_LOCAL_PORT, String.valueOf(localPort));

    String manualUrl = databaseMeta.getManualUrl();
    if (!Utils.isEmpty(manualUrl)) {
      // The manual URL points to the local end of the tunnel (localhost) and may reference
      // ${sshTunnel.localPort} for the dynamically assigned port.
      return tunnelVariables.resolve(manualUrl);
    }

    // Build the URL from the database dialect using the tunnel endpoint (localhost + forwarded
    // port).
    String tunnelUrl =
        databaseMeta
            .getIDatabase()
            .getURL(
                "localhost",
                String.valueOf(localPort),
                tunnelVariables.resolve(databaseMeta.getDatabaseName()));
    return tunnelVariables.resolve(tunnelUrl);
  }

  /**
   * Apply the default login/connection timeout ({@link Const#HOP_DATABASE_CONNECTION_TIMEOUT}, in
   * seconds) via {@link DriverManager#setLoginTimeout(int)}. This is a JVM-wide setting that bounds
   * how long the driver waits while establishing a connection; the default is 30 seconds and a
   * value of 0 leaves the current default in place. The setting is advisory - some JDBC drivers
   * ignore it in favor of their own connection options.
   *
   * @return the resolved connection timeout in seconds
   */
  int applyLoginTimeout() {
    int connectionTimeout = Const.toInt(getVariable(Const.HOP_DATABASE_CONNECTION_TIMEOUT), 30);
    if (connectionTimeout > 0) {
      DriverManager.setLoginTimeout(connectionTimeout);
    }
    return connectionTimeout;
  }

  /**
   * Apply the default network/socket timeout ({@link Const#HOP_DATABASE_SOCKET_TIMEOUT}, in
   * seconds) to the freshly opened connection via {@link
   * Connection#setNetworkTimeout(java.util.concurrent.Executor, int)}. This bounds reads on an
   * already-established connection. A value of 0 (default) leaves it unbounded. Drivers that do not
   * support the operation are ignored - an optional timeout must never fail the connection.
   */
  void applyNetworkTimeout() {
    int socketTimeout = Const.toInt(getVariable(Const.HOP_DATABASE_SOCKET_TIMEOUT), 0);
    if (socketTimeout <= 0 || connection == null) {
      return;
    }
    try {
      // Execute the driver's timeout callback inline; no extra thread pool to leak.
      connection.setNetworkTimeout(command -> command.run(), socketTimeout * 1000);
      if (log.isDetailed()) {
        log.logDetailed(
            "Applied network/socket timeout of " + socketTimeout + "s to the connection");
      }
    } catch (Exception e) {
      if (log.isDetailed()) {
        log.logDetailed(
            "Unable to apply network/socket timeout ("
                + socketTimeout
                + "s); driver may not support it: "
                + e.getMessage());
      }
    }
  }

  /** close() and disconnect() are the same. */
  @Override
  public synchronized void close() {
    disconnect();
  }

  /** Disconnect from the database and close all open prepared statements. */
  public synchronized void disconnect() {
    openQueryStatement = null;
    openQueryRowMeta = null;
    keptQuery = null;
    lookupRowMetas.clear();
    if (connection == null) {
      dbmd = null;
      return; // Nothing to do...
    }
    try {
      if (connection.isClosed()) {
        dbmd = null;
        return; // Nothing to do...
      }
    } catch (SQLException ex) {
      // cannot do anything about this but log it
      log.logError("Error checking closing connection:" + Const.CR + ex.getMessage());
      log.logError(Const.getStackTracker(ex));
    }

    if (pstmt != null) {
      try {
        closeJdbcPreparedStatement(pstmt);
      } catch (Exception ex) {
        // cannot do anything about this but log it
        log.logError("Error closing statement:" + Const.CR + ex.getMessage());
        log.logError(Const.getStackTracker(ex));
      }
      pstmt = null;
    }
    if (prepStatementLookup != null) {
      try {
        closeJdbcPreparedStatement(prepStatementLookup);
      } catch (Exception ex) {
        // cannot do anything about this but log it
        log.logError("Error closing lookup statement:" + Const.CR + ex.getMessage());
        log.logError(Const.getStackTracker(ex));
      }
      prepStatementLookup = null;
    }
    if (prepStatementInsert != null) {
      try {
        closeJdbcPreparedStatement(prepStatementInsert);
      } catch (Exception ex) {
        // cannot do anything about this but log it
        log.logError("Error closing insert statement:" + Const.CR + ex.getMessage());
        log.logError(Const.getStackTracker(ex));
      }
      prepStatementInsert = null;
    }
    if (prepStatementUpdate != null) {
      try {
        closeJdbcPreparedStatement(prepStatementUpdate);
      } catch (Exception ex) {
        // cannot do anything about this but log it
        log.logError("Error closing update statement:" + Const.CR + ex.getMessage());
        log.logError(Const.getStackTracker(ex));
      }
      prepStatementUpdate = null;
    }
    if (pstmtSeq != null) {
      try {
        closeJdbcPreparedStatement(pstmtSeq);
      } catch (Exception ex) {
        // cannot do anything about this but log it
        log.logError("Error closing seq statement:" + Const.CR + ex.getMessage());
        log.logError(Const.getStackTracker(ex));
      }
      pstmtSeq = null;
    }

    // See if there are other transforms using this connection in a connection
    // group.
    // If so, we will hold commit & connection close until then.
    //
    if (!Utils.isEmpty(connectionGroup)) {
      return;
    } else {
      if (!isAutoCommit()) {
        // Do we really still need this commit??
        try {
          commit();
        } catch (HopDatabaseException ex) {
          // cannot do anything about this but log it
          log.logError("Error committing:" + Const.CR + ex.getMessage());
          log.logError(Const.getStackTracker(ex));
        }
      }
    }
    try {
      ExtensionPointHandler.callExtensionPoint(
          log, this, HopExtensionPoint.DatabaseDisconnected.id, this);
    } catch (HopException e) {
      log.logError("Error disconnecting from database:" + Const.CR + e.getMessage());
      log.logError(Const.getStackTracker(e));
    } finally {
      // Always close the connection, irrespective of what happens above...
      try {
        closeConnectionOnly();
      } catch (HopDatabaseException hde) {
        log.logError(
            "Error disconnecting from database - closeConnectionOnly failed:"
                + Const.CR
                + hde.getMessage());
        log.logError(Const.getStackTracker(hde));
      }
      statementQueryTimeoutSeconds = 0;
      dbmd = null;
    }
  }

  /**
   * Only for unique connections usage, typically you use disconnect() to disconnect() from the
   * database.
   *
   * @throws HopDatabaseException in case there is an error during connection close.
   */
  public synchronized void closeConnectionOnly() throws HopDatabaseException {
    lookupRowMetas.clear();
    try {
      if (connection != null) {
        connection.close();
        connection = null;
      }
      sharedConnectionLock = null;
      dbmd = null;

      if (log.isDetailed()) {
        log.logDetailed("Connection to database closed!");
      }
    } catch (SQLException e) {
      throw new HopDatabaseException("Error disconnecting from database '" + this + "'", e);
    } finally {
      // Close SSH tunnel after JDBC connection is closed.
      // This must be here (not in disconnect()) because grouped connections
      // use closeConnectionOnly() directly and would otherwise leak tunnels.
      if (sshTunnelManager != null) {
        sshTunnelManager.closeTunnel(log);
        sshTunnelManager = null;
      }
    }
  }

  /**
   * Cancel the open/running queries on the database connection
   *
   * @throws HopDatabaseException
   */
  public void cancelQuery() throws HopDatabaseException {
    // Canceling statements only if we're not streaming results on MySQL with
    // the v3 driver
    //
    // Deprecated path. A driver quirk, not a column type: the dialect should answer whether
    // cancelling is safe while streaming, rather than core naming the vendor.
    if (databaseMeta.isMySqlVariant()
        && databaseMeta.isStreamingResults()
        && getDatabaseMetaData().getDriverMajorVersion() == 3) {
      return;
    }

    cancelStatement(pstmt);
    cancelStatement(selStmt);
    cancelStatement(runningStatement);
  }

  /**
   * Cancel an open/running SQL statement
   *
   * @param statement the statement to cancel
   * @throws HopDatabaseException
   */
  public void cancelStatement(Statement statement) throws HopDatabaseException {
    try {
      if (statement != null) {
        statement.cancel();
      }
      if (log.isDebug()) {
        log.logDebug("Statement canceled!");
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException("Error cancelling statement", ex);
    }
  }

  /**
   * Specify after how many rows a commit needs to occur when inserting or updating values.
   *
   * @param commsize The number of rows to wait before doing a commit on the connection.
   */
  public void setCommit(int commsize) {
    commitsize = commsize;
    String onOff = (commitsize <= 0 ? "on" : "off");
    try {
      connection.setAutoCommit(commitsize <= 0);
      if (log.isDetailed()) {
        log.logDetailed("Auto commit " + onOff);
      }
    } catch (Exception e) {
      if (log.isDebug()) {
        log.logDebug(
            "Can't turn auto commit "
                + onOff
                + Const.CR
                + Const.getSimpleStackTrace(e)
                + Const.CR
                + Const.getStackTracker(e));
      }
    }
  }

  public void setAutoCommit(boolean useAutoCommit) throws HopDatabaseException {
    try {
      connection.setAutoCommit(useAutoCommit);
    } catch (SQLException e) {
      if (useAutoCommit) {
        throw new HopDatabaseException(
            BaseMessages.getString(PKG, "Database.Exception.UnableToEnableAutoCommit", toString()));
      } else {
        throw new HopDatabaseException(
            BaseMessages.getString(
                PKG, "Database.Exception.UnableToDisableAutoCommit", toString()));
      }
    }
  }

  /** Perform a commit the connection if this is supported by the database */
  public void commit() throws HopDatabaseException {
    commit(false);
  }

  public void commit(boolean force) throws HopDatabaseException {
    try {
      // Don't do the commit, wait until the end of the pipeline.
      // When the last database copy (opened counter) is about to be closed, we
      // do a commit
      // There is one catch, we need to catch the rollback
      // The pipeline will stop everything and then we'll do the rollback.
      // The flag is in "performRollback", private only
      //
      if (!Utils.isEmpty(connectionGroup) && !force) {
        return;
      }
      if (getDatabaseMetaData().supportsTransactions()) {
        if (log.isDebug()) {
          log.logDebug("Commit on database connection [" + this + "]");
        }
        connection.commit();
        nrExecutedCommits++;
      } else {
        if (log.isDetailed()) {
          log.logDetailed("No commit possible on database connection [" + this + "]");
        }
      }
    } catch (Exception e) {
      if (databaseMeta.supportsEmptyTransactions()) {
        throw new HopDatabaseException("Error comitting connection", e);
      }
    }
  }

  public void rollback() throws HopDatabaseException {
    rollback(false);
  }

  public void rollback(boolean force) throws HopDatabaseException {
    try {
      if (!Utils.isEmpty(connectionGroup) && !force) {
        return; // Will be handled by Pipeline --> endProcessing()
      }
      if (getDatabaseMetaData().supportsTransactions()) {
        if (connection != null) {
          if (log.isDebug()) {
            log.logDebug("Rollback on database connection [" + this + "]");
          }
          connection.rollback();
        }
      } else {
        if (log.isDetailed()) {
          log.logDetailed("No rollback possible on database connection [" + this + "]");
        }
      }

    } catch (SQLException e) {
      throw new HopDatabaseException("Error performing rollback on connection", e);
    }
  }

  /**
   * Prepare inserting values into a table, using the fields &amp; values in a Row
   *
   * @param rowMeta The row metadata to determine which values need to be inserted
   * @param tableName The name of the table in which we want to insert rows
   * @throws HopDatabaseException if something went wrong.
   */
  public void prepareInsert(IRowMeta rowMeta, String tableName) throws HopDatabaseException {
    prepareInsert(rowMeta, null, tableName);
  }

  /**
   * Prepare inserting values into a table, using the fields &amp; values in a Row
   *
   * @param rowMeta The metadata row to determine which values need to be inserted
   * @param schemaName The name of the schema in which we want to insert rows
   * @param tableName The name of the table in which we want to insert rows
   * @throws HopDatabaseException if something went wrong.
   */
  public void prepareInsert(IRowMeta rowMeta, String schemaName, String tableName)
      throws HopDatabaseException {
    if (rowMeta.isEmpty()) {
      throw new HopDatabaseException("No fields in row, can't insert!");
    }

    String ins = getInsertStatement(schemaName, tableName, rowMeta);

    if (log.isDetailed()) {
      log.logDetailed("Preparing statement: " + Const.CR + ins);
    }
    prepStatementInsert = prepareSql(ins);
  }

  /**
   * Prepare a statement to be executed on the database. (does not return generated keys)
   *
   * @param sql The SQL to be prepared
   * @return The PreparedStatement object.
   * @throws HopDatabaseException
   */
  public PreparedStatement prepareSql(String sql) throws HopDatabaseException {
    return prepareSql(sql, false);
  }

  /**
   * Prepare a statement to be executed on the database.
   *
   * @param sql The SQL to be prepared
   * @param returnKeys set to true if you want to return generated keys from an insert statement
   * @return The PreparedStatement object.
   * @throws HopDatabaseException
   */
  public PreparedStatement prepareSql(String sql, boolean returnKeys) throws HopDatabaseException {
    IDatabase iDatabase = databaseMeta.getIDatabase();
    boolean supportsAutoGeneratedKeys = iDatabase.isSupportsAutoGeneratedKeys();

    try {
      if (returnKeys && supportsAutoGeneratedKeys) {
        return connection.prepareStatement(
            databaseMeta.stripCR(sql), Statement.RETURN_GENERATED_KEYS);
      } else {
        return connection.prepareStatement(databaseMeta.stripCR(sql));
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException("Couldn't prepare statement:" + Const.CR + sql, ex);
    }
  }

  public void closeLookup() throws HopDatabaseException {
    closePreparedStatement(pstmt);
    pstmt = null;
  }

  public void closePreparedStatement(PreparedStatement ps) throws HopDatabaseException {
    if (ps != null) {
      forgetOpenQueryRowMeta(ps);
      try {
        closeJdbcPreparedStatement(ps);
      } catch (SQLException e) {
        throw new HopDatabaseException("Error closing prepared statement", e);
      }
    }
  }

  private void closeJdbcPreparedStatement(final PreparedStatement statement) throws SQLException {
    closeJdbcPreparedStatement(statement, databaseMeta.getIDatabase());
  }

  /** Evicts shared bind types, notifies the dialect if present, then closes the statement. */
  public static void closeJdbcPreparedStatement(
      final PreparedStatement statement, final IDatabase dialect) throws SQLException {
    PreparedStatementParameterTypes.forget(statement);
    if (dialect != null) {
      dialect.onPreparedStatementClosing(statement);
    }
    statement.close();
  }

  @FunctionalInterface
  private interface JdbcStatementClose extends AutoCloseable {
    @Override
    void close() throws SQLException;
  }

  /**
   * Drop the cached {@link #openQueryRowMeta} when the statement it was derived from is closed. A
   * driver is free to hand out the same statement object again for different SQL afterwards, so the
   * cached layout must not survive it.
   */
  private void forgetOpenQueryRowMeta(PreparedStatement ps) {
    if (ps == openQueryStatement) {
      openQueryStatement = null;
      openQueryRowMeta = null;
    }
    lookupRowMetas.forget(ps);
  }

  public void closeInsert() throws HopDatabaseException {
    if (prepStatementInsert != null) {
      lookupRowMetas.forget(prepStatementInsert);
      try {
        closeJdbcPreparedStatement(prepStatementInsert);
        prepStatementInsert = null;
      } catch (SQLException e) {
        throw new HopDatabaseException("Error closing insert prepared statement.", e);
      }
    }
  }

  public void closeUpdate() throws HopDatabaseException {
    if (prepStatementUpdate != null) {
      lookupRowMetas.forget(prepStatementUpdate);
      try {
        closeJdbcPreparedStatement(prepStatementUpdate);
        prepStatementUpdate = null;
      } catch (SQLException e) {
        throw new HopDatabaseException("Error closing update prepared statement.", e);
      }
    }
  }

  public void setValues(IRowMeta rowMeta, Object[] data) throws HopDatabaseException {
    setValues(rowMeta, data, pstmt);
  }

  public void setValues(RowMetaAndData row) throws HopDatabaseException {
    setValues(row.getRowMeta(), row.getData());
  }

  public void setValuesInsert(IRowMeta rowMeta, Object[] data) throws HopDatabaseException {
    setValues(rowMeta, data, prepStatementInsert);
  }

  public void setValuesInsert(RowMetaAndData row) throws HopDatabaseException {
    setValues(row.getRowMeta(), row.getData(), prepStatementInsert);
  }

  public void setValuesUpdate(IRowMeta rowMeta, Object[] data) throws HopDatabaseException {
    setValues(rowMeta, data, prepStatementUpdate);
  }

  public void setValuesLookup(IRowMeta rowMeta, Object[] data) throws HopDatabaseException {
    setValues(rowMeta, data, prepStatementLookup);
  }

  public void setProcValues(
      IRowMeta rowMeta, Object[] data, int[] argnrs, String[] argdir, boolean result)
      throws HopDatabaseException {
    int pos;

    if (result) {
      pos = 2;
    } else {
      pos = 1;
    }

    for (int i = 0; i < argnrs.length; i++) {
      if (argdir[i].equalsIgnoreCase("IN") || argdir[i].equalsIgnoreCase(CONST_INOUT)) {
        IValueMeta valueMeta = rowMeta.getValueMeta(argnrs[i]);
        Object value = data[argnrs[i]];

        setValue(cstmt, valueMeta, value, pos);
        pos++;
      } else {
        pos++; // next parameter when OUT
      }
    }
  }

  /**
   * A writer for the values of one row layout at any parameter position, with the binding of every
   * column looked up once when it is created: for statements that carry several rows of the same
   * layout, whose parameters don't line up with the row ({@link
   * org.apache.hop.core.database.dml.DmlStatements}). Create it for a layout and use it while that
   * layout does not change.
   *
   * @param rowMeta the layout of the rows whose values are written
   * @return a writer for this connection and layout
   */
  public RowValueWriter rowValueWriter(IRowMeta rowMeta) {
    return new RowValueWriter(rowMeta);
  }

  /**
   * Writes values of one row layout through bindings looked up once, see {@link #rowValueWriter}.
   */
  public final class RowValueWriter {
    private final IRowMeta rowMeta;
    private final IValueBinding[] bindings;

    private RowValueWriter(IRowMeta rowMeta) {
      this.rowMeta = rowMeta;
      IDatabase iDatabase = databaseMeta.getIDatabase();
      this.bindings = new IValueBinding[rowMeta.size()];
      for (int i = 0; i < bindings.length; i++) {
        bindings[i] = DatabaseTypeMapper.getBinding(iDatabase, rowMeta.getValueMeta(i));
      }
    }

    /**
     * Same as {@link Database#setValue(PreparedStatement, IValueMeta, Object, int)} for the value
     * of column {@code index} of the layout.
     *
     * @param ps the statement
     * @param index the column of the value in the row layout
     * @param object the value
     * @param pos the JDBC parameter index, one-based
     */
    public void setValue(PreparedStatement ps, int index, Object object, int pos)
        throws HopDatabaseException {
      IValueMeta v = rowMeta.getValueMeta(index);
      IValueBinding binding = bindings[index];
      if (binding != null) {
        try {
          binding.write(databaseMeta.getIDatabase(), v, ps, pos, object);
          return;
        } catch (UnsupportedOperationException e) {
          // A binding declared for reading only: the value type writes this value, as setValue
          // does.
        } catch (SQLException | HopValueException e) {
          throw new HopDatabaseException(
              "Unable to write value '" + v.getName() + "' to the prepared statement", e);
        }
      }
      v.setPreparedStatementValue(databaseMeta, ps, pos, object);
    }
  }

  public void setValue(PreparedStatement ps, IValueMeta v, Object object, int pos)
      throws HopDatabaseException {
    // Asked here rather than inside ValueMetaBase, so that a value type which handles its own
    // writing still gets the binding its database declared.
    IDatabase iDatabase = databaseMeta.getIDatabase();
    IValueBinding binding = DatabaseTypeMapper.getBinding(iDatabase, v);
    if (binding != null) {
      try {
        binding.write(iDatabase, v, ps, pos, object);
        return;
      } catch (UnsupportedOperationException e) {
        // A binding declared for reading only. Writing is whatever it was before the binding
        // existed, which is the value type's own handling below.
      } catch (SQLException | HopValueException e) {
        throw new HopDatabaseException(
            "Unable to write value '" + v.getName() + "' to the prepared statement", e);
      }
    }
    v.setPreparedStatementValue(databaseMeta, ps, pos, object);
  }

  public void setValues(RowMetaAndData row, PreparedStatement ps) throws HopDatabaseException {
    setValues(row.getRowMeta(), row.getData(), ps);
  }

  public void setValues(IRowMeta rowMeta, Object[] data, PreparedStatement ps)
      throws HopDatabaseException {
    // now set the values in the row!
    for (int i = 0; i < rowMeta.size(); i++) {
      IValueMeta v = rowMeta.getValueMeta(i);
      Object object = data[i];

      try {
        setValue(ps, v, object, i + 1);
      } catch (HopDatabaseException e) {
        throw new HopDatabaseException("offending row : " + rowMeta, e);
      }
    }
  }

  /**
   * Sets the values of the preparedStatement pstmt.
   *
   * @param rowMeta
   * @param data
   */
  public void setValues(
      IRowMeta rowMeta, Object[] data, PreparedStatement ps, int ignoreThisValueIndex)
      throws HopDatabaseException {
    // now set the values in the row!
    int index = 0;
    for (int i = 0; i < rowMeta.size(); i++) {
      if (i != ignoreThisValueIndex) {
        IValueMeta v = rowMeta.getValueMeta(i);
        Object object = data[i];

        try {
          setValue(ps, v, object, index + 1);
          index++;
        } catch (HopDatabaseException e) {
          throw new HopDatabaseException("offending row : " + rowMeta, e);
        }
      }
    }
  }

  /**
   * @param ps The prepared insert statement to use
   * @return The generated keys in auto-increment fields
   * @throws HopDatabaseException in case something goes wrong retrieving the keys.
   */
  public RowMetaAndData getGeneratedKeys(PreparedStatement ps) throws HopDatabaseException {
    ResultSet keys = null;
    try {
      keys = ps.getGeneratedKeys(); // 1 row of keys
      ResultSetMetaData resultSetMetaData = keys.getMetaData();
      if (resultSetMetaData == null) {
        resultSetMetaData = ps.getMetaData();
      }
      IRowMeta rowMeta;
      if (resultSetMetaData == null) {
        rowMeta = new RowMeta();
        rowMeta.addValueMeta(new ValueMetaInteger("ai-key"));
      } else {
        rowMeta = getRowInfo(resultSetMetaData, false, false);
      }

      return new RowMetaAndData(rowMeta, getRow(keys, resultSetMetaData, rowMeta));
    } catch (Exception ex) {
      throw new HopDatabaseException("Unable to retrieve key(s) from auto-increment field(s)", ex);
    } finally {
      if (keys != null) {
        try {
          keys.close();
        } catch (SQLException e) {
          log.logError("Unable to close resultset of auto-generated keys", e);
        }
      }
    }
  }

  public Long getNextSequenceValue(String sequenceName, String keyfield)
      throws HopDatabaseException {
    return getNextSequenceValue(null, sequenceName, keyfield);
  }

  public Long getNextSequenceValue(String schemaName, String sequenceName, String keyfield)
      throws HopDatabaseException {
    Long retval = null;

    String schemaSequence =
        databaseMeta.getQuotedSchemaTableCombination(this, schemaName, sequenceName);

    try {
      if (pstmtSeq == null) {
        pstmtSeq =
            connection.prepareStatement(
                databaseMeta.getSeqNextvalSql(databaseMeta.stripCR(schemaSequence)));
      }
      ResultSet rs = null;
      try {
        rs = pstmtSeq.executeQuery();
        if (rs.next()) {
          retval = rs.getLong(1);
        }
      } finally {
        if (rs != null) {
          rs.close();
        }
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException(
          "Unable to get next value for sequence : " + schemaSequence, ex);
    }

    return retval;
  }

  public void insertRow(String tableName, IRowMeta fields, Object[] data)
      throws HopDatabaseException {
    insertRow(null, tableName, fields, data);
  }

  public void insertRow(String schemaName, String tableName, IRowMeta fields, Object[] data)
      throws HopDatabaseException {
    prepareInsert(fields, schemaName, tableName);
    try {
      setValuesInsert(fields, data);
      insertRow();
    } finally {
      closeInsert();
    }
  }

  public String getInsertStatement(String tableName, IRowMeta fields) {
    return getInsertStatement(null, tableName, fields);
  }

  public String getInsertStatement(String schemaName, String tableName, IRowMeta fields) {
    StringBuilder ins = new StringBuilder(128);

    String schemaTable = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);
    ins.append("INSERT INTO ").append(schemaTable).append(" ");

    // See if the database dialect requires any additional clause
    //
    String beforeFieldsClause =
        databaseMeta.getIDatabase().getSqlInsertClauseBeforeFields(this, schemaTable);
    if (StringUtils.isNotEmpty(beforeFieldsClause)) {
      ins.append(beforeFieldsClause).append(" ");
    }

    // now add the names in the row:
    ins.append("(");
    for (int i = 0; i < fields.size(); i++) {
      if (i > 0) {
        ins.append(", ");
      }
      String name = fields.getValueMeta(i).getName();
      ins.append(databaseMeta.quoteField(name));
    }
    ins.append(")");
    ins.append(" VALUES (");

    // Add placeholders...
    for (int i = 0; i < fields.size(); i++) {
      if (i > 0) {
        ins.append(", ");
      }
      ins.append(" ?");
    }
    ins.append(')');

    return ins.toString();
  }

  public void insertRow() throws HopDatabaseException {
    insertRow(prepStatementInsert);
  }

  public void insertRow(boolean batch) throws HopDatabaseException {
    insertRow(prepStatementInsert, batch);
  }

  public void updateRow() throws HopDatabaseException {
    insertRow(prepStatementUpdate);
  }

  public void insertRow(PreparedStatement ps) throws HopDatabaseException {
    insertRow(ps, false);
  }

  /**
   * Insert a row into the database using a prepared statement that has all values set.
   *
   * @param ps The prepared statement
   * @param batch True if you want to use batch inserts (size = commit size)
   * @return true if the rows are safe: if batch of rows was sent to the database OR if a commit was
   *     done.
   * @throws HopDatabaseException
   */
  public boolean insertRow(PreparedStatement ps, boolean batch) throws HopDatabaseException {
    return insertRow(ps, batch, true);
  }

  public boolean getUseBatchInsert(boolean batch) throws HopDatabaseException {
    try {
      return batch
          && getDatabaseMetaData().supportsBatchUpdates()
          && databaseMeta.supportsBatchUpdates()
          && Utils.isEmpty(connectionGroup);
    } catch (SQLException e) {
      throw createHopDatabaseBatchException("Error determining whether to use batch", e);
    }
  }

  /**
   * Insert a row into the database using a prepared statement that has all values set.
   *
   * @param ps The prepared statement
   * @param batch True if you want to use batch inserts (size = commit size)
   * @param handleCommit True if you want to handle the commit here after the commit size (False
   *     e.g. in case the transform handles this, see TableOutput)
   * @return true if the rows are safe: if batch of rows was sent to the database OR if a commit was
   *     done.
   * @throws HopDatabaseException
   */
  public boolean insertRow(PreparedStatement ps, boolean batch, boolean handleCommit)
      throws HopDatabaseException {
    String debug = "insertRow start";
    boolean rowsAreSafe = false;
    boolean isBatchUpdate = false;

    try {
      // Unique connections and Batch inserts don't mix when you want to roll
      // back on certain databases.
      // That's why we disable the batch insert in that case.
      //
      boolean useBatchInsert = getUseBatchInsert(batch);

      //
      // Add support for batch inserts...
      //
      if (!isAutoCommit()) {
        if (useBatchInsert) {
          debug = "insertRow add batch";
          ps.addBatch(); // Add the batch, but don't forget to run the batch
        } else {
          debug = "insertRow exec update";
          ps.executeUpdate();
        }
      } else {
        ps.executeUpdate();
      }

      written++;

      if (handleCommit
          && !isAutoCommit()
          && (written % commitsize)
              == 0) { // some transforms handle the commit themselves (see e.g.
        // TableOutput transform)

        if (useBatchInsert) {
          isBatchUpdate = true;
          debug = "insertRow executeBatch commit";
          ps.executeBatch();
          // The batch ran; a failure from here on is not a batch failure and has no counts.
          isBatchUpdate = false;
          commit();
          ps.clearBatch();
        } else {
          debug = "insertRow normal commit";
          commit();
        }
        written = 0;
        rowsAreSafe = true;
      }

      return rowsAreSafe;
    } catch (BatchUpdateException ex) {
      throw createHopDatabaseBatchException(CONST_ERROR_UPDATING_BATCH, ex);
    } catch (SQLException ex) {
      if (isBatchUpdate) {
        throw createHopDatabaseBatchException(CONST_ERROR_UPDATING_BATCH, ex);
      } else {
        throw new HopDatabaseException("Error inserting/updating row", ex);
      }
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Unexpected error inserting/updating row in part [" + debug + "]", e);
    }
  }

  public void clearBatch(PreparedStatement preparedStatement) throws HopDatabaseException {
    try {
      preparedStatement.clearBatch();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to clear batch for prepared statement", e);
    }
  }

  public void executeAndClearBatch(PreparedStatement preparedStatement)
      throws HopDatabaseException {
    try {
      if (written > 0 && getDatabaseMetaData().supportsBatchUpdates()) {
        preparedStatement.executeBatch();
      }

      written = 0;
      preparedStatement.clearBatch();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to clear batch for prepared statement", e);
    }
  }

  /**
   * Close the passed prepared statement. This object's "written" property is passed to the method
   * that does the execute and commit.
   *
   * @param ps
   * @param batch
   * @throws HopDatabaseException
   */
  public void emptyAndCommit(PreparedStatement ps, boolean batch) throws HopDatabaseException {
    emptyAndCommit(ps, batch, written);
  }

  /**
   * Close the prepared statement of the insert statement.
   *
   * @param ps The prepared statement to empty and close.
   * @param batch true if you are using batch processing
   * @param batchCounter The number of rows on the batch queue
   * @throws HopDatabaseException
   */
  public void emptyAndCommit(PreparedStatement ps, boolean batch, int batchCounter)
      throws HopDatabaseException {
    emptyAndCommit(ps, batch, batchCounter, true);
  }

  /**
   * Close the prepared statement of the insert statement.
   *
   * @param ps The prepared statement to empty and close.
   * @param batch true if you are using batch processing
   * @param batchCounter The number of rows on the batch queue
   * @param closeStatement Set to true if we want to close the statement
   * @throws HopDatabaseException
   */
  public void emptyAndCommit(
      PreparedStatement ps, boolean batch, int batchCounter, boolean closeStatement)
      throws HopDatabaseException {
    boolean isBatchUpdate = false;
    try {
      if (ps != null) {
        if (!isAutoCommit()) {
          // Execute the batch or just perform a commit.
          if (batch && getDatabaseMetaData().supportsBatchUpdates() && batchCounter > 0) {
            // The problem with the batch counters is that you can't just
            // execute the current batch.
            // Certain databases have a problem if you execute the batch and if
            // there are no statements in it.
            // You can't just catch the exception either because you would have
            // to roll back on certain databases before you can then continue to
            // do anything.
            // That leaves the task of keeping track of the number of rows up to
            // our responsibility.
            isBatchUpdate = true;
            ps.executeBatch();
            // The batch ran; a failure from here on is not a batch failure and has no counts.
            isBatchUpdate = false;
            commit();
            ps.clearBatch();
          } else {
            commit();
          }
        }

        // Close statement only if explicitly needed
        //
        if (closeStatement) {
          closeJdbcPreparedStatement(ps);
        }
      }
    } catch (BatchUpdateException ex) {
      throw createHopDatabaseBatchException(CONST_ERROR_UPDATING_BATCH, ex);
    } catch (SQLException ex) {
      if (isBatchUpdate) {
        throw createHopDatabaseBatchException(CONST_ERROR_UPDATING_BATCH, ex);
      } else {
        throw new HopDatabaseException("Unable to empty ps and commit connection.", ex);
      }
    }
  }

  public static HopDatabaseBatchException createHopDatabaseBatchException(
      String message, SQLException ex) {
    HopDatabaseBatchException kdbe = new HopDatabaseBatchException(message, ex);
    if (ex instanceof BatchUpdateException batchUpdateException) {
      kdbe.setUpdateCounts(batchUpdateException.getUpdateCounts());
    } else {
      // Null update count forces rollback of batch
      kdbe.setUpdateCounts(null);
    }
    List<Exception> exceptions = new ArrayList<>();
    SQLException nextException = ex.getNextException();
    SQLException oldException = null;

    // This construction is specifically done for some JDBC drivers, these
    // drivers
    // always return the same exception on getNextException() (and thus go
    // into an infinite loop).
    // So it's not "equals" but != (comments from Sven Boden).
    while ((nextException != null) && (oldException != nextException)) {
      exceptions.add(nextException);
      oldException = nextException;
      nextException = nextException.getNextException();
    }
    kdbe.setExceptionsList(exceptions);
    return kdbe;
  }

  /**
   * Execute an SQL statement on the database connection (has to be open)
   *
   * @param sql The SQL to execute
   * @return a Result object indicating the number of lines read, deleted, inserted, updated, ...
   * @throws HopDatabaseException in case anything goes wrong.
   */
  public Result execStatement(String sql) throws HopDatabaseException {
    return execStatement(sql, null, null);
  }

  public Result execStatement(String rawsql, IRowMeta params, Object[] data)
      throws HopDatabaseException {
    Result result = new Result();

    // Replace existing code with a class that removes comments from the raw
    // SQL.
    // The SqlCommentScrubber respects single-quoted strings, so if a
    // double-dash or a multiline comment appears
    // in a single-quoted string, it will be treated as a string instead of
    // comments.
    String sql = databaseMeta.getIDatabase().createSqlScriptParser().removeComments(rawsql).trim();
    try {
      boolean resultSet;
      int count;
      if (params != null) {
        final var prepStmt = connection.prepareStatement(databaseMeta.stripCR(sql));
        try (JdbcStatementClose ignored = () -> closeJdbcPreparedStatement(prepStmt)) {
          setValues(params, data, prepStmt); // set the parameters!
          applyStatementQueryTimeout(prepStmt);
          runningStatement = prepStmt;
          resultSet = prepStmt.execute();
          count = prepStmt.getUpdateCount();
        } finally {
          runningStatement = null;
        }
      } else {
        String sqlStripped = databaseMeta.stripCR(sql);
        try (Statement stmt = connection.createStatement()) {
          applyStatementQueryTimeout(stmt);
          runningStatement = stmt;
          resultSet = stmt.execute(sqlStripped);
          count = stmt.getUpdateCount();
        } finally {
          runningStatement = null;
        }
      }
      if (!resultSet) {
        // if the result is a resultset, we don't do anything with it!
        // You should have called something else!
        countAffectedRows(result, sql, count);
      }

      // A statement which changes the layout of a table or a view invalidates anything we cached
      // for this connection. The classifier also recognises the modifier forms: CREATE OR REPLACE
      // VIEW, DROP TABLE IF EXISTS, CREATE MATERIALIZED VIEW, ...
      //
      if (SqlQueryClassifier.isSchemaChange(sql)) {
        DbCache.getInstance().clear(databaseMeta.getName());
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException("Couldn't execute SQL: " + sql + Const.CR, ex);
    } catch (Exception e) {
      throw new HopDatabaseException("Unexpected error executing SQL: " + Const.CR, e);
    }

    return result;
  }

  /**
   * Execute one statement of any kind and read the rows it returns, if it returns any. Unlike
   * {@link #execStatement(String)} this keeps the result set of statements that are not plain
   * queries, such as {@code PRAGMA table_info(t)}, {@code INSERT ... RETURNING id} or {@code CALL
   * proc()}. Only the first result is read, up to {@code limit} rows. {@link #cancelQuery()} stops
   * the statement while it runs.
   *
   * @param rawsql the statement, comments allowed
   * @param limit the maximum number of rows to read, {@literal <=0} for no limit
   * @return the update count, the counts per verb and the rows, if any
   * @throws HopDatabaseException in case anything goes wrong.
   */
  public ExecutedStatement executeStatement(String rawsql, int limit) throws HopDatabaseException {
    String sql = databaseMeta.getIDatabase().createSqlScriptParser().removeComments(rawsql).trim();
    Result result = new Result();
    int count = -1;
    IRowMeta resultRowMeta = null;
    List<Object[]> rows = null;
    try (Statement stmt = connection.createStatement()) {
      applyStatementQueryTimeout(stmt);
      // No setMaxRows here: some drivers (jTDS, for one) implement it with SET ROWCOUNT, which
      // would also cap the rows an UPDATE or DELETE touches. The limit applies while reading.
      runningStatement = stmt;
      boolean hasResultSet = stmt.execute(databaseMeta.stripCR(sql));
      if (hasResultSet) {
        try (ResultSet rs = stmt.getResultSet()) {
          resultRowMeta = getRowInfo(rs.getMetaData(), databaseMeta.isMySqlVariant(), false);
          rows = new ArrayList<>();
          while (limit <= 0 || rows.size() < limit) {
            Object[] row = getRow(rs, null, resultRowMeta);
            if (row == null) {
              break;
            }
            rows.add(row);
          }
        }
      } else {
        count = stmt.getUpdateCount();
        countAffectedRows(result, sql, count);
      }
      if (SqlQueryClassifier.isSchemaChange(sql)) {
        DbCache.getInstance().clear(databaseMeta.getName());
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException("Couldn't execute SQL: " + sql + Const.CR, ex);
    } catch (Exception e) {
      throw new HopDatabaseException("Unexpected error executing SQL: " + Const.CR, e);
    } finally {
      runningStatement = null;
    }
    return new ExecutedStatement(result, count, resultRowMeta, rows);
  }

  /**
   * Attribute the number of rows a statement affected to the matching counter of the result. JDBC
   * reports a single count per statement; for MERGE, UPSERT and REPLACE it covers the inserted,
   * updated and deleted rows together and lands in the update counter.
   */
  private void countAffectedRows(Result result, String sql, int count) {
    SqlQueryClassifier.affectedRows(sql, databaseMeta).addTo(result, count);
  }

  /**
   * Execute a series of SQL statements, separated by ;
   *
   * <p>We are already connected...
   *
   * <p>Multiple statements have to be split into parts We use the ";" to separate statements...
   *
   * <p>We keep the results in Result object from Workflows
   *
   * @param script The SQL script to be execute
   * @return A result with counts of the number or records updates, inserted, deleted or read.
   * @throws HopDatabaseException In case an error occurs
   */
  public Result execStatements(String script) throws HopDatabaseException {
    return execStatements(script, null, null);
  }

  /**
   * Execute a series of SQL statements, separated by ;
   *
   * <p>We are already connected...
   *
   * <p>Multiple statements have to be split into parts We use the ";" to separate statements...
   *
   * <p>We keep the results in Result object from Workflows
   *
   * @param script The SQL script to be execute
   * @param params Parameters Meta
   * @param data Parameters value
   * @return A result with counts of the number or records updates, inserted, deleted or read.
   * @throws HopDatabaseException In case an error occurs
   */
  public Result execStatements(String script, IRowMeta params, Object[] data)
      throws HopDatabaseException {
    Result result = new Result();

    SqlScriptParser sqlScriptParser = databaseMeta.getIDatabase().createSqlScriptParser();
    List<String> statements = sqlScriptParser.split(script);
    int nrstats = 0;

    if (statements != null) {
      for (String stat : statements) {
        // Deleting all the single-line and multi-line comments from the string
        stat = sqlScriptParser.removeComments(stat);

        if (!Const.onlySpaces(stat)) {
          String sql = Const.trim(stat);
          if (SqlQueryClassifier.isQuery(sql)) {
            // A Query
            if (log.isDetailed()) {
              log.logDetailed("launch SELECT statement: " + Const.CR + sql);
            }

            nrstats++;
            ResultSet rs = null;
            try {
              rs = openQuery(sql, params, data);
              if (rs != null) {
                Object[] row = getRow(rs);
                while (row != null) {
                  result.setNrLinesRead(result.getNrLinesRead() + 1);
                  if (log.isDetailed()) {
                    log.logDetailed(rowMeta.getString(row));
                  }
                  row = getRow(rs);
                }

              } else {
                if (log.isDebug()) {
                  log.logDebug("Error executing query: " + Const.CR + sql);
                }
              }
            } catch (HopValueException e) {
              throw new HopDatabaseException(e); // just pass the error
              // upwards.
            } finally {
              try {
                if (rs != null) {
                  rs.close();
                }
              } catch (SQLException ex) {
                if (log.isDebug()) {
                  log.logDebug("Error closing query: " + Const.CR + sql);
                }
              }
            }
          } else {
            // any kind of statement
            if (log.isDetailed()) {
              log.logDetailed("launch DDL statement: " + Const.CR + sql);
            }

            // A DDL statement
            nrstats++;
            Result res = execStatement(sql, params, data);
            result.add(res);
          }
        }
      }
    }

    if (log.isDetailed()) {
      log.logDetailed(nrstats + " statement" + (nrstats == 1 ? "" : "s") + " executed");
    }

    return result;
  }

  public ResultSet openQuery(String sql) throws HopDatabaseException {
    return openQuery(sql, null, null);
  }

  /**
   * Open a query on the database with a set of parameters stored in a Hop Row
   *
   * @param sql The SQL to launch with question marks (?) as placeholders for the parameters
   * @param params The parameters or null if no parameters are used.
   * @return A JDBC ResultSet
   * @throws HopDatabaseException when something goes wrong with the query.
   */
  public ResultSet openQuery(String sql, IRowMeta params, Object[] data)
      throws HopDatabaseException {
    return openQuery(sql, params, data, ResultSet.FETCH_FORWARD);
  }

  public ResultSet openQuery(String sql, IRowMeta params, Object[] data, int fetchMode)
      throws HopDatabaseException {
    return openQuery(sql, params, data, fetchMode, false);
  }

  public ResultSet openQuery(
      String sql, IRowMeta params, Object[] data, int fetchMode, boolean lazyConversion)
      throws HopDatabaseException {
    ResultSet res;

    // Create a Statement
    try {
      log.snap(Metrics.METRIC_DATABASE_OPEN_QUERY_START, databaseMeta.getName());
      if (params != null) {
        log.snap(Metrics.METRIC_DATABASE_PREPARE_SQL_START, databaseMeta.getName());
        pstmt =
            connection.prepareStatement(
                databaseMeta.stripCR(sql), ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        log.snap(Metrics.METRIC_DATABASE_PREPARE_SQL_STOP, databaseMeta.getName());

        log.snap(Metrics.METRIC_DATABASE_SQL_VALUES_START, databaseMeta.getName());
        setValues(params, data); // set the dates etc.
        log.snap(Metrics.METRIC_DATABASE_SQL_VALUES_STOP, databaseMeta.getName());

        if (canWeSetFetchSize(pstmt)) {
          int maxRows = pstmt.getMaxRows();
          int fs = Const.FETCH_SIZE <= maxRows ? maxRows : Const.FETCH_SIZE;
          // Deprecated path. How large a fetch this driver tolerates belongs to the dialect,
          // alongside isFetchSizeSupported.
          if (databaseMeta.isMySqlVariant()) {
            setMysqlFetchSize(pstmt, fs, maxRows);
          } else {
            pstmt.setFetchSize(fs);
          }

          pstmt.setFetchDirection(fetchMode);
        }

        if (rowlimit > 0 && databaseMeta.supportsSetMaxRows()) {
          pstmt.setMaxRows(rowlimit);
        }

        applyStatementQueryTimeout(pstmt);

        log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_START, databaseMeta.getName());
        res = pstmt.executeQuery();
        log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_STOP, databaseMeta.getName());
      } else {
        log.snap(Metrics.METRIC_DATABASE_CREATE_SQL_START, databaseMeta.getName());
        selStmt = connection.createStatement();
        log.snap(Metrics.METRIC_DATABASE_CREATE_SQL_STOP, databaseMeta.getName());
        if (canWeSetFetchSize(selStmt)) {
          int fs =
              Const.FETCH_SIZE <= selStmt.getMaxRows() ? selStmt.getMaxRows() : Const.FETCH_SIZE;
          // Deprecated path. The streaming fetch size a driver wants belongs to the dialect.
          if (databaseMeta.getIDatabase().isMySqlVariant() && databaseMeta.isStreamingResults()) {
            selStmt.setFetchSize(Integer.MIN_VALUE);
          } else {
            selStmt.setFetchSize(fs);
          }
          selStmt.setFetchDirection(fetchMode);
        }
        if (rowlimit > 0 && databaseMeta.supportsSetMaxRows()) {
          selStmt.setMaxRows(rowlimit);
        }

        applyStatementQueryTimeout(selStmt);

        log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_START, databaseMeta.getName());
        res = selStmt.executeQuery(databaseMeta.stripCR(sql));
        log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_STOP, databaseMeta.getName());
      }

      // MySQL Hack only. It seems too much for the cursor type of operation on
      // MySQL, to have another cursor opened
      // to get the length of a String field. So, on MySQL, we ingore the length
      // of Strings in result rows.
      //
      // Deprecated path. Whether reported string lengths can be trusted is a driver property,
      // so the dialect should say so rather than core recognising MySQL.
      rowMeta = getRowInfo(res.getMetaData(), databaseMeta.isMySqlVariant(), lazyConversion);
    } catch (SQLException ex) {
      throw new HopDatabaseException("An error occurred executing SQL: " + Const.CR + sql, ex);
    } catch (Exception e) {
      throw new HopDatabaseException("An error occurred executing SQL:" + Const.CR + sql, e);
    } finally {
      log.snap(Metrics.METRIC_DATABASE_OPEN_QUERY_STOP, databaseMeta.getName());
    }

    return res;
  }

  /**
   * Opens a parameterised query like {@link #openQuery(String, IRowMeta, Object[], int, boolean)},
   * but keeps the prepared statement for the next call. When the next call asks for the same SQL,
   * with parameters of the same types and the same fetch mode, lazy conversion, row limit and query
   * timeout, the statement is executed again with the new parameter values instead of being
   * prepared again. The row layout is derived from the result set every time, as {@link
   * #openQuery(String, IRowMeta, Object[], int, boolean)} does. Anything else closes the kept
   * statement and prepares a new one.
   *
   * <p>For a caller that runs one query per input row, such as Table input with "Execute for each
   * input row". Between two executions close only the result set; {@link #closeQuery(ResultSet)}
   * closes the kept statement as well. A failing execution closes it too.
   *
   * @return the result set, as from {@link #openQuery(String, IRowMeta, Object[], int, boolean)}
   */
  public ResultSet openQueryKeepingStatement(
      String sql, IRowMeta params, Object[] data, int fetchMode, boolean lazyConversion)
      throws HopDatabaseException {
    if (params == null) {
      // A query without parameters is not prepared at all.
      closeKeptQuery();
      return openQuery(sql, null, null, fetchMode, lazyConversion);
    }
    int[] parameterTypes = new int[params.size()];
    for (int i = 0; i < parameterTypes.length; i++) {
      parameterTypes[i] = params.getValueMeta(i).getType();
    }
    KeptQuery kept = keptQuery;
    if (kept != null
        && pstmt != null
        && pstmt == kept.statement()
        && kept.sql().equals(sql)
        && Arrays.equals(kept.parameterTypes(), parameterTypes)
        && kept.fetchMode() == fetchMode
        && kept.lazyConversion() == lazyConversion
        && kept.rowLimit() == rowlimit
        && kept.queryTimeoutSeconds() == statementQueryTimeoutSeconds) {
      try {
        log.snap(Metrics.METRIC_DATABASE_OPEN_QUERY_START, databaseMeta.getName());
        log.snap(Metrics.METRIC_DATABASE_SQL_VALUES_START, databaseMeta.getName());
        setValues(params, data);
        log.snap(Metrics.METRIC_DATABASE_SQL_VALUES_STOP, databaseMeta.getName());
        log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_START, databaseMeta.getName());
        ResultSet res = pstmt.executeQuery();
        log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_STOP, databaseMeta.getName());
        // As openQuery does: see the comment there.
        rowMeta = getRowInfo(res.getMetaData(), databaseMeta.isMySqlVariant(), lazyConversion);
        return res;
      } catch (SQLException ex) {
        closeKeptQuery();
        throw new HopDatabaseException("An error occurred executing SQL: " + Const.CR + sql, ex);
      } catch (Exception e) {
        closeKeptQuery();
        throw new HopDatabaseException("An error occurred executing SQL:" + Const.CR + sql, e);
      } finally {
        log.snap(Metrics.METRIC_DATABASE_OPEN_QUERY_STOP, databaseMeta.getName());
      }
    }

    closeKeptQuery();
    ResultSet res = openQuery(sql, params, data, fetchMode, lazyConversion);
    keptQuery =
        new KeptQuery(
            pstmt,
            sql,
            parameterTypes,
            fetchMode,
            lazyConversion,
            rowlimit,
            statementQueryTimeoutSeconds);
    return res;
  }

  /** Closes the statement {@link #openQueryKeepingStatement} kept, if it is still open. */
  private void closeKeptQuery() {
    KeptQuery kept = keptQuery;
    keptQuery = null;
    if (kept != null && kept.statement() == pstmt && pstmt != null) {
      try {
        closeJdbcPreparedStatement(pstmt);
      } catch (SQLException e) {
        log.logError("Unable to close the kept query statement", e);
      }
      pstmt = null;
    }
  }

  private boolean canWeSetFetchSize(Statement statement) throws SQLException {
    return databaseMeta.isFetchSizeSupported()
        // Deprecated path. Which drivers accept a fetch size is a capability, and the two named
        // here should answer it themselves.
        && (statement.getMaxRows() > 0
            || databaseMeta.getIDatabase().isPostgresVariant()
            || (databaseMeta.isMySqlVariant() && databaseMeta.isStreamingResults()));
  }

  public ResultSet openQuery(PreparedStatement ps, IRowMeta params, Object[] data)
      throws HopDatabaseException {
    ResultSet res;

    // Create a Statement
    try {
      log.snap(Metrics.METRIC_DATABASE_OPEN_QUERY_START, databaseMeta.getName());

      log.snap(Metrics.METRIC_DATABASE_SQL_VALUES_START, databaseMeta.getName());
      setValues(params, data, ps); // set the parameters!
      log.snap(Metrics.METRIC_DATABASE_SQL_VALUES_STOP, databaseMeta.getName());

      if (canWeSetFetchSize(ps)) {
        int maxRows = ps.getMaxRows();
        int fs = Const.FETCH_SIZE <= maxRows ? maxRows : Const.FETCH_SIZE;
        // mysql have some restriction on fetch size assignment
        // Deprecated path. See setMysqlFetchSize: a fetch size restriction the dialect should own.
        if (databaseMeta.isMySqlVariant()) {
          setMysqlFetchSize(ps, fs, maxRows);
        } else {
          // other databases seems not.
          ps.setFetchSize(fs);
        }

        ps.setFetchDirection(ResultSet.FETCH_FORWARD);
      }

      if (rowlimit > 0 && databaseMeta.supportsSetMaxRows()) {
        ps.setMaxRows(rowlimit);
      }

      log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_START, databaseMeta.getName());
      res = ps.executeQuery();
      log.snap(Metrics.METRIC_DATABASE_EXECUTE_SQL_STOP, databaseMeta.getName());

      // MySQL Hack only. It seems too much for the cursor type of operation on
      // MySQL, to have another cursor opened
      // to get the length of a String field. So, on MySQL, we ignore the length
      // of Strings in result rows.
      //
      // A prepared statement always returns the same result layout, so the row metadata only has to
      // be derived the first time we see this statement. Rebuilding it on every execution costs one
      // plugin class load per column and dominates transforms which execute the statement once per
      // incoming row, such as Database Join.
      //
      if (ps != openQueryStatement || openQueryRowMeta == null) {
        log.snap(Metrics.METRIC_DATABASE_GET_ROW_META_START, databaseMeta.getName());
        // Deprecated path. Same reported-length question as in openQuery above.
        openQueryRowMeta = getRowInfo(res.getMetaData(), databaseMeta.isMySqlVariant(), false);
        openQueryStatement = ps;
        log.snap(Metrics.METRIC_DATABASE_GET_ROW_META_STOP, databaseMeta.getName());
      }
      rowMeta = openQueryRowMeta;
    } catch (SQLException ex) {
      throw new HopDatabaseException("ERROR executing query", ex);
    } catch (Exception e) {
      throw new HopDatabaseException("ERROR executing query", e);
    } finally {
      log.snap(Metrics.METRIC_DATABASE_OPEN_QUERY_STOP, databaseMeta.getName());
    }

    return res;
  }

  void setMysqlFetchSize(PreparedStatement ps, int fs, int getMaxRows)
      throws SQLException, HopDatabaseException {
    if (databaseMeta.isStreamingResults() && getDatabaseMetaData().getDriverMajorVersion() == 3) {
      ps.setFetchSize(Integer.MIN_VALUE);
    } else if (fs <= getMaxRows) {
      // do not set fetch size more than max rows can returns
      ps.setFetchSize(fs);
    }
  }

  /**
   * Returns a RowMeta describing the fields of a table expression.
   *
   * <p>Note that this implementation makes use of a SQL statement in order to populate the
   * ValueMeta object in the RowMeta it returns. This is sometimes necessary when the caller needs
   * the ValueMeta values to be properly casted.
   *
   * <p>In cases where a simple list of columns is required, it is preferable to use {@link
   * #getTableFieldsMeta(String, String)}. This other method will not use a SQL query and will
   * populate whatever information it can using @link {@link DatabaseMetaData#getColumns(String,
   * String, String, String)}.
   *
   * @param tableName This is the properly quoted, and schema prefixed table name.
   */
  public IRowMeta getTableFields(String tableName) throws HopDatabaseException {
    return getQueryFields(databaseMeta.getSqlQueryFields(tableName), false);
  }

  public IRowMeta getQueryFields(String sql, boolean param) throws HopDatabaseException {
    return getQueryFields(sql, param, null, null);
  }

  /**
   * See if the table specified exists by reading
   *
   * @param tableName The name of the table to check.<br>
   *     This is supposed to be the properly quoted name of the table or the complete schema-table
   *     name combination.
   * @return true if the table exists, false if it doesn't.
   */
  private boolean checkTableExists(String tableName) throws HopDatabaseException {
    try {
      if (log.isDebug()) {
        log.logDebug("Checking if table [" + tableName + "] exists!");
      }
      // Just try to read from the table.
      String sql = databaseMeta.getSqlTableExists(tableName);
      return existenceProbeSucceeds(sql);
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Unable to check if table ["
              + tableName
              + "] exists on connection ["
              + databaseMeta.getName()
              + "]",
          e);
    }
  }

  /**
   * Runs the dialect's table or column existence query and reports whether it could be executed and
   * its first row read. Any failure doing so means the object is not there, as it did when this was
   * a full {@link #getOneRow(String)}. Only the answer matters, so no row metadata is derived from
   * the result, at most one row is fetched, and the statement is closed even when the query fails:
   * Table exists and Column exists ask this once per row.
   *
   * <p>On a database where a failed statement aborts the transaction until it is rolled back
   * (PostgreSQL and its look-alikes, see {@link IDatabase#isUseSafePoints()}), a connection without
   * auto-commit runs the query behind a savepoint. A missing table or column then leaves the
   * transaction of a transactional pipeline or workflow usable, so the CREATE TABLE or ALTER TABLE
   * that usually follows the check can still run.
   *
   * <p>The answer only depends on the query. When the query ran but its savepoint could not be
   * released, the object is still there. When the savepoint could not be rolled back, the
   * transaction stays aborted; that is logged as an error, because the statement after the check
   * will fail on it. When the savepoint could not be set, the query runs without one, as it did
   * before savepoints were used here: a failure is then no answer about the object.
   */
  private boolean existenceProbeSucceeds(String sql) {
    try {
      if (isExistenceProbeBehindSavepoint()) {
        return existenceProbeBehindSavepointSucceeds(sql);
      }
      return existenceProbeWithoutSavepointSucceeds(sql);
    } catch (Exception e) {
      logExistenceProbeFailure(sql, e);
      return false;
    }
  }

  private boolean existenceProbeWithoutSavepointSucceeds(String sql) {
    try {
      runExistenceProbe(sql);
      return true;
    } catch (Exception e) {
      logExistenceProbeFailure(sql, e);
      return false;
    }
  }

  private boolean existenceProbeBehindSavepointSucceeds(String sql) {
    // runInSavepoint only starts the work once the savepoint is set.
    AtomicBoolean savepointSet = new AtomicBoolean(false);
    AtomicBoolean queryRan = new AtomicBoolean(false);
    try {
      runInSavepoint(
          () -> {
            savepointSet.set(true);
            runExistenceProbe(sql);
            queryRan.set(true);
            return null;
          });
      return true;
    } catch (Exception e) {
      if (!savepointSet.get()) {
        // No savepoint means no answer yet: run the check without one.
        log.logError(
            "Unable to set a savepoint for the existence check ["
                + sql
                + "], running it without one: if it fails, the transaction is aborted",
            e);
        return existenceProbeWithoutSavepointSucceeds(sql);
      }
      if (queryRan.get()) {
        log.logError(
            "The existence check [" + sql + "] ran, but its savepoint could not be released", e);
        return true;
      }
      // runInSavepoint adds a failed rollback to the failure of the query.
      for (Throwable rollbackFailure : e.getSuppressed()) {
        log.logError(
            "Unable to roll back to the savepoint of the failed existence check ["
                + sql
                + "]: the transaction stays aborted",
            rollbackFailure);
      }
      logExistenceProbeFailure(sql, e);
      return false;
    }
  }

  private void logExistenceProbeFailure(String sql, Exception e) {
    // Any failure running the query means the object is not there, as with getOneRow, which
    // wrapped every exception of the query in a HopDatabaseException.
    if (log.isDebug()) {
      log.logDebug("Existence check [" + sql + "] failed: " + e.getMessage());
    }
  }

  private boolean isExistenceProbeBehindSavepoint() {
    if (!databaseMeta.getIDatabase().isUseSafePoints()) {
      return false;
    }
    try {
      return !connection.getAutoCommit();
    } catch (SQLException e) {
      return false;
    }
  }

  private void runExistenceProbe(String sql) throws HopDatabaseException {
    Statement statement = null;
    try {
      statement = connection.createStatement();
      if (databaseMeta.supportsSetMaxRows()) {
        try {
          statement.setMaxRows(1);
        } catch (SQLException e) {
          // Only an optimisation: read the first row of whatever comes back.
        }
      }
      applyStatementQueryTimeout(statement);
      try (ResultSet resultSet = statement.executeQuery(databaseMeta.stripCR(sql))) {
        resultSet.next();
      }
    } catch (SQLException e) {
      throw new HopDatabaseException(e);
    } finally {
      if (statement != null) {
        try {
          statement.close();
        } catch (SQLException e) {
          log.logError("Unable to close the existence check statement", e);
        }
      }
    }
  }

  /**
   * See if the table specified exists.
   *
   * <p>This is a smarter implementation of {@link #checkTableExists(String)} where metadata is used
   * first and we only use statements when absolutely necessary.
   *
   * <p>Contrary to previous versions of similar duplicated methods, this implementation does not
   * require quoted identifiers.
   *
   * @param tableName The unquoted name of the table to check.<br>
   *     This is NOT the properly quoted name of the table or the complete schema-table name
   *     combination.
   * @param schema The unquoted name of the schema.
   * @return true if the table exists, false if it doesn't.
   */
  public boolean checkTableExists(String schema, String tableName) throws HopDatabaseException {
    return checkTableExists(databaseMeta.getQuotedSchemaTableCombination(this, schema, tableName));
  }

  /**
   * See if the column specified exists by reading the metadata first, execution last.
   *
   * <p>This is a smarter implementation of {@link #checkTableExists(String)} where metadata is used
   * first and we only use statements when absolutely necessary.
   *
   * <p>Contrary to previous versions of similar duplicated methods, this implementation does not
   * require quoted identifiers.
   *
   * @param schemaname The name of the schema to check.
   * @param tableName The name of the table to check.
   * @param columnName The name of the column to check.
   * @return true if the table exists, false if it doesn't.
   */
  public boolean checkColumnExists(String schemaname, String tableName, String columnName)
      throws HopDatabaseException {
    return checkColumnExists(
        databaseMeta.quoteField(columnName),
        databaseMeta.getQuotedSchemaTableCombination(this, schemaname, tableName));
  }

  /**
   * See if the column specified exists by reading
   *
   * @param columnName The name of the column to check.
   * @param tableName The name of the table to check.<br>
   *     This is supposed to be the properly quoted name of the table or the complete schema-table
   *     name combination.
   * @return true if the table exists, false if it doesn't.
   */
  private boolean checkColumnExists(String columnName, String tableName)
      throws HopDatabaseException {
    try {
      if (log.isDebug()) {
        log.logDebug(
            "Checking if column [" + columnName + "] exists in table [" + tableName + "] !");
      }

      // Just try to read from the table.
      String sql = databaseMeta.getSqlColumnExists(columnName, tableName);
      return existenceProbeSucceeds(sql);
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Unable to check if column ["
              + columnName
              + "] exists in table ["
              + tableName
              + "] on connection ["
              + databaseMeta.getName()
              + "]",
          e);
    }
  }

  /**
   * Check whether the sequence exists, Oracle only!
   *
   * @param sequenceName The name of the sequence
   * @return true if the sequence exists.
   */
  public boolean checkSequenceExists(String sequenceName) throws HopDatabaseException {
    return checkSequenceExists(null, sequenceName);
  }

  /**
   * Check whether the sequence exists, Oracle only!
   *
   * @param sequenceName The name of the sequence
   * @return true if the sequence exists.
   */
  public boolean checkSequenceExists(String schemaName, String sequenceName)
      throws HopDatabaseException {
    boolean retval = false;

    if (!databaseMeta.supportsSequences()) {
      return retval;
    }

    String schemaSequence =
        databaseMeta.getQuotedSchemaTableCombination(this, schemaName, sequenceName);
    try {
      //
      // Get the info from the data dictionary...
      //
      String sql = databaseMeta.getSqlSequenceExists(schemaSequence);
      ResultSet res = openQuery(sql);
      if (res != null) {
        Object[] row = getRow(res);
        if (row != null) {
          retval = true;
        }
        closeQuery(res);
      }
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Unexpected error checking whether or not sequence [" + schemaSequence + "] exists", e);
    }

    return retval;
  }

  /**
   * Check if an index on certain fields in a table exists.
   *
   * @param tableName The table on which the index is checked
   * @param idxFields The fields on which the indexe is checked
   * @return True if the index exists
   */
  public boolean checkIndexExists(String tableName, String[] idxFields)
      throws HopDatabaseException {
    return checkIndexExists(null, tableName, idxFields);
  }

  /**
   * Check if an index on certain fields in a table exists.
   *
   * @param schemaName The schema on which the index is checked
   * @param tableName The table on which the index is checked
   * @param idxFields The fields on which the indexe is checked
   * @return True if the index exists
   */
  public boolean checkIndexExists(String schemaName, String tableName, String[] idxFields)
      throws HopDatabaseException {
    String schemaTable = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);
    if (!checkTableExists(schemaTable)) {
      return false;
    }

    if (log.isDebug()) {
      log.logDebug(
          "CheckIndexExists() table = " + schemaTable + " type = " + databaseMeta.getPluginId());
    }

    return databaseMeta.getIDatabase().hasIndex(this, schemaName, schemaTable, idxFields);
  }

  public String getCreateIndexStatement(
      String tableName,
      String indexname,
      String[] idxFields,
      boolean tk,
      boolean unique,
      boolean bitmap,
      boolean semiColon) {
    return getCreateIndexStatement(
        null, tableName, indexname, idxFields, tk, unique, bitmap, semiColon);
  }

  public String getCreateIndexStatement(
      String schemaname,
      String tableName,
      String indexname,
      String[] idxFields,
      boolean tk,
      boolean unique,
      boolean bitmap,
      boolean semiColon) {
    StringBuilder crIndex = new StringBuilder();
    IDatabase iDatabase = databaseMeta.getIDatabase();

    // Exasol does not support explicit handling of indexes
    // Deprecated path. Whether a database has indexes at all belongs in its own DDL, next to
    // the other index handling.
    if (iDatabase.isExasolVariant()) {
      return "";
    }

    crIndex.append("CREATE ");

    // Deprecated path. Whether a technical key implies a unique index is dialect DDL.
    if (unique || (tk && iDatabase.isSybaseVariant())) {
      crIndex.append("UNIQUE ");
    }

    if (bitmap && databaseMeta.supportsBitmapIndex()) {
      crIndex.append("BITMAP ");
    }

    crIndex.append("INDEX ").append(databaseMeta.quoteField(indexname)).append(" ");
    crIndex.append("ON ");
    // assume table has already been quoted (and possibly includes schema)
    crIndex.append(tableName);
    crIndex.append("(");
    for (int i = 0; i < idxFields.length; i++) {
      if (i > 0) {
        crIndex.append(", ");
      }
      crIndex.append(databaseMeta.quoteField(idxFields[i]));
    }
    crIndex.append(")").append(Const.CR);

    crIndex.append(iDatabase.getIndexTablespaceDDL(variables, databaseMeta));

    if (semiColon) {
      crIndex.append(";").append(Const.CR);
    }

    return crIndex.toString();
  }

  public String getCreateSequenceStatement(
      String sequence, long startAt, long incrementBy, long maxValue, boolean semiColon) {
    return getCreateSequenceStatement(
        null,
        sequence,
        Long.toString(startAt),
        Long.toString(incrementBy),
        Long.toString(maxValue),
        semiColon);
  }

  public String getCreateSequenceStatement(
      String sequence, String startAt, String incrementBy, String maxValue, boolean semiColon) {
    return getCreateSequenceStatement(null, sequence, startAt, incrementBy, maxValue, semiColon);
  }

  public String getCreateSequenceStatement(
      String schemaName,
      String sequence,
      long startAt,
      long incrementBy,
      long maxValue,
      boolean semiColon) {
    return getCreateSequenceStatement(
        schemaName,
        sequence,
        Long.toString(startAt),
        Long.toString(incrementBy),
        Long.toString(maxValue),
        semiColon);
  }

  public String getCreateSequenceStatement(
      String schemaName,
      String sequenceName,
      String startAt,
      String incrementBy,
      String maxValue,
      boolean semiColon) {
    String crSeq = "";

    if (Utils.isEmpty(sequenceName)) {
      return crSeq;
    }

    if (databaseMeta.supportsSequences()) {
      String schemaSequence =
          databaseMeta.getQuotedSchemaTableCombination(this, schemaName, sequenceName);
      crSeq += "CREATE SEQUENCE " + schemaSequence + " " + Const.CR; // Works
      // for
      // both
      // Oracle
      // and
      // PostgreSQL
      // :-)
      crSeq += "START WITH " + startAt + " " + Const.CR;
      crSeq += "INCREMENT BY " + incrementBy + " " + Const.CR;
      if (maxValue != null) {
        // "-1" means there is no maxvalue, must be handles different by DB2 /
        // AS400
        //
        if (databaseMeta.supportsSequenceNoMaxValueOption() && maxValue.trim().equals("-1")) {
          IDatabase iDatabase = databaseMeta.getIDatabase();
          crSeq += iDatabase.getSequenceNoMaxValueOption() + Const.CR;
        } else {
          // set the max value
          crSeq += "MAXVALUE " + maxValue + Const.CR;
        }
      }

      if (semiColon) {
        crSeq += ";" + Const.CR;
      }
    }

    return crSeq;
  }

  /**
   * Returns a RowMeta describing the fields of a table.
   *
   * <p>This is a lighter implementation of {@link #getTableFields(String)} where metadata is used
   * first and we only use statements when absolutely necessary.
   *
   * <p>Note that the ValueMeta returned here will not contain any actual values and as such, this
   * method should be used whenever a simple list of columns is required, and we're not planning on
   * looking at the actual data.
   *
   * <p>Contrary to previous versions of similar duplicated methods, this implementation does not
   * require quoted identifiers.
   *
   * @param schemaName The unquoted schema name. Can be null.
   * @param tableName The unquoted table name. Cannot be null.
   */
  public IRowMeta getTableFieldsMeta(String schemaName, String tableName)
      throws HopDatabaseException {
    String tableSchema = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);
    String sql = databaseMeta.getSqlQueryFields(tableSchema);
    return getQueryFields(sql, false);
  }

  public IRowMeta getQueryFields(String sql, boolean param, IRowMeta inform, Object[] data)
      throws HopDatabaseException {
    IRowMeta fields = null;
    DbCache dbcache = DbCache.getInstance();

    DbCacheEntry entry = null;

    // Check the cache first!
    //
    if (dbcache != null) {
      entry = createDbCacheEntry(sql);
      fields = dbcache.get(entry);
      if (fields != null) {
        return fields;
      }
    }
    if (connection == null) {
      return null; // Cache test without connect.
    }

    // Remember the generation before asking the database. A clear that lands while the query is in
    // flight has to discard this row: it describes the layout from before the clear, and storing
    // it would put those columns straight back. See DbCache.putIfCurrent.
    int generationAtQuery = dbcache == null ? 0 : dbcache.getGeneration();

    // No cache entry found

    // The new method of retrieving the query fields fails on Oracle because
    // they failed to implement the getMetaData method on a prepared statement.
    // (!!!)
    // Even recent drivers like 10.2 fail because of it.
    //
    // There might be other databases that don't support it (we have no
    // knowledge of this at the time of writing).
    // If we discover other RDBMSs, we will create an interface for it.
    // For now, we just try to get the field layout on the re-bound in the
    // exception block below.
    //
    try {
      if (databaseMeta.supportsPreparedStatementMetadataRetrieval()) {
        fields = getQueryFieldsFromPreparedStatement(sql);
      } else if (isDataServiceConnection()) {
        // Data services return Hop type names on SOURCE_* columns. Standard JDBC getColumns()
        // does not, so ordinary databases go straight to the fallback.
        fields = getQueryFieldsFromDatabaseMetaData(sql);
      } else {
        fields = getQueryFieldsFallback(sql, param, inform, data);
      }
    } catch (Exception e) {
      // Only recover from the prepared-statement / data-service paths. The else branch already
      // ran the fallback; calling it again would execute the user's SQL twice.
      if (databaseMeta.supportsPreparedStatementMetadataRetrieval() || isDataServiceConnection()) {
        fields = getQueryFieldsFallback(sql, param, inform, data);
      } else if (e instanceof HopDatabaseException hopDatabaseException) {
        throw hopDatabaseException;
      } else {
        throw new HopDatabaseException(e);
      }
    }

    // Store in cache when this read still belongs to the generation it started in.
    if (dbcache != null && fields != null) {
      dbcache.putIfCurrent(entry, fields, generationAtQuery);
    }

    return fields;
  }

  /**
   * The key of a query in the database cache. Next to the name of the connection it covers every
   * setting that decides which database answers and how names in the SQL are looked up there. One
   * setting too many costs a query, one too few returns the fields of another database.
   *
   * @param sql the query
   * @return the key, or null when the connection can't be resolved and nothing should be cached
   */
  private DbCacheEntry createDbCacheEntry(String sql) {
    List<String> settings = new ArrayList<>();
    try {
      settings.add(databaseMeta.getPluginId());
      // The configured URL, also with an SSH tunnel: the local port of a tunnel is different every
      // time. Which network that URL is valid in depends on the servers the tunnel goes through.
      settings.add(resolve(databaseMeta.getURL(this)));
      settings.add(resolve(databaseMeta.getUsername()));
      settings.add(resolve(databaseMeta.getConnectSql()));
      if (databaseMeta.isSshTunnelEnabled()) {
        settings.add(resolve(databaseMeta.getSshTunnelHost()));
        settings.add(resolve(databaseMeta.getSshTunnelPort()));
        for (SshJumpHost jumpHost : databaseMeta.getSshTunnelJumpHosts()) {
          settings.add(resolve(jumpHost.getHost()));
          settings.add(resolve(jumpHost.getPort()));
        }
      }
      // Not every database has its options in the URL.
      new TreeMap<>(databaseMeta.getExtraOptionsMap())
          .forEach(
              (option, value) -> {
                settings.add(resolve(option));
                settings.add(resolve(value));
              });
    } catch (Exception e) {
      // Connecting reports what is wrong. The message is left out here: it can hold the URL.
      log.logDebug("The database cache is not used: the connection settings can't be resolved");
      return null;
    }
    return new DbCacheEntry(
        databaseMeta.getName(), DbCacheEntry.fingerprint(settings.toArray(new String[0])), sql);
  }

  private boolean isDataServiceConnection() {
    return DATA_SERVICES_PLUGIN_ID.equals(databaseMeta.getPluginId());
  }

  public IRowMeta getQueryFieldsFromPreparedStatement(String sql) throws Exception {
    PreparedStatement preparedStatement = null;
    try {
      preparedStatement =
          connection.prepareStatement(
              databaseMeta.stripCR(sql), ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
      preparedStatement.setMaxRows(1);
      ResultSetMetaData rsmd = preparedStatement.getMetaData();
      return getRowInfo(rsmd, false, false);
    } catch (Exception e) {
      throw new Exception(e);
    } finally {
      if (preparedStatement != null) {
        try {
          preparedStatement.close();
        } catch (SQLException e) {
          throw new HopDatabaseException(
              "Unable to close prepared statement after determining SQL layout", e);
        }
      }
    }
  }

  public IRowMeta getQueryFieldsFromDatabaseMetaData() throws Exception {
    return this.getQueryFieldsFromDatabaseMetaData(null);
  }

  private IRowMeta getQueryFieldsFromDatabaseMetaData(String sql) throws Exception {

    try (ResultSet columns =
        connection
            .getMetaData()
            .getColumns("", "", StringUtils.isNotBlank(sql) ? sql : databaseMeta.getName(), "")) {
      IRowMeta rowMeta = new RowMeta();
      while (columns.next()) {
        IValueMeta valueMeta = null;
        String name = columns.getString("COLUMN_NAME");
        String comments = columns.getString("REMARKS");
        String type = columns.getString("SOURCE_DATA_TYPE");
        int size = columns.getInt("COLUMN_SIZE");
        valueMeta =
            switch (type) {
              case "Integer", "Long" -> new ValueMetaInteger();
              case "BigDecimal", "BigNumber" -> new ValueMetaBigNumber();
              case "Double", "Number" -> new ValueMetaNumber();
              case "String" -> new ValueMetaString();
              case "Date" -> new ValueMetaDate();
              case "Boolean" -> new ValueMetaBoolean();
              case "Binary" -> new ValueMetaBinary();
              case "Timestamp" -> new ValueMetaTimestamp();
              case "Internet Address" -> new ValueMetaInternetAddress();
              default -> valueMeta;
            };
        if (valueMeta != null) {
          valueMeta.setName(name);
          valueMeta.setComments(comments);
          valueMeta.setLength(size);
          valueMeta.setOriginalColumnTypeName(type);

          valueMeta.setConversionMask(columns.getString("SOURCE_MASK"));
          valueMeta.setDecimalSymbol(columns.getString("SOURCE_DECIMAL_SYMBOL"));
          valueMeta.setGroupingSymbol(columns.getString("SOURCE_GROUPING_SYMBOL"));
          valueMeta.setCurrencySymbol(columns.getString("SOURCE_CURRENCY_SYMBOL"));

          rowMeta.addValueMeta(valueMeta);
        } else {
          log.logBasic(
              "Database.getQueryFields() IValueMeta mapping not resolved for the column " + name);
          rowMeta = null;
          break;
        }
      }
      if (rowMeta != null && !rowMeta.isEmpty()) {
        return rowMeta;
      } else {
        throw new Exception("Error in Database.getQueryFields()");
      }
    }
  }

  public IRowMeta getQueryFieldsFallback(String sql, boolean param, IRowMeta inform, Object[] data)
      throws HopDatabaseException {
    IRowMeta fields;

    try {
      if ((inform == null
              // Hack for MSSQL jtds 1.2 when using xxx NOT IN yyy we have to use a
              // prepared statement (see BugID 3214)
              // Deprecated path. A jtds driver bug, which the dialect should declare rather than
              // core
              // recognising the vendor.
              && databaseMeta.getIDatabase().isMsSqlServerVariant())
          || databaseMeta.getIDatabase().isSupportsResultSetMetadataRetrievalOnly()) {
        selStmt =
            connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
        try {
          if (databaseMeta.isFetchSizeSupported() && selStmt.getMaxRows() >= 1) {
            // Deprecated path. Another fetch size restriction belonging to the dialect.
            if (databaseMeta.getIDatabase().isMySqlVariant()) {
              selStmt.setFetchSize(Integer.MIN_VALUE);
            } else {
              selStmt.setFetchSize(1);
            }
          }
          if (databaseMeta.supportsSetMaxRows()) {
            selStmt.setMaxRows(1);
          }

          ResultSet r = selStmt.executeQuery(databaseMeta.stripCR(sql));
          try {
            fields = getRowInfo(r.getMetaData(), false, false);
          } finally { // avoid leaking resources
            r.close();
          }
        } finally { // avoid leaking resources
          selStmt.close();
          selStmt = null;
        }
      } else {
        PreparedStatement ps = connection.prepareStatement(databaseMeta.stripCR(sql));
        try {
          if (param) {
            IRowMeta par = inform;

            if (par == null || par.isEmpty()) {
              par = getParameterMetaData(ps);
            }

            if (par == null || par.isEmpty()) {
              par = getParameterMetaData(sql, inform, data);
            }

            setValues(par, data, ps);
          }
          ResultSet r = ps.executeQuery();
          try {
            //
            // If we're in this private fallback method, it's because the databasemeta returns false
            // for
            // supportsPreparedStatementMetadataRetrieval() or because we got an exception trying to
            // do
            // it the other way. In either case, there is no reason for us to ever try getting the
            // prepared
            // statement's metadata. The right answer is to directly get the resultset metadata.
            //
            // If the PreparedStatement can't get us the metadata, try using the ResultSet's
            // metadata
            ResultSetMetaData metadata = r.getMetaData();
            fields = getRowInfo(metadata, false, false);
          } finally { // should always use a try/finally to avoid leaks
            r.close();
          }
        } finally { // should always use a try/finally to avoid leaks
          closeJdbcPreparedStatement(ps);
        }
      }
    } catch (Exception ex) {
      throw new HopDatabaseException("Couldn't get field info from [" + sql + "]" + Const.CR, ex);
    }

    return fields;
  }

  public void closeQuery(ResultSet res) throws HopDatabaseException {
    // close everything involved in the query!
    keptQuery = null;
    try {
      if (res != null) {
        res.close();
      }
      if (selStmt != null) {
        selStmt.close();
        selStmt = null;
      }
      if (pstmt != null) {
        forgetOpenQueryRowMeta(pstmt);
        closeJdbcPreparedStatement(pstmt);
        pstmt = null;
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException("Couldn't close query: resultset or prepared statements", ex);
    }
  }

  /**
   * Build the row using ResultSetMetaData rsmd
   *
   * @param rm The resultset metadata to inquire
   * @param ignoreLength true if you want to ignore the length (workaround for MySQL bug/problem)
   * @param lazyConversion true if lazy conversion needs to be enabled where possible
   */
  private IRowMeta getRowInfo(ResultSetMetaData rm, boolean ignoreLength, boolean lazyConversion)
      throws HopDatabaseException {
    try {
      log.snap(Metrics.METRIC_DATABASE_GET_ROW_META_START, databaseMeta.getName());

      if (rm == null) {
        throw new HopDatabaseException(
            "No result set metadata available to retrieve row metadata!");
      }

      IRowMeta rowMeta = new RowMeta();

      try {
        int nrcols = rm.getColumnCount();
        for (int i = 1; i <= nrcols; i++) {
          IValueMeta valueMeta = getValueFromSqlType(rm, i, ignoreLength, lazyConversion);
          rowMeta.addValueMeta(valueMeta);
        }
        return rowMeta;
      } catch (SQLException ex) {
        throw new HopDatabaseException("Error getting row information from database: ", ex);
      }
    } finally {
      log.snap(Metrics.METRIC_DATABASE_GET_ROW_META_STOP, databaseMeta.getName());
    }
  }

  private static boolean ddlCompatible =
      Const.toBoolean(EnvUtil.getSystemProperty(Const.HOP_DB_DDL_COMPATIBLE, "false"));

  private IValueMeta getValueFromSqlType(
      ResultSetMetaData rm, int columnIndex, boolean ignoreLength, boolean lazyConversion)
      throws HopDatabaseException, SQLException {
    // Extract the name from the result set metadata...
    //
    String name;
    // Deprecated path. getLegacyColumnName is already on the dialect; only the decision to
    // call it is still made by vendor name, and the dialect can make that too.
    if (databaseMeta.isMySqlVariant()) {
      name =
          databaseMeta.getIDatabase().getLegacyColumnName(getDatabaseMetaData(), rm, columnIndex);
    } else {
      name = rm.getColumnName(columnIndex);
    }

    // Check the name, sometimes it's empty.
    //
    if (Utils.isEmpty(name) || Const.onlySpaces(name)) {
      name = "Field" + (columnIndex + 1);
    }

    IValueMeta valueMeta;
    if (ddlCompatible) {
      // Classic approach is to ask all value metadata data types for advice
      // on which data type the database column maps to best.
      //
      valueMeta =
          getDataTypeFromAllValueMetaLegacy(rm, columnIndex, ignoreLength, lazyConversion, name);
    } else {
      // Map obvious JDBC types to Hop data types first, then fall back to value meta plugins
      // for specialized types (UUID, INET, JSON, and so on).
      //
      valueMeta = getDataTypeFromKnownSqlType(rm, columnIndex, ignoreLength, lazyConversion, name);
      if (valueMeta == null) {
        valueMeta =
            getDataTypeFromAllValueMetaLegacy(rm, columnIndex, ignoreLength, lazyConversion, name);
      }
    }

    if (valueMeta != null) {
      return valueMeta;
    }

    throw new HopDatabaseException(
        "Unable to handle database column '"
            + name
            + "', on column index "
            + columnIndex
            + " : not a handled data type");
  }

  /**
   * Map well-known JDBC {@link Types} values to Hop value metadata. Returns {@code null} when the
   * SQL type is not one of the standard mappings so that specialized value meta plugins can handle
   * it.
   *
   * <p>The dialect-specific branches this used to carry are the dialects' own rules now, so this
   * asks {@link DatabaseTypeMapper}: the dialect's rules first, then the standard JDBC mapping.
   */
  private IValueMeta getDataTypeFromKnownSqlType(
      ResultSetMetaData rm,
      int columnIndex,
      boolean ignoreLength,
      boolean lazyConversion,
      String name)
      throws HopDatabaseException, SQLException {
    DatabaseColumn column = DatabaseColumn.of(rm, columnIndex, name);
    return DatabaseTypeMapper.getValueMeta(
        this, databaseMeta, column, ignoreLength, lazyConversion);
  }

  private IValueMeta getDataTypeFromAllValueMetaLegacy(
      ResultSetMetaData rm, int i, boolean ignoreLength, boolean lazyConversion, String name)
      throws HopDatabaseException {
    IValueMeta valueMeta = null;
    for (IValueMeta valueMetaClass : valueMetaPluginClasses) {
      IValueMeta v =
          valueMetaClass.getValueFromSqlType(
              this, databaseMeta, name, rm, i, ignoreLength, lazyConversion);
      if (v != null) {
        valueMeta = v;
        break;
      }
    }
    return valueMeta;
  }

  public boolean absolute(ResultSet rs, int position) throws HopDatabaseException {
    try {
      return rs.absolute(position);
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to move resultset to position " + position, e);
    }
  }

  public boolean relative(ResultSet rs, int rows) throws HopDatabaseException {
    try {
      return rs.relative(rows);
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to move the resultset forward " + rows + " rows", e);
    }
  }

  public void afterLast(ResultSet rs) throws HopDatabaseException {
    try {
      rs.afterLast();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to move resultset to after the last position", e);
    }
  }

  public void first(ResultSet rs) throws HopDatabaseException {
    try {
      rs.first();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to move resultset to the first position", e);
    }
  }

  /**
   * Get a row from the resultset. Do not use lazy conversion
   *
   * @param rs The resultset to get the row from
   * @return one row or null if no row was found on the resultset or if an error occurred.
   */
  public Object[] getRow(ResultSet rs) throws HopDatabaseException {
    return getRow(rs, false);
  }

  /**
   * Get a row from the resultset.
   *
   * @param rs The resultset to get the row from
   * @param lazyConversion set to true if strings need to have lazy conversion enabled
   * @return one row or null if no row was found on the resultset or if an error occurred.
   */
  public Object[] getRow(ResultSet rs, boolean lazyConversion) throws HopDatabaseException {
    if (rowMeta == null) {
      ResultSetMetaData rsmd = null;
      try {
        rsmd = rs.getMetaData();
      } catch (SQLException e) {
        throw new HopDatabaseException("Unable to retrieve metadata from resultset", e);
      }

      rowMeta = getRowInfo(rsmd, false, lazyConversion);
    }

    return getRow(rs, null, rowMeta);
  }

  /**
   * Get a row from the resultset.
   *
   * @param rs The resultset to get the row from
   * @return one row or null if no row was found on the resultset or if an error occurred.
   */
  public Object[] getRow(ResultSet rs, ResultSetMetaData dummy, IRowMeta rowInfo)
      throws HopDatabaseException {
    long startTime = System.currentTimeMillis();

    try {

      int nrcols = rowInfo.size();
      Object[] data = RowDataUtil.allocateRowData(nrcols);

      if (rs.next()) {
        for (int i = 0; i < nrcols; i++) {
          IValueMeta val = rowInfo.getValueMeta(i);

          data[i] = databaseMeta.getValueFromResultSet(rs, val, i);
        }
      } else {
        data = null;
      }

      return data;
    } catch (Exception ex) {
      if (parentLoggingObject != null
          && parentLoggingObject.getObjectType() == LoggingObjectType.TRANSFORM) {
        throw new HopDatabaseException(
            BaseMessages.getString(
                PKG,
                "Database.Exception.UnableToReadTransformRow",
                parentLoggingObject.getObjectName()),
            ex);
      }
      throw new HopDatabaseException("Couldn't get row from result set", ex);
    } finally {
      if (log.isGatheringMetrics()) {
        long time = System.currentTimeMillis() - startTime;
        log.snap(Metrics.METRIC_DATABASE_GET_ROW_SUM_TIME, databaseMeta.getName(), time);
        log.snap(Metrics.METRIC_DATABASE_GET_ROW_MIN_TIME, databaseMeta.getName(), time);
        log.snap(Metrics.METRIC_DATABASE_GET_ROW_MAX_TIME, databaseMeta.getName(), time);
        log.snap(Metrics.METRIC_DATABASE_GET_ROW_COUNT, databaseMeta.getName());
      }
    }
  }

  public void printSqlException(SQLException ex) {
    log.logError("==> SQLException: ");
    while (ex != null) {
      log.logError("Message:   " + ex.getMessage());
      log.logError("SQLState:  " + ex.getSQLState());
      log.logError("ErrorCode: " + ex.getErrorCode());
      ex = ex.getNextException();
      log.logError("");
    }
  }

  public void setLookup(
      String table,
      String[] codes,
      String[] condition,
      String[] gets,
      String[] rename,
      String orderby)
      throws HopDatabaseException {
    setLookup(table, codes, condition, gets, rename, orderby, false);
  }

  public void setLookup(
      String schema,
      String table,
      String[] codes,
      String[] condition,
      String[] gets,
      String[] rename,
      String orderby)
      throws HopDatabaseException {
    setLookup(schema, table, codes, condition, gets, rename, orderby, false);
  }

  public void setLookup(
      String tableName,
      String[] codes,
      String[] condition,
      String[] gets,
      String[] rename,
      String orderby,
      boolean checkForMultipleResults)
      throws HopDatabaseException {
    setLookup(null, tableName, codes, condition, gets, rename, orderby, checkForMultipleResults);
  }

  // Lookup certain fields in a table
  public void setLookup(
      String schemaName,
      String tableName,
      String[] codes,
      String[] condition,
      String[] gets,
      String[] rename,
      String orderby,
      boolean checkForMultipleResults)
      throws HopDatabaseException {
    try {
      log.snap(Metrics.METRIC_DATABASE_SET_LOOKUP_START, databaseMeta.getName());

      String table = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);

      StringBuilder sql = new StringBuilder();
      sql.append("SELECT ");

      for (int i = 0; i < gets.length; i++) {
        if (i != 0) {
          sql.append(", ");
        }
        sql.append(databaseMeta.quoteField(gets[i]));
        if (rename != null && rename[i] != null && !gets[i].equalsIgnoreCase(rename[i])) {
          sql.append(" AS ").append(databaseMeta.quoteField(rename[i]));
        }
      }

      sql.append(" FROM ").append(table).append(" WHERE ");

      for (int i = 0; i < codes.length; i++) {
        if (i != 0) {
          sql.append(" AND ");
        }
        sql.append(databaseMeta.quoteField(codes[i]));
        if (CONST_BETWEEN.equalsIgnoreCase(condition[i])) {
          sql.append(CONST_BETWEEN_AND);
        } else if (CONST_IS_NULL.equalsIgnoreCase(condition[i])
            || CONST_IS_NOT_NULL.equalsIgnoreCase(condition[i])) {
          sql.append(" ").append(condition[i]).append(" ");
        } else {
          sql.append(" ").append(condition[i]).append(" ? ");
        }
      }

      if (!Utils.isEmpty(orderby)) {
        sql.append(" ORDER BY ").append(orderby);
      }

      try {
        if (log.isDetailed()) {
          log.logDetailed("Setting preparedStatement to [" + sql + "]");
        }
        // The statement this replaces may come back from the driver for this SQL: forget its
        // layout.
        lookupRowMetas.forget(prepStatementLookup);
        prepStatementLookup = connection.prepareStatement(databaseMeta.stripCR(sql));
        if (!checkForMultipleResults && databaseMeta.supportsSetMaxRows()) {
          prepStatementLookup.setMaxRows(1); // alywas get only 1 line back!
        }
      } catch (SQLException ex) {
        throw new HopDatabaseException("Unable to prepare statement for update [" + sql + "]", ex);
      }
    } finally {
      log.snap(Metrics.METRIC_DATABASE_SET_LOOKUP_STOP, databaseMeta.getName());
    }
  }

  public boolean prepareUpdate(String table, String[] codes, String[] condition, String[] sets) {
    return prepareUpdate(null, table, codes, condition, sets);
  }

  // Lookup certain fields in a table
  public boolean prepareUpdate(
      String schemaName, String tableName, String[] codes, String[] condition, String[] sets) {
    try {
      log.snap(Metrics.METRIC_DATABASE_PREPARE_UPDATE_START, databaseMeta.getName());

      StringBuilder sql = new StringBuilder(128);

      String schemaTable =
          databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);

      sql.append(databaseMeta.getSqlUpdateStmt(schemaTable));

      for (int i = 0; i < sets.length; i++) {
        if (i != 0) {
          sql.append(",   ");
        }
        sql.append(databaseMeta.quoteField(sets[i]));
        sql.append(" = ?").append(Const.CR);
      }

      sql.append("WHERE ");

      for (int i = 0; i < codes.length; i++) {
        if (i != 0) {
          sql.append("AND   ");
        }
        sql.append(databaseMeta.quoteField(codes[i]));
        if (CONST_BETWEEN.equalsIgnoreCase(condition[i])) {
          sql.append(CONST_BETWEEN_AND);
        } else if (CONST_IS_NULL.equalsIgnoreCase(condition[i])
            || CONST_IS_NOT_NULL.equalsIgnoreCase(condition[i])) {
          sql.append(' ').append(condition[i]).append(' ');
        } else {
          sql.append(' ').append(condition[i]).append(" ? ");
        }
      }

      try {
        String s = sql.toString();
        if (log.isDetailed()) {
          log.logDetailed("Setting update preparedStatement to [" + s + "]");
        }
        prepStatementUpdate = connection.prepareStatement(databaseMeta.stripCR(s));
      } catch (SQLException ex) {
        printSqlException(ex);
        return false;
      }

      return true;
    } finally {
      log.snap(Metrics.METRIC_DATABASE_PREPARE_UPDATE_STOP, databaseMeta.getName());
    }
  }

  /**
   * Prepare a delete statement by giving it the tableName, fields and conditions to work with.
   *
   * @param table The table-name to delete in
   * @param codes
   * @param condition
   * @return true when everything went OK, false when something went wrong.
   */
  public boolean prepareDelete(String table, String[] codes, String[] condition) {
    return prepareDelete(null, table, codes, condition);
  }

  /**
   * Prepare a delete statement by giving it the tableName, fields and conditions to work with.
   *
   * @param schemaName the schema-name to delete in
   * @param tableName The table-name to delete in
   * @param codes
   * @param condition
   * @return true when everything went OK, false when something went wrong.
   */
  public boolean prepareDelete(
      String schemaName, String tableName, String[] codes, String[] condition) {
    try {
      log.snap(Metrics.METRIC_DATABASE_PREPARE_DELETE_START, databaseMeta.getName());

      StringBuilder sql = new StringBuilder();

      String table = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);
      sql.append(databaseMeta.getSqlDeleteStmt(table)).append(Const.CR);
      sql.append("WHERE ");

      for (int i = 0; i < codes.length; i++) {
        if (i != 0) {
          sql.append("AND   ");
        }
        sql.append(codes[i]);
        if (CONST_BETWEEN.equalsIgnoreCase(condition[i])) {
          sql.append(CONST_BETWEEN_AND);
        } else if (CONST_IS_NULL.equalsIgnoreCase(condition[i])
            || CONST_IS_NOT_NULL.equalsIgnoreCase(condition[i])) {
          sql.append(" ").append(condition[i]).append(" ");
        } else {
          sql.append(" ").append(condition[i]).append(" ? ");
        }
      }

      try {
        if (log.isDetailed()) {
          log.logDetailed("Setting update preparedStatement to [" + sql + "]");
        }
        prepStatementUpdate = connection.prepareStatement(databaseMeta.stripCR(sql));
      } catch (SQLException ex) {
        printSqlException(ex);
        return false;
      }

      return true;
    } finally {
      log.snap(Metrics.METRIC_DATABASE_PREPARE_DELETE_STOP, databaseMeta.getName());
    }
  }

  public void setProcLookup(
      String proc, String[] arg, String[] argdir, int[] argtype, String returnvalue, int returntype)
      throws HopDatabaseException {
    try {
      log.snap(Metrics.METRIC_DATABASE_PREPARE_DBPROC_START, databaseMeta.getName());
      StringBuilder sql = new StringBuilder();
      int pos = 0;

      sql.append("{ ");
      if (!Utils.isEmpty(returnvalue)) {
        sql.append("? = ");
      }
      sql.append("call " + proc + " ");

      if (arg.length > 0) {
        sql.append("(");
      }

      for (int i = 0; i < arg.length; i++) {
        if (i != 0) {
          sql.append(", ");
        }
        sql.append(" ?");
      }

      if (arg.length > 0) {
        sql.append(")");
      }

      sql.append("}");

      try {
        if (log.isDetailed()) {
          log.logDetailed("DBA setting callableStatement to [" + sql + "]");
        }
        cstmt = connection.prepareCall(sql.toString());
        pos = 1;
        if (!Utils.isEmpty(returnvalue)) {
          switch (returntype) {
            case IValueMeta.TYPE_NUMBER:
              cstmt.registerOutParameter(pos, java.sql.Types.DOUBLE);
              break;
            case IValueMeta.TYPE_BIGNUMBER:
              cstmt.registerOutParameter(pos, java.sql.Types.DECIMAL);
              break;
            case IValueMeta.TYPE_INTEGER:
              cstmt.registerOutParameter(pos, java.sql.Types.BIGINT);
              break;
            case IValueMeta.TYPE_STRING:
              cstmt.registerOutParameter(pos, java.sql.Types.VARCHAR);
              break;
            case IValueMeta.TYPE_DATE:
              cstmt.registerOutParameter(pos, java.sql.Types.TIMESTAMP);
              break;
            case IValueMeta.TYPE_BOOLEAN:
              cstmt.registerOutParameter(pos, java.sql.Types.BOOLEAN);
              break;
            default:
              break;
          }
          pos++;
        }
        for (int i = 0; i < arg.length; i++) {
          if (argdir[i].equalsIgnoreCase("OUT") || argdir[i].equalsIgnoreCase(CONST_INOUT)) {
            switch (argtype[i]) {
              case IValueMeta.TYPE_NUMBER:
                cstmt.registerOutParameter(i + pos, java.sql.Types.DOUBLE);
                break;
              case IValueMeta.TYPE_BIGNUMBER:
                cstmt.registerOutParameter(i + pos, java.sql.Types.DECIMAL);
                break;
              case IValueMeta.TYPE_INTEGER:
                cstmt.registerOutParameter(i + pos, java.sql.Types.BIGINT);
                break;
              case IValueMeta.TYPE_STRING:
                cstmt.registerOutParameter(i + pos, java.sql.Types.VARCHAR);
                break;
              case IValueMeta.TYPE_DATE:
                cstmt.registerOutParameter(i + pos, java.sql.Types.TIMESTAMP);
                break;
              case IValueMeta.TYPE_BOOLEAN:
                cstmt.registerOutParameter(i + pos, java.sql.Types.BOOLEAN);
                break;
              default:
                break;
            }
          }
        }
      } catch (SQLException ex) {
        throw new HopDatabaseException("Unable to prepare database procedure call", ex);
      }
    } finally {
      log.snap(Metrics.METRIC_DATABASE_PREPARE_DBPROC_STOP, databaseMeta.getName());
    }
  }

  public Object[] getLookup() throws HopDatabaseException {
    return getLookup(prepStatementLookup, false);
  }

  public Object[] getLookup(boolean failOnMultipleResults) throws HopDatabaseException {
    return getLookup(failOnMultipleResults, false);
  }

  public Object[] getLookup(boolean failOnMultipleResults, boolean lazyConversion)
      throws HopDatabaseException {
    return getLookup(prepStatementLookup, failOnMultipleResults, lazyConversion);
  }

  public Object[] getLookup(PreparedStatement ps) throws HopDatabaseException {
    return getLookup(ps, false);
  }

  public Object[] getLookup(PreparedStatement ps, boolean failOnMultipleResults)
      throws HopDatabaseException {
    return getLookup(ps, failOnMultipleResults, false);
  }

  public Object[] getLookup(
      PreparedStatement ps, boolean failOnMultipleResults, boolean lazyConversion)
      throws HopDatabaseException {
    ResultSet res = null;
    // The layout reported afterwards is that of this lookup, or none when it fails.
    rowMeta = null;
    try {
      log.snap(Metrics.METRIC_DATABASE_GET_LOOKUP_START, databaseMeta.getName());
      res = ps.executeQuery();

      rowMeta = getLookupRowMeta(ps, res, lazyConversion);
      Object[] ret = getRow(res, null, rowMeta);

      if (failOnMultipleResults && ret != null && res.next()) {
        // if the previous row was null, there's no reason to try res.next()
        // again.
        // on DB2 this will even cause an exception (because of the buggy DB2
        // JDBC driver).
        throw new HopDatabaseException(
            "Only 1 row was expected as a result of a lookup, and at least 2 were found!");
      }
      return ret;
    } catch (SQLException ex) {
      throw new HopDatabaseException("Error looking up row in database", ex);
    } finally {
      try {
        if (res != null) {
          res.close(); // close resultset!
        }
      } catch (SQLException e) {
        throw new HopDatabaseException("Unable to close resultset after looking up data", e);
      } finally {
        log.snap(Metrics.METRIC_DATABASE_GET_LOOKUP_STOP, databaseMeta.getName());
      }
    }
  }

  /**
   * The layout of the rows a lookup statement returns: derived from the result set of this very
   * statement, with this lazy conversion flag, and reused while the statement answers the same
   * columns (#9679).
   */
  private IRowMeta getLookupRowMeta(PreparedStatement ps, ResultSet res, boolean lazyConversion)
      throws HopDatabaseException, SQLException {
    ResultSetMetaData rsmd;
    try {
      rsmd = res.getMetaData();
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to retrieve metadata from resultset", e);
    }
    IRowMeta cached = lookupRowMetas.get(ps, lazyConversion, rsmd);
    if (cached != null) {
      return cached;
    }
    IRowMeta derived = getRowInfo(rsmd, false, lazyConversion);
    lookupRowMetas.put(ps, lazyConversion, rsmd, derived);
    return derived;
  }

  public DatabaseMetaData getDatabaseMetaData() throws HopDatabaseException {
    if (dbmd == null) {
      try {
        log.snap(Metrics.METRIC_DATABASE_GET_DBMETA_START, databaseMeta.getName());

        if (connection == null) {
          throw new HopDatabaseException(
              BaseMessages.getString(
                  PKG, "Database.Exception.EmptyConnectionError", databaseMeta.getDatabaseName()));
        }

        dbmd = connection.getMetaData(); // Only get the metadata once!
      } catch (Exception e) {
        throw new HopDatabaseException(
            BaseMessages.getString(PKG, "Database.Exception.UnableToGetMetadata"), e);
      } finally {
        log.snap(Metrics.METRIC_DATABASE_GET_DBMETA_STOP, databaseMeta.getName());
      }
    }
    return dbmd;
  }

  public String getDDL(String tableName, IRowMeta fields) throws HopDatabaseException {
    return getDDL(tableName, fields, null, false, null, true);
  }

  public String getDDL(
      String tableName, IRowMeta fields, String tk, boolean useAutoIncrement, String pk)
      throws HopDatabaseException {
    return getDDL(tableName, fields, tk, useAutoIncrement, pk, true);
  }

  public String getDDL(
      String tableName,
      IRowMeta fields,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon)
      throws HopDatabaseException {
    String retval;

    // First, check for reserved SQL in the input row r...
    databaseMeta.quoteReservedWords(fields);
    String quotedTk = tk != null ? databaseMeta.quoteField(tk) : null;

    if (checkTableExists(tableName)) {
      retval = getAlterTableStatement(tableName, fields, quotedTk, useAutoIncrement, pk, semicolon);
    } else {
      retval =
          getCreateTableStatement(tableName, fields, quotedTk, useAutoIncrement, pk, semicolon);
    }

    return retval;
  }

  /**
   * Tells the dialect what the driver says about the server behind this connection.
   *
   * <p>A dialect covers every version of its database, but a type does not: SQL Server grew a JSON
   * type in 2025 and Oracle in 21c, so the same dialect connected to an older server must write
   * something else. The dialect decides that from the version and type list gathered here, which
   * beats asking the user to tick a box for each type.
   *
   * <p>Read once per connection, and only when a definition is about to be generated, so nothing
   * pays for it on the row paths. A driver that cannot answer leaves the declared types standing.
   */
  private void loadServerInfo() {
    IDatabase iDatabase = databaseMeta.getIDatabase();
    if (iDatabase.getServerInfo() != null || connection == null) {
      return;
    }
    int majorVersion = -1;
    int minorVersion = -1;
    Set<String> typeNames = new HashSet<>();
    try {
      DatabaseMetaData metaData = connection.getMetaData();
      majorVersion = metaData.getDatabaseMajorVersion();
      minorVersion = metaData.getDatabaseMinorVersion();
      try (ResultSet resultSet = metaData.getTypeInfo()) {
        while (resultSet.next()) {
          String typeName = resultSet.getString("TYPE_NAME");
          if (typeName != null) {
            typeNames.add(typeName.trim().toUpperCase(Locale.ROOT));
          }
        }
      }
    } catch (Exception e) {
      // Not knowing is the same as not being told: the declared types stand.
      log.logDebug("Unable to read the server version or its column types from the driver", e);
    }
    iDatabase.setServerInfo(new ServerInfo(majorVersion, minorVersion, typeNames));
  }

  /**
   * Generates SQL
   *
   * @param tableName the table name or schema/table combination: this needs to be quoted properly
   *     in advance.
   * @param fields the fields
   * @param tk the name of the technical key field
   * @param useAutoIncrement true if we need to use auto-increment fields for a primary key
   * @param pk the name of the primary/technical key field
   * @param semicolon append semicolon to the statement
   * @return the SQL needed to create the specified table and fields.
   */
  public String getCreateTableStatement(
      String tableName,
      IRowMeta fields,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon) {
    // Ask the driver about the server before spelling any type out. See loadServerInfo.
    loadServerInfo();

    StringBuilder retval = new StringBuilder();
    IDatabase iDatabase = databaseMeta.getIDatabase();
    retval.append(iDatabase.getCreateTableStatement());

    retval.append(tableName + Const.CR);
    retval.append("(").append(Const.CR);
    for (int i = 0; i < fields.size(); i++) {
      if (i > 0) {
        retval.append(", ");
      } else {
        retval.append("  ");
      }

      IValueMeta v = fields.getValueMeta(i);
      retval.append(databaseMeta.getFieldDefinition(this, v, tk, pk, useAutoIncrement));
    }
    // At the end, before the closing of the statement, we might need to add
    // some constraints...
    // Technical keys
    if (tk != null && databaseMeta.requiresCreateTablePrimaryKeyAppend()) {
      retval.append(", PRIMARY KEY (").append(tk).append(")").append(Const.CR);
    }

    // Primary keys
    if (pk != null && databaseMeta.requiresCreateTablePrimaryKeyAppend()) {
      retval.append(", PRIMARY KEY (").append(pk).append(")").append(Const.CR);
    }
    retval.append(")").append(Const.CR);

    retval.append(databaseMeta.getIDatabase().getDataTablespaceDDL(variables, databaseMeta));

    if (semicolon) {
      retval.append(";");
    }

    return retval.toString();
  }

  /**
   * DDL to recreate a table or view: catalog text when the dialect can read it, otherwise a {@code
   * CREATE TABLE} (or a column-only {@code CREATE VIEW}) from field metadata.
   *
   * @param schemaName schema or catalog, may be {@code null}
   * @param objectName table or view name
   * @param view {@code true} to emit {@code CREATE VIEW}
   * @param fields columns already loaded, or {@code null} to look them up
   */
  public String getObjectDdl(String schemaName, String objectName, boolean view, IRowMeta fields)
      throws HopDatabaseException {
    String qualified = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, objectName);
    String catalog = readCatalogDdl(schemaName, objectName, view);
    if (!Utils.isEmpty(catalog)) {
      if (view && !DatabaseObjectDdl.startsWithCreate(catalog)) {
        return DatabaseObjectDdl.asCreateViewStatement(qualified, catalog);
      }
      return DatabaseObjectDdl.ensureSemicolon(catalog);
    }
    IRowMeta layout = fields;
    if (layout == null || layout.isEmpty()) {
      layout = loadObjectFields(schemaName, objectName, qualified);
    }
    if (view) {
      return DatabaseObjectDdl.synthesizeCreateView(
          qualified, layout, "View definition is not available from the catalog");
    }
    if (layout == null || layout.isEmpty()) {
      return "";
    }
    databaseMeta.quoteReservedWords(layout);
    return getCreateTableStatement(qualified, layout, null, false, null, true);
  }

  private IRowMeta loadObjectFields(String schemaName, String objectName, String qualified)
      throws HopDatabaseException {
    try {
      IRowMeta meta = getTableFieldsMeta(schemaName, objectName);
      if (meta != null && meta.size() > 0) {
        return meta;
      }
    } catch (Exception ignored) {
      // Fall back to the query-based layout.
    }
    return getTableFields(qualified);
  }

  private String readCatalogDdl(String schemaName, String objectName, boolean view) {
    String sql = databaseMeta.getSqlObjectDdl(schemaName, objectName);
    if (Utils.isEmpty(sql) && view) {
      sql = databaseMeta.getSqlViewDefinition(schemaName, objectName);
    }
    if (Utils.isEmpty(sql)) {
      return null;
    }
    try {
      RowMetaAndData row = getOneRow(sql);
      return DatabaseObjectDdl.extractDefinition(row);
    } catch (Exception e) {
      log.logDebug("Unable to read object DDL from the catalog", e);
      return null;
    }
  }

  public String getAlterTableStatement(
      String tableName,
      IRowMeta fields,
      String tk,
      boolean useAutoIncrement,
      String pk,
      boolean semicolon)
      throws HopDatabaseException {
    // Ask the driver about the server before spelling any type out. See loadServerInfo.
    loadServerInfo();

    StringBuilder retval = new StringBuilder();

    // Get the fields that are in the table now:
    IRowMeta tabFields = getTableFields(tableName);

    // Don't forget to quote these as well...
    databaseMeta.quoteReservedWords(tabFields);

    // Find the missing fields
    IRowMeta missing = new RowMeta();
    for (int i = 0; i < fields.size(); i++) {
      IValueMeta v = fields.getValueMeta(i);
      // Not found?
      if (tabFields.searchValueMeta(v.getName()) == null) {
        missing.addValueMeta(v); // nope --> Missing!
      }
    }

    if (!missing.isEmpty()) {
      for (int i = 0; i < missing.size(); i++) {
        IValueMeta v = missing.getValueMeta(i);
        retval.append(
            databaseMeta.getAddColumnStatement(tableName, v, tk, useAutoIncrement, pk, true));
      }
    }

    // Find the surplus fields
    IRowMeta surplus = new RowMeta();
    for (int i = 0; i < tabFields.size(); i++) {
      IValueMeta v = tabFields.getValueMeta(i);
      // Found in table, not in input ?
      if (fields.searchValueMeta(v.getName()) == null) {
        surplus.addValueMeta(v); // yes --> surplus!
      }
    }

    if (!surplus.isEmpty()) {
      for (int i = 0; i < surplus.size(); i++) {
        IValueMeta v = surplus.getValueMeta(i);
        retval.append(
            databaseMeta.getDropColumnStatement(tableName, v, tk, useAutoIncrement, pk, true));
      }
    }

    //
    // OK, see if there are fields for which we need to modify the type...
    // (length, precision)
    //
    IRowMeta modify = new RowMeta();
    for (int i = 0; i < fields.size(); i++) {
      IValueMeta desiredField = fields.getValueMeta(i);
      IValueMeta currentField = tabFields.searchValueMeta(desiredField.getName());
      if (desiredField != null && currentField != null) {
        String desiredDDL =
            databaseMeta.getFieldDefinition(this, desiredField, tk, pk, useAutoIncrement);
        String currentDDL =
            databaseMeta.getFieldDefinition(this, currentField, tk, pk, useAutoIncrement);

        boolean mod = !desiredDDL.equalsIgnoreCase(currentDDL);
        if (mod) {
          modify.addValueMeta(desiredField);
        }
      }
    }

    if (!modify.isEmpty()) {
      for (int i = 0; i < modify.size(); i++) {
        IValueMeta v = modify.getValueMeta(i);
        retval.append(
            databaseMeta.getModifyColumnStatement(tableName, v, tk, useAutoIncrement, pk, true));
      }
    }

    return retval.toString();
  }

  public void truncateTable(String tableName) throws HopDatabaseException {
    if (Utils.isEmpty(connectionGroup)) {
      String truncateStatement = databaseMeta.getTruncateTableStatement(this, null, tableName);
      if (truncateStatement == null) {
        throw new HopDatabaseException(
            CONST_TRUNCATE_NOT_SUPPORTED + databaseMeta.getIDatabase().getPluginName());
      }
      execStatement(truncateStatement);
    } else {
      execStatement(databaseMeta.getSqlDeleteStmt(databaseMeta.quoteField(tableName)));
    }
  }

  public void truncateTable(String schema, String tableName) throws HopDatabaseException {
    if (Utils.isEmpty(connectionGroup)) {
      String truncateStatement = databaseMeta.getTruncateTableStatement(this, schema, tableName);
      if (truncateStatement == null) {
        throw new HopDatabaseException(
            CONST_TRUNCATE_NOT_SUPPORTED + databaseMeta.getIDatabase().getPluginName());
      }
      execStatement(truncateStatement);
    } else {
      execStatement(
          databaseMeta.getSqlDeleteStmt(
              databaseMeta.getQuotedSchemaTableCombination(this, schema, tableName)));
    }
  }

  /**
   * Execute a query and return at most one row from the resultset
   *
   * @param sql The SQL for the query
   * @return one Row with data or null if nothing was found.
   */
  public RowMetaAndData getOneRow(String sql) throws HopDatabaseException {
    ResultSet rs = openQuery(sql);
    if (rs != null) {
      Object[] row = getRow(rs); // One row only

      try {
        rs.close();
      } catch (Exception e) {
        throw new HopDatabaseException("Unable to close resultset", e);
      }

      if (pstmt != null) {
        try {
          closeJdbcPreparedStatement(pstmt);
        } catch (Exception e) {
          throw new HopDatabaseException("Unable to close prepared statement pstmt", e);
        }
        pstmt = null;
      }
      if (selStmt != null) {
        try {
          selStmt.close();
        } catch (Exception e) {
          throw new HopDatabaseException("Unable to close prepared statement sel_stmt", e);
        }
        selStmt = null;
      }
      return new RowMetaAndData(rowMeta, row);
    } else {
      throw new HopDatabaseException("error opening resultset for query: " + sql);
    }
  }

  public RowMeta getMetaFromRow(Object[] row, ResultSetMetaData md)
      throws SQLException, HopDatabaseException {
    RowMeta meta = new RowMeta();

    for (int i = 0; i < md.getColumnCount(); i++) {
      IValueMeta valueMeta = getValueFromSqlType(md, i + 1, true, false);
      meta.addValueMeta(valueMeta);
    }

    return meta;
  }

  // Safe: the stack trace goes to the local stderr only, never to a remote client
  @SuppressWarnings("java:S4507")
  public RowMetaAndData getOneRow(String sql, IRowMeta param, Object[] data)
      throws HopDatabaseException {
    ResultSet rs = openQuery(sql, param, data);
    if (rs != null) {
      Object[] row = getRow(rs); // One value: a number

      rowMeta = null;
      RowMeta tmpMeta = null;
      try {

        ResultSetMetaData md = rs.getMetaData();
        tmpMeta = getMetaFromRow(row, md);

      } catch (Exception e) {
        e.printStackTrace();
      } finally {
        try {
          rs.close();
        } catch (Exception e) {
          log.logError("Unable to close resultset", e);
        }

        if (pstmt != null) {
          try {
            closeJdbcPreparedStatement(pstmt);
          } catch (Exception e) {
            log.logError("Unable to close prepared statement pstmt", e);
          }
          pstmt = null;
        }
        if (selStmt != null) {
          try {
            selStmt.close();
          } catch (Exception e) {
            log.logError("Unable to close prepared statement sel_stmt", e);
          }
          selStmt = null;
        }
      }

      return new RowMetaAndData(tmpMeta, row);
    } else {
      return null;
    }
  }

  public IRowMeta getParameterMetaData(PreparedStatement ps) {
    IRowMeta par = new RowMeta();
    try {
      final var dialect = databaseMeta.getIDatabase();
      final var parameters =
          PreparedStatementParameterTypes.getJdbcParameters(
              ps, dialect != null && dialect.isCachePreparedStatementParameterTypes());
      for (int i = 0; i < parameters.length; i++) {
        final var parameter = parameters[i];
        String name = "par" + (i + 1);
        int sqlType = parameter.type();
        int precision = parameter.precision();
        int scale = parameter.scale();
        DatabaseColumn column = DatabaseColumn.of(name, sqlType, null, precision, scale, precision);
        IValueMeta val = DatabaseTypeMapper.getValueMeta(this, databaseMeta, column, false, false);
        if (val == null) {
          val = new ValueMetaNone(name);
        } else if (isUnsizedExactNumeric(sqlType, precision, scale) && val.isNumber()) {
          // Drivers often report NUMERIC/DECIMAL with precision 0 for untyped parameters.
          // The mapper then yields a double-backed Number; the old parameter path used Integer.
          val = new ValueMetaInteger(name);
        }
        par.addValueMeta(val);
      }
    } catch (AbstractMethodError | Exception e) {
      // Oops: probably the database or JDBC doesn't support it.
      return null;
    }

    return par;
  }

  private static boolean isUnsizedExactNumeric(int sqlType, int precision, int scale) {
    return (sqlType == Types.NUMERIC || sqlType == Types.DECIMAL) && precision <= 0 && scale <= 0;
  }

  /** Parsed SQL parameter information: prepared SQL plus ordered parameter references. */
  public static final class SqlParameterSpec {
    private final String preparedSql;
    private final List<String> parameterReferences;
    private final List<Integer> markerPositions;

    public SqlParameterSpec(String preparedSql, List<String> parameterReferences) {
      this(preparedSql, parameterReferences, List.of());
    }

    public SqlParameterSpec(
        String preparedSql, List<String> parameterReferences, List<Integer> markerPositions) {
      this.preparedSql = preparedSql;
      this.parameterReferences = Collections.unmodifiableList(new ArrayList<>(parameterReferences));
      this.markerPositions = List.copyOf(markerPositions);
    }

    /**
     * Offsets in the source SQL (not the prepared SQL) of the positional '?' markers, in ascending
     * order. Question marks in literals, quoted identifiers, comments and PostgreSQL JSONB
     * operators are not markers, and neither are ?{name} references.
     */
    public List<Integer> getMarkerPositions() {
      return markerPositions;
    }

    public String getPreparedSql() {
      return preparedSql;
    }

    /** Ordered references: named parameter field name or null for positional '?'. */
    public List<String> getParameterReferences() {
      return parameterReferences;
    }

    public int getParameterCount() {
      return parameterReferences.size();
    }
  }

  /**
   * Parse SQL for JDBC parameter markers and ?{name} placeholders.
   *
   * <p>The parser skips SQL text within literals, quoted identifiers and comments. PostgreSQL JSONB
   * operators (?|, ?&amp;, ??, ??|, ??&amp;) are not treated as parameters.
   */
  public static SqlParameterSpec parseSqlParameterSpec(String sourceSql) {
    return parseSqlParameterSpec(sourceSql, SqlSyntax.DEFAULT);
  }

  /**
   * The parts of a dialect's SQL that decide whether a '?' is a parameter marker.
   *
   * @param bracketIdentifiers [identifier] sections are quoted identifiers (SQL Server)
   * @param backslashEscapes a backslash escapes the next character in a string literal (MySQL)
   * @param questionMarkOperators ?|, ?&amp; and ?? are operators (PostgreSQL JSONB), not markers
   */
  public record SqlSyntax(
      boolean bracketIdentifiers, boolean backslashEscapes, boolean questionMarkOperators) {

    /** No dialect known: the rules Hop always used, PostgreSQL JSONB operators included. */
    public static final SqlSyntax DEFAULT = new SqlSyntax(false, false, true);

    /**
     * @param databaseMeta the connection, or null when it is not known
     * @return the rules of the connection's dialect, or {@link #DEFAULT} without one
     */
    public static SqlSyntax of(DatabaseMeta databaseMeta) {
      if (databaseMeta == null || databaseMeta.getIDatabase() == null) {
        return DEFAULT;
      }
      IDatabase dialect = databaseMeta.getIDatabase();
      return new SqlSyntax(
          "[".equals(dialect.getStartQuote()) && "]".equals(dialect.getEndQuote()),
          dialect.isBackslashEscapingStrings(),
          dialect.isQuestionMarkOperators());
    }
  }

  /**
   * Parse SQL for JDBC parameter markers and ?{name} placeholders.
   *
   * <p>The parser skips SQL text within literals, quoted identifiers and comments. PostgreSQL JSONB
   * operators (?|, ?&amp;, ??, ??|, ??&amp;) are not treated as parameters.
   *
   * @param sourceSql the SQL text to parse
   * @param consumeBracketIdentifiers true to treat [identifier] sections as quoted identifiers
   */
  public static SqlParameterSpec parseSqlParameterSpec(
      String sourceSql, boolean consumeBracketIdentifiers) {
    return parseSqlParameterSpec(
        sourceSql,
        new SqlSyntax(
            consumeBracketIdentifiers,
            SqlSyntax.DEFAULT.backslashEscapes(),
            SqlSyntax.DEFAULT.questionMarkOperators()));
  }

  /**
   * Parse SQL for JDBC parameter markers and ?{name} placeholders, with the rules of a dialect.
   *
   * <p>The parser skips SQL text within literals, quoted identifiers and comments, and, for a
   * dialect with them, operators that start with '?'.
   *
   * @param sourceSql the SQL text to parse
   * @param syntax the rules of the dialect, see {@link SqlSyntax#of(DatabaseMeta)}
   */
  public static SqlParameterSpec parseSqlParameterSpec(String sourceSql, SqlSyntax syntax) {
    return scanSqlParameters(sourceSql, syntax, "?", false);
  }

  /**
   * {@code sourceSql} as the database receives it, with each JDBC parameter marker ({@code ?} or
   * {@code ?{name}}) replaced by {@code replacement}: for example to parse a prepared statement
   * with a parser that takes no {@code ?}. What is not a marker is skipped as in {@link
   * #parseSqlParameterSpec(String, SqlSyntax)}, and the JDBC escape {@code ??} of an operator is
   * written as the single {@code ?} the database gets.
   *
   * @param sourceSql the SQL text
   * @param syntax the rules of the dialect, see {@link SqlSyntax#of(DatabaseMeta)}
   * @param replacement the text that takes the place of each parameter, for example {@code NULL}
   */
  public static String replaceSqlParameters(
      String sourceSql, SqlSyntax syntax, String replacement) {
    return scanSqlParameters(sourceSql, syntax, replacement, true).getPreparedSql();
  }

  private static SqlParameterSpec scanSqlParameters(
      String sourceSql, SqlSyntax syntax, String parameterText, boolean unescapeOperators) {
    boolean consumeBracketIdentifiers = syntax.bracketIdentifiers();
    boolean backslashEscapes = syntax.backslashEscapes();
    String sql = Const.NVL(sourceSql, "");
    StringBuilder preparedSql = new StringBuilder(sql.length());
    List<String> parameterReferences = new ArrayList<>();
    List<Integer> markerPositions = new ArrayList<>();

    int index = 0;
    while (index < sql.length()) {
      char c = sql.charAt(index);

      if (c == '-' && index + 1 < sql.length() && sql.charAt(index + 1) == '-') {
        int end = index + 2;
        while (end < sql.length()) {
          char current = sql.charAt(end);
          if (current == '\n' || current == '\r') {
            break;
          }
          end++;
        }
        preparedSql.append(sql, index, end);
        index = end;
        continue;
      }

      if (c == '/' && index + 1 < sql.length() && sql.charAt(index + 1) == '*') {
        int end = index + 2;
        boolean closed = false;
        while (end + 1 < sql.length()) {
          if (sql.charAt(end) == '*' && sql.charAt(end + 1) == '/') {
            end += 2;
            closed = true;
            break;
          }
          end++;
        }
        if (!closed) {
          end = sql.length();
        }
        preparedSql.append(sql, index, end);
        index = end;
        continue;
      }

      if (c == '\'') {
        int end = consumeQuotedSection(sql, index, '\'', true, backslashEscapes);
        preparedSql.append(sql, index, end);
        index = end;
        continue;
      }

      if (c == '"') {
        // MySQL takes "..." for a string literal too, with the same escapes
        int end = consumeQuotedSection(sql, index, '"', true, backslashEscapes);
        preparedSql.append(sql, index, end);
        index = end;
        continue;
      }

      if (c == '`') {
        int end = consumeQuotedSection(sql, index, '`', true, false);
        preparedSql.append(sql, index, end);
        index = end;
        continue;
      }

      if (consumeBracketIdentifiers && c == '[') {
        int end = consumeBracketIdentifier(sql, index);
        preparedSql.append(sql, index, end);
        index = end;
        continue;
      }

      if (c == '$') {
        String tag = getDollarQuoteTag(sql, index);
        if (tag != null) {
          int end = sql.indexOf(tag, index + tag.length());
          if (end < 0) {
            preparedSql.append(sql, index, sql.length());
            break;
          }
          int closeEnd = end + tag.length();
          preparedSql.append(sql, index, closeEnd);
          index = closeEnd;
          continue;
        }
      }

      if (c == '?') {
        if (index + 1 < sql.length() && sql.charAt(index + 1) == '{') {
          int end = sql.indexOf('}', index + 2);
          if (end > index + 2) {
            String fieldName = sql.substring(index + 2, end).trim();
            if (!fieldName.isEmpty()) {
              parameterReferences.add(fieldName);
              preparedSql.append(parameterText);
              index = end + 1;
              continue;
            }
          }
        }

        int jsonbOperatorLength =
            syntax.questionMarkOperators() ? getPostgresJsonbOperatorLength(sql, index) : 0;
        if (jsonbOperatorLength > 0) {
          boolean escaped = sql.charAt(index + 1) == '?';
          preparedSql.append(
              sql, unescapeOperators && escaped ? index + 1 : index, index + jsonbOperatorLength);
          index += jsonbOperatorLength;
          continue;
        }

        parameterReferences.add(null);
        markerPositions.add(index);
        preparedSql.append(parameterText);
        index++;
        continue;
      }

      preparedSql.append(c);
      index++;
    }

    return new SqlParameterSpec(preparedSql.toString(), parameterReferences, markerPositions);
  }

  private static int consumeQuotedSection(
      String sql,
      int startIndex,
      char quoteCharacter,
      boolean allowDoubledQuoteEscape,
      boolean allowBackslashEscape) {
    int index = startIndex + 1;
    while (index < sql.length()) {
      if (allowBackslashEscape && sql.charAt(index) == '\\') {
        // The next character is part of the literal, a quote too
        index += 2;
        continue;
      }
      if (sql.charAt(index) == quoteCharacter) {
        if (allowDoubledQuoteEscape
            && index + 1 < sql.length()
            && sql.charAt(index + 1) == quoteCharacter) {
          index += 2;
          continue;
        }
        return index + 1;
      }
      index++;
    }
    return sql.length();
  }

  private static int consumeBracketIdentifier(String sql, int startIndex) {
    int index = startIndex + 1;
    while (index < sql.length()) {
      if (sql.charAt(index) == ']') {
        if (index + 1 < sql.length() && sql.charAt(index + 1) == ']') {
          index += 2;
          continue;
        }
        return index + 1;
      }
      index++;
    }
    return sql.length();
  }

  private static String getDollarQuoteTag(String sql, int startIndex) {
    if (sql.charAt(startIndex) != '$') {
      return null;
    }
    // A '$' inside an identifier (Oracle V$SESSION, SYS$A$B) does not start a dollar quote
    if (startIndex > 0) {
      char previous = sql.charAt(startIndex - 1);
      if (Character.isLetterOrDigit(previous) || previous == '_' || previous == '$') {
        return null;
      }
    }
    int cursor = startIndex + 1;
    while (cursor < sql.length()) {
      char current = sql.charAt(cursor);
      if (current == '$') {
        return sql.substring(startIndex, cursor + 1);
      }
      if (!(Character.isLetterOrDigit(current) || current == '_')) {
        return null;
      }
      cursor++;
    }
    return null;
  }

  /**
   * Keep PostgreSQL JSONB operators (?|, ?&, ??, ??|, ??&) from being parsed as JDBC parameters.
   */
  private static int getPostgresJsonbOperatorLength(String sql, int questionMarkIndex) {
    int length = sql.length();
    if (questionMarkIndex + 2 < length
        && sql.charAt(questionMarkIndex) == '?'
        && sql.charAt(questionMarkIndex + 1) == '?'
        && (sql.charAt(questionMarkIndex + 2) == '|' || sql.charAt(questionMarkIndex + 2) == '&')
        && !isDoubled(sql, questionMarkIndex + 2)) {
      return 3;
    }

    if (questionMarkIndex + 1 < length && sql.charAt(questionMarkIndex) == '?') {
      char next = sql.charAt(questionMarkIndex + 1);
      if (next == '?') {
        return 2;
      }
      // ?|| and ?&& are a marker before the || (concatenation) or && (array overlap) operator:
      // PostgreSQL has no ?|| or ?&& operator
      if ((next == '|' || next == '&') && !isDoubled(sql, questionMarkIndex + 1)) {
        return 2;
      }
    }
    return 0;
  }

  /** Whether the character at the index is followed by the same character: || or &amp;&amp;. */
  private static boolean isDoubled(String sql, int index) {
    return index + 1 < sql.length() && sql.charAt(index + 1) == sql.charAt(index);
  }

  public int countParameters(String sql) {
    return getSqlParameterSpec(sql).getParameterCount();
  }

  /**
   * Parse SQL for parameter markers with the rules of this connection's dialect: its quoting
   * ([identifier] sections, backslash escapes) and whether it has operators that start with '?'.
   *
   * @param sql the SQL text to parse
   * @return the parsed parameter information
   */
  public SqlParameterSpec getSqlParameterSpec(String sql) {
    return parseSqlParameterSpec(sql, SqlSyntax.of(databaseMeta));
  }

  // Get the fields back from an SQL query
  public IRowMeta getParameterMetaData(String sql, IRowMeta inform, Object[] data) {
    // The database couldn't handle it: try manually!
    int q = countParameters(sql);

    IRowMeta par = new RowMeta();

    if (inform != null && q == inform.size()) {
      for (int i = 0; i < q; i++) {
        IValueMeta inf = inform.getValueMeta(i);
        IValueMeta v = inf.clone();
        par.addValueMeta(v);
      }
    } else {
      for (int i = 0; i < q; i++) {
        IValueMeta v = new ValueMetaNumber("name" + i);
        par.addValueMeta(v);
      }
    }

    return par;
  }

  public synchronized Long getNextValue(String schemaName, String tableName, String valKey)
      throws HopDatabaseException {
    Long nextValue = null;

    String schemaTable = databaseMeta.getQuotedSchemaTableCombination(this, schemaName, tableName);

    String lookup = schemaTable + "." + databaseMeta.quoteField(valKey);

    // Try to find the previous sequence value...
    //
    Counter counter = Counters.getInstance().getCounter(lookup);
    if (counter == null) {
      RowMetaAndData rmad =
          getOneRow("SELECT MAX(" + databaseMeta.quoteField(valKey) + ") FROM " + schemaTable);
      if (rmad != null) {
        long previous;
        try {
          Long tmp = rmad.getRowMeta().getInteger(rmad.getData(), 0);

          // A "select max(x)" on a table with no matching rows will return
          // null.
          if (tmp != null) {
            previous = tmp;
          } else {
            previous = 0L;
          }
        } catch (HopValueException e) {
          throw new HopDatabaseException(
              "Error getting the first long value from the max value returned from table : "
                  + schemaTable);
        }
        counter = new Counter(previous + 1, 1);
        nextValue = counter.getAndNext();

        Counters.getInstance().setCounter(lookup, counter);
      } else {
        throw new HopDatabaseException("Couldn't find maximum key value from table " + schemaTable);
      }
    } else {
      nextValue = counter.getAndNext();
    }

    return nextValue;
  }

  @Override
  public String toString() {
    if (databaseMeta != null) {
      return databaseMeta.getName();
    } else {
      return "-";
    }
  }

  public boolean isSystemTable(String tableName) {
    return databaseMeta.isSystemTable(tableName);
  }

  /**
   * Reads the result of an SQL query into an ArrayList
   *
   * @param sql The SQL to launch
   * @param limit {@literal <=0} means unlimited, otherwise this specifies the maximum number of
   *     rows read.
   * @return An ArrayList of rows.
   * @throws HopDatabaseException if something goes wrong.
   */
  public List<Object[]> getRows(String sql, int limit) throws HopDatabaseException {
    return getRows(sql, limit, null);
  }

  /**
   * Reads the result of an SQL query into an ArrayList
   *
   * @param sql The SQL to launch
   * @param limit {@literal <=0} means unlimited, otherwise this specifies the maximum number of
   *     rows read.
   * @param monitor The progress monitor to update while getting the rows.
   * @return An ArrayList of rows.
   * @throws HopDatabaseException if something goes wrong.
   */
  public List<Object[]> getRows(String sql, int limit, IProgressMonitor monitor)
      throws HopDatabaseException {

    return getRows(sql, null, null, ResultSet.FETCH_FORWARD, false, limit, monitor);
  }

  /**
   * Reads the result of an SQL query into an ArrayList.
   *
   * @param sql The SQL to launch
   * @param params The types of any parameters to be passed to the query
   * @param data The values of any parameters to be passed to the query
   * @param fetchMode The fetch mode for the query (ResultSet.FETCH_FORWARD, e.g.)
   * @param lazyConversion Whether to perform lazy conversion of the values
   * @param limit {@literal <=0} means unlimited, otherwise this specifies the maximum number of
   *     rows read.
   * @param monitor The progress monitor to update while getting the rows.
   * @return An ArrayList of rows.
   * @throws HopDatabaseException if something goes wrong.
   */
  public List<Object[]> getRows(
      String sql,
      IRowMeta params,
      Object[] data,
      int fetchMode,
      boolean lazyConversion,
      int limit,
      IProgressMonitor monitor)
      throws HopDatabaseException {
    if (monitor != null) {
      monitor.setTaskName("Opening query...");
    }
    // openQuery honours setQueryLimit via Statement.setMaxRows. The limit argument used to only
    // stop the client read loop, so drivers that buffer the result still fetched the whole table.
    int previousLimit = rowlimit;
    if (limit > 0) {
      setQueryLimit(limit);
    }
    try {
      ResultSet rset = openQuery(sql, params, data, fetchMode, lazyConversion);
      return getRows(rset, limit, monitor);
    } finally {
      rowlimit = previousLimit;
    }
  }

  /**
   * Reads the result of a ResultSet into an ArrayList
   *
   * @param rset the ResultSet to read out
   * @param limit {@literal <=0} means unlimited, otherwise this specifies the maximum number of
   *     rows read.
   * @param monitor The progress monitor to update while getting the rows.
   * @return An ArrayList of rows.
   * @throws HopDatabaseException if something goes wrong.
   */
  public List<Object[]> getRows(ResultSet rset, int limit, IProgressMonitor monitor)
      throws HopDatabaseException {
    try {
      List<Object[]> result = new ArrayList<>();
      boolean stop = false;
      int i = 0;

      if (rset != null) {
        if (monitor != null && limit > 0) {
          monitor.beginTask("Reading rows...", limit);
        }
        while ((limit <= 0 || i < limit) && !stop) {
          Object[] row = getRow(rset);
          if (row != null) {
            result.add(row);
            i++;
          } else {
            stop = true;
          }
          if (monitor != null && limit > 0) {
            monitor.worked(1);
          }
          if (monitor != null && monitor.isCanceled()) {
            break;
          }
        }
        closeQuery(rset);
        if (monitor != null) {
          monitor.done();
        }
      }

      return result;
    } catch (Exception e) {
      throw new HopDatabaseException("Unable to get list of rows from ResultSet : ", e);
    }
  }

  public List<Object[]> getFirstRows(String tableName, int limit) throws HopDatabaseException {
    return getFirstRows(tableName, limit, null);
  }

  /**
   * Get the first rows from a table (for preview)
   *
   * @param tableName The table name (or schema/table combination): this needs to be quoted properly
   * @param limit limit {@literal <=0} means unlimited, otherwise this specifies the maximum number
   *     of rows read.
   * @param monitor The progress monitor to update while getting the rows.
   * @return An ArrayList of rows.
   * @throws HopDatabaseException in case something goes wrong
   */
  public List<Object[]> getFirstRows(String tableName, int limit, IProgressMonitor monitor)
      throws HopDatabaseException {
    // How a database limits rows is its own syntax, so it is asked rather than recognised here.
    // Some put the clause directly after SELECT and others at the end of the statement, so both
    // are asked for. The row count is capped while reading in any case, so a dialect offering
    // neither simply fetches a little more than it needs.
    String prefix = limit > 0 ? databaseMeta.getLimitClausePrefix(limit) : "";
    String sql = "SELECT" + prefix + " * FROM " + tableName;

    if (limit > 0) {
      sql += databaseMeta.getLimitClause(limit);
    }

    return getRows(sql, limit, monitor);
  }

  public IRowMeta getReturnRowMeta() {
    return rowMeta;
  }

  public String[] getTableTypes() throws HopDatabaseException {
    try (ResultSet resultSet = getDatabaseMetaData().getTableTypes()) {
      ArrayList<String> types = new ArrayList<>();
      while (resultSet.next()) {
        String ttype = resultSet.getString("TABLE_TYPE");
        types.add(ttype);
      }

      types.sort(String.CASE_INSENSITIVE_ORDER);
      return types.toArray(new String[0]);
    } catch (SQLException e) {
      throw new HopDatabaseException("Unable to get table types from database!", e);
    }
  }

  public String[] getTablenames() throws HopDatabaseException {
    return getTablenames(false);
  }

  public String[] getTablenames(boolean includeSchema) throws HopDatabaseException {
    return getTablenames(null, includeSchema);
  }

  public String[] getTablenames(String schemanamein, boolean includeSchema)
      throws HopDatabaseException {
    return getTablenames(schemanamein, includeSchema, null);
  }

  public String[] getTablenames(
      String schemanamein, boolean includeSchema, Map<String, String> props)
      throws HopDatabaseException {
    return outputNames(getListedTables(schemanamein, includeSchema, props));
  }

  /**
   * List the tables with the names {@link #getTablenames(String, boolean, Map)} returns, sorted on
   * those names, keeping the catalog and schema of each table for lookups that need them.
   *
   * @param schemanamein The schema to list, null for all schemas (or the user's schema on databases
   *     that list tables per user).
   * @param includeSchema Put the schema in the output name.
   * @param props Extra table properties that have to match, may be null.
   */
  public List<ListedDatabaseObject> getListedTables(
      String schemanamein, boolean includeSchema, Map<String, String> props)
      throws HopDatabaseException {
    return listObjects(getTableObjectNames(schemanamein, props), includeSchema, true);
  }

  public Map<String, Collection<String>> getTableMap() throws HopDatabaseException {
    return getTableMap(null);
  }

  public Map<String, Collection<String>> getTableMap(String schemanamein)
      throws HopDatabaseException {
    return getTableMap(schemanamein, null);
  }

  public Map<String, Collection<String>> getTableMap(String schemanamein, Map<String, String> props)
      throws HopDatabaseException {
    Map<String, Collection<String>> tableMap = new HashMap<>();
    for (DatabaseObjectName table : getTableObjectNames(schemanamein, props)) {
      multimapPut(table.schemaOrCatalog(), table.name(), tableMap);
    }

    if (log.isDetailed()) {
      log.logDetailed(CONST_READ + multimapSize(tableMap) + " table names from db meta-data.");
    }

    return tableMap;
  }

  /**
   * List the tables with their catalog and schema kept apart, for lookups that need both, like
   * {@link #getPrimaryKeyColumnNames(String, String, String)}.
   *
   * @param schemanamein The schema to list, null for all schemas (or the user's schema on databases
   *     that list tables per user).
   * @param props Extra table properties that have to match, may be null.
   */
  public List<DatabaseObjectName> getTableObjectNames(
      String schemanamein, Map<String, String> props) throws HopDatabaseException {
    String schemaname = schemanamein;
    if (schemaname == null && databaseMeta.useSchemaNameForTableList()) {

      schemaname = resolve(databaseMeta.getUsername()).toUpperCase();
    }
    List<DatabaseObjectName> tables = new ArrayList<>();
    try (ResultSet alltables =
        getDatabaseMetaData().getTables(null, schemaname, null, databaseMeta.getTableTypes())) {
      while (alltables.next()) {
        DatabaseObjectName table = readObjectName(alltables, "table");

        // Check for any extra properties that might require validation
        if (Utils.isEmpty(props) || matchesTableProperties(alltables, props)) {
          tables.add(table);
        }
      }
    } catch (SQLException e) {
      log.logError("Error getting tablenames from schema [" + schemaname + "]");
    }
    return tables;
  }

  private boolean matchesTableProperties(ResultSet alltables, Map<String, String> props)
      throws SQLException {
    for (Map.Entry<String, String> prop : props.entrySet()) {
      String tableProperty = alltables.getString(prop.getKey());
      if (tableProperty != null && tableProperty.equals(prop.getValue())) {
        return true;
      }
    }
    return false;
  }

  /** Read the catalog, schema and name of the current row of a {@code getTables()} result. */
  private DatabaseObjectName readObjectName(ResultSet resultSet, String kind) throws SQLException {
    String cat = "";
    try {
      cat = resultSet.getString(CONST_TABLE_CAT);
    } catch (Exception e) {
      // ignore
      if (log.isDebug()) {
        log.logDebug("Error getting " + kind + "s for field TABLE_CAT (ignored): " + e);
      }
    }

    String schema = "";
    try {
      schema = resultSet.getString(CONST_TABLE_SCHEM);
    } catch (Exception e) {
      // ignore
      if (log.isDebug()) {
        log.logDebug("Error getting " + kind + "s for field TABLE_SCHEM (ignored): " + e);
      }
    }

    DatabaseObjectName objectName =
        new DatabaseObjectName(cat, schema, resultSet.getString(TABLES_META_DATA_TABLE_NAME));

    if (log.isRowLevel()) {
      log.logRowlevel(
          toString(),
          "got "
              + kind
              + " from meta-data: "
              + databaseMeta.getQuotedSchemaTableCombination(
                  this, objectName.schemaOrCatalog(), objectName.name()));
    }
    return objectName;
  }

  public String[] getViews() throws HopDatabaseException {
    return getViews(false);
  }

  public String[] getViews(boolean includeSchema) throws HopDatabaseException {
    return getViews(null, includeSchema);
  }

  public String[] getViews(String schemanamein, boolean includeSchema) throws HopDatabaseException {
    return outputNames(getListedViews(schemanamein, includeSchema));
  }

  /**
   * List the views with the names {@link #getViews(String, boolean)} returns, sorted on those
   * names, keeping the catalog and schema of each view for lookups that need them.
   *
   * @param schemanamein The schema to list, null for all schemas (or the user's schema on databases
   *     that list tables per user).
   * @param includeSchema Put the schema in the output name.
   */
  public List<ListedDatabaseObject> getListedViews(String schemanamein, boolean includeSchema)
      throws HopDatabaseException {
    return listObjects(getViewObjectNames(schemanamein), includeSchema, false);
  }

  /**
   * Pair each object with its output name and sort on that name.
   *
   * @param quoteWithoutSchema quote the name also when the schema is left out, as is done for
   *     tables but not for views.
   */
  private List<ListedDatabaseObject> listObjects(
      List<DatabaseObjectName> objectNames, boolean includeSchema, boolean quoteWithoutSchema) {
    List<ListedDatabaseObject> objects = new ArrayList<>();
    for (DatabaseObjectName object : objectNames) {
      String outputName;
      if (includeSchema) {
        outputName =
            databaseMeta.getQuotedSchemaTableCombination(
                this, object.schemaOrCatalog(), object.name());
      } else if (quoteWithoutSchema) {
        outputName = databaseMeta.getQuotedSchemaTableCombination(this, null, object.name());
      } else {
        outputName = object.name();
      }
      objects.add(new ListedDatabaseObject(object, outputName));
    }
    objects.sort(
        Comparator.comparing(ListedDatabaseObject::outputName, String.CASE_INSENSITIVE_ORDER));
    return objects;
  }

  /**
   * The output names, with an object that is listed twice under the same schema (or catalog) and
   * name counted once, as in {@link #getTableMap(String)} and {@link #getViewMap(String)}.
   */
  private static String[] outputNames(List<ListedDatabaseObject> objects) {
    Set<DatabaseObjectName> seen = new HashSet<>();
    List<String> names = new ArrayList<>();
    for (ListedDatabaseObject listed : objects) {
      DatabaseObjectName object = listed.object();
      if (seen.add(new DatabaseObjectName(null, object.schemaOrCatalog(), object.name()))) {
        names.add(listed.outputName());
      }
    }
    return names.toArray(new String[0]);
  }

  public Map<String, Collection<String>> getViewMap() throws HopDatabaseException {
    return getViewMap(null);
  }

  public Map<String, Collection<String>> getViewMap(String schemanamein)
      throws HopDatabaseException {
    Map<String, Collection<String>> viewMap = new HashMap<>();
    for (DatabaseObjectName view : getViewObjectNames(schemanamein)) {
      multimapPut(view.schemaOrCatalog(), view.name(), viewMap);
    }

    if (log.isDetailed()) {
      log.logDetailed(CONST_READ + multimapSize(viewMap) + " views from db meta-data.");
    }

    return viewMap;
  }

  /**
   * List the views with their catalog and schema kept apart.
   *
   * @param schemanamein The schema to list, null for all schemas (or the user's schema on databases
   *     that list tables per user).
   */
  public List<DatabaseObjectName> getViewObjectNames(String schemanamein)
      throws HopDatabaseException {
    if (!databaseMeta.supportsViews()) {
      return Collections.emptyList();
    }

    String schemaname = schemanamein;
    if (schemaname == null && databaseMeta.useSchemaNameForTableList()) {
      schemaname = resolve(databaseMeta.getUsername()).toUpperCase();
    }

    List<DatabaseObjectName> views = new ArrayList<>();
    try (ResultSet allviews =
        getDatabaseMetaData().getTables(null, schemaname, null, databaseMeta.getViewTypes())) {
      while (allviews.next()) {
        views.add(readObjectName(allviews, "view"));
      }
    } catch (SQLException e) {
      throw new HopDatabaseException("Error getting views from schema [" + schemaname + "]", e);
    }
    return views;
  }

  public String[] getSynonyms() throws HopDatabaseException {
    return getSynonyms(false);
  }

  public String[] getSynonyms(boolean includeSchema) throws HopDatabaseException {
    return getSynonyms(null, includeSchema);
  }

  public String[] getSynonyms(String schemanamein, boolean includeSchema)
      throws HopDatabaseException {
    Map<String, Collection<String>> synonymMap = getSynonymMap(schemanamein);
    List<String> res = new ArrayList<>();
    for (String schema : synonymMap.keySet()) {
      Collection<String> synonyms = synonymMap.get(schema);
      for (String synonym : synonyms) {
        if (includeSchema) {
          res.add(databaseMeta.getQuotedSchemaTableCombination(this, schema, synonym));
        } else {
          res.add(synonym);
        }
      }
    }
    res.sort(String.CASE_INSENSITIVE_ORDER);
    return res.toArray(new String[0]);
  }

  public Map<String, Collection<String>> getSynonymMap() throws HopDatabaseException {
    return getSynonymMap(null);
  }

  public Map<String, Collection<String>> getSynonymMap(String schemanamein)
      throws HopDatabaseException {
    if (!databaseMeta.supportsSynonyms()) {
      return Collections.emptyMap();
    }

    String schemaname = schemanamein;
    if (schemaname == null && databaseMeta.useSchemaNameForTableList()) {
      schemaname = resolve(databaseMeta.getUsername()).toUpperCase();
    }
    Map<String, Collection<String>> synonymMap = new HashMap<>();
    try (ResultSet alltables =
        getDatabaseMetaData().getTables(null, schemaname, null, databaseMeta.getSynonymTypes())) {
      while (alltables.next()) {
        String cat = "";
        try {
          cat = alltables.getString(CONST_TABLE_CAT);
        } catch (Exception e) {
          // ignore
          if (log.isDebug()) {
            log.logDebug("Error getting synonyms for field TABLE_CAT (ignored): " + e);
          }
        }

        String schema = "";
        try {
          schema = alltables.getString(CONST_TABLE_SCHEM);
        } catch (Exception e) {
          // ignore
          if (log.isDebug()) {
            log.logDebug("Error getting synonyms for field TABLE_SCHEM (ignored): " + e);
          }
        }

        if (Utils.isEmpty(schema)) {
          schema = cat;
        }

        String table = alltables.getString(TABLES_META_DATA_TABLE_NAME);

        if (log.isRowLevel()) {
          log.logRowlevel(
              toString(),
              "got synonym from meta-data: "
                  + databaseMeta.getQuotedSchemaTableCombination(this, schema, table));
        }
        multimapPut(schema, table, synonymMap);
      }
    } catch (SQLException e) {
      throw new HopDatabaseException("Error getting synonyms from schema [" + schemaname + "]", e);
    }

    if (log.isDetailed()) {
      log.logDetailed(CONST_READ + multimapSize(synonymMap) + " synonyms from db meta-data.");
    }

    return synonymMap;
  }

  private <K, V> void multimapPut(final K key, final V value, final Map<K, Collection<V>> map) {
    Collection<V> valueCollection = map.get(key);
    if (valueCollection == null) {
      valueCollection = new HashSet<>();
    }
    valueCollection.add(value);
    map.put(key, valueCollection);
  }

  private <K, V> int multimapSize(final Map<K, Collection<V>> map) {
    int count = 0;
    for (Collection<V> valueCollection : map.values()) {
      count += valueCollection.size();
    }
    return count;
  }

  public String[] getSchemas() throws HopDatabaseException {
    ArrayList<String> schemaList = new ArrayList<>();
    try (ResultSet resultSet = getDatabaseMetaData().getSchemas()) {
      // Grab all the catalog names and put them in an array list
      while (resultSet != null && resultSet.next()) {
        schemaList.add(resultSet.getString(1));
      }
    } catch (SQLException e) {
      throw new HopDatabaseException("Error getting schemas!", e);
    }

    if (log.isDetailed()) {
      log.logDetailed(CONST_READ + schemaList.size() + " schemas from db meta-data.");
    }

    schemaList.removeIf(Objects::isNull);
    schemaList.sort(String.CASE_INSENSITIVE_ORDER);
    return schemaList.toArray(new String[0]);
  }

  public String[] getCatalogs() throws HopDatabaseException {
    ArrayList<String> catalogList = new ArrayList<>();
    try (ResultSet resultSet = getDatabaseMetaData().getCatalogs()) {
      // Grab all the catalog names and put them in an array list
      while (resultSet != null && resultSet.next()) {
        catalogList.add(resultSet.getString(1));
      }
    } catch (SQLException e) {
      throw new HopDatabaseException("Error getting catalogs!", e);
    }

    if (log.isDetailed()) {
      log.logDetailed(CONST_READ + catalogList.size() + " catalogs from db meta-data.");
    }

    catalogList.removeIf(Objects::isNull);
    catalogList.sort(String.CASE_INSENSITIVE_ORDER);
    return catalogList.toArray(new String[0]);
  }

  public String[] getProcedures() throws HopDatabaseException {
    String sql = databaseMeta.getSqlListOfProcedures();
    if (sql != null) {
      List<Object[]> procs = getRows(sql, 1000);
      String[] str = new String[procs.size()];
      for (int i = 0; i < procs.size(); i++) {
        str[i] = procs.get(i)[0].toString();
      }
      return str;
    } else {
      ResultSet rs = null;
      try {
        DatabaseMetaData dbmd = getDatabaseMetaData();
        rs = dbmd.getProcedures(null, null, null);
        List<Object[]> rows = getRows(rs, 0, null);
        String[] result = new String[rows.size()];
        for (int i = 0; i < rows.size(); i++) {
          Object[] row = rows.get(i);
          String procCatalog = rowMeta.getString(row, "PROCEDURE_CAT", null);
          String procSchema = rowMeta.getString(row, "PROCEDURE_SCHEM", null);
          String procName = rowMeta.getString(row, "PROCEDURE_NAME", "");

          StringBuilder name = new StringBuilder();
          if (procCatalog != null) {
            name.append(procCatalog).append(".");
          }
          if (procSchema != null) {
            name.append(procSchema).append(".");
          }

          name.append(procName);

          result[i] = name.toString();
        }
        return result;
      } catch (Exception e) {
        throw new HopDatabaseException(
            "Unable to get list of procedures from database meta-data: ", e);
      } finally {
        if (rs != null) {
          try {
            rs.close();
          } catch (Exception e) {
            // ignore the error.
          }
        }
      }
    }
  }

  public boolean isAutoCommit() {
    return commitsize <= 0;
  }

  /**
   * Lock a tables in the database for write operations
   *
   * @param tableNames The tables to lock. These need to be the appropriately quoted fully qualified
   *     (schema+table) names.
   * @throws HopDatabaseException
   */
  public void lockTables(String[] tableNames) throws HopDatabaseException {
    if (Utils.isEmpty(tableNames)) {
      return;
    }

    // Get the SQL to lock the (quoted) tables
    //
    String sql = databaseMeta.getSqlLockTables(tableNames);
    if (sql != null) {
      execStatements(sql);
    }
  }

  /**
   * Unlock certain tables in the database for write operations
   *
   * @param tableNames The tables to unlock
   * @throws HopDatabaseException
   */
  public void unlockTables(String[] tableNames) throws HopDatabaseException {
    if (Utils.isEmpty(tableNames)) {
      return;
    }

    // Quote table names too...
    //
    String[] quotedTableNames = new String[tableNames.length];
    for (int i = 0; i < tableNames.length; i++) {
      quotedTableNames[i] = databaseMeta.getQuotedSchemaTableCombination(this, null, tableNames[i]);
    }

    // Get the SQL to unlock the (quoted) tables
    //
    String sql = databaseMeta.getSqlUnlockTables(quotedTableNames);
    if (sql != null) {
      execStatement(sql);
    }
  }

  /**
   * @param opened the opened to set
   */
  public synchronized void setOpened(int opened) {
    this.opened = opened;
  }

  /**
   * @param copy the copy to set
   */
  public synchronized void setCopy(int copy) {
    this.copy = copy;
  }

  @Override
  public void copyFrom(IVariables variables) {
    variables.copyFrom(variables);
  }

  @Override
  public String resolve(String aString) {
    return variables.resolve(aString);
  }

  @Override
  public String[] resolve(String[] aString) {
    return variables.resolve(aString);
  }

  @Override
  public String resolve(String aString, IRowMeta rowMeta, Object[] rowData)
      throws HopValueException {
    return variables.resolve(aString, rowMeta, rowData);
  }

  @Override
  public IVariables getParentVariables() {
    return variables.getParentVariables();
  }

  /** The metadata of the execution this connection belongs to, when its variables know it. */
  @Override
  public IHopMetadataProvider getMetadataProvider() {
    return variables.getMetadataProvider();
  }

  @Override
  public void setParentVariables(IVariables parent) {
    variables.setParentVariables(parent);
  }

  @Override
  public String getVariable(String variableName, String defaultValue) {
    return variables.getVariable(variableName, defaultValue);
  }

  @Override
  public String getVariable(String variableName) {
    return variables.getVariable(variableName);
  }

  @Override
  public boolean getVariableBoolean(String variableName, boolean defaultValue) {
    if (!Utils.isEmpty(variableName)) {
      String value = resolve(variableName);
      if (!Utils.isEmpty(value)) {
        return ValueMetaBase.convertStringToBoolean(value);
      }
    }
    return defaultValue;
  }

  @Override
  public void initializeFrom(IVariables parent) {
    variables.initializeFrom(parent);
  }

  @Override
  public String[] getVariableNames() {
    return variables.getVariableNames();
  }

  @Override
  public void setVariable(String variableName, String variableValue) {
    variables.setVariable(variableName, variableValue);
  }

  @Override
  public void shareWith(IVariables variables) {
    this.variables = variables;
  }

  @Override
  public void setVariables(Map<String, String> map) {
    variables.setVariables(map);
  }

  public RowMetaAndData callProcedure(
      String[] arg, String[] argdir, int[] argtype, String resultname, int resulttype)
      throws HopDatabaseException {
    return callProcedure(arg, argdir, argtype, resultname, resulttype, false);
  }

  /**
   * Execute the callable statement prepared by {@link #setProcLookup}.
   *
   * @param retainResultSet when {@code true}, the first result set is left open and returned by
   *     {@link #takeProcedureResultSet()}. The caller closes it and then calls {@link
   *     #discardProcedureResults()} so later results are still drained. When {@code false}, every
   *     result set is closed here, which is the historical behavior.
   */
  public RowMetaAndData callProcedure(
      String[] arg,
      String[] argdir,
      int[] argtype,
      String resultname,
      int resulttype,
      boolean retainResultSet)
      throws HopDatabaseException {
    try {
      closeRetainedProcedureResultSet();
      boolean moreResults = cstmt.execute();
      RowMetaAndData ret = readProcedureOutputs(arg, argdir, argtype, resultname, resulttype);
      if (retainResultSet) {
        retainFirstResultSet(moreResults);
      } else {
        discardResultSets(moreResults);
      }
      return ret;
    } catch (Exception ex) {
      throw new HopDatabaseException("Unable to call procedure", ex);
    }
  }

  /**
   * Result-set columns of {@code procedure} when the driver can describe them before execution.
   * Returns {@code null} when it cannot. Does not execute the procedure and does not bind
   * arguments. Callers that still need the columns must ask the user and then call {@link
   * #getProcedureResultFields}.
   */
  public IRowMeta describeProcedureResultFields(
      String procedure, String[] arg, String[] argdir, int[] argtype) throws HopDatabaseException {
    String[] names = arg == null ? new String[0] : arg;
    String[] directions = argdir == null ? new String[0] : argdir;
    int[] types = argtype == null ? new int[0] : argtype;
    try {
      setProcLookup(procedure, names, directions, types, null, IValueMeta.TYPE_NONE);
      return procedureMetadataBeforeExecute();
    } finally {
      closeProcedureStatement();
    }
  }

  /**
   * Result-set layout of {@code procedure} without a scalar function return. Uses statement
   * metadata when the driver provides it, otherwise executes the call with null input arguments and
   * reads the first result set. The caller decides whether that execution is rolled back. Call
   * {@link #describeProcedureResultFields} first when the caller must ask before this runs the
   * procedure.
   */
  public IRowMeta getProcedureResultFields(
      String procedure, String[] arg, String[] argdir, int[] argtype) throws HopDatabaseException {
    String[] names = arg == null ? new String[0] : arg;
    String[] directions = argdir == null ? new String[0] : argdir;
    int[] types = argtype == null ? new int[0] : argtype;
    try {
      setProcLookup(procedure, names, directions, types, null, IValueMeta.TYPE_NONE);
      IRowMeta beforeExecute = procedureMetadataBeforeExecute();
      if (beforeExecute != null) {
        return beforeExecute;
      }
      bindNullProcedureArguments(names, directions, types);
      limitProcedureRows();
      callProcedure(names, directions, types, null, IValueMeta.TYPE_NONE, true);
      ResultSet resultSet = takeProcedureResultSet();
      IRowMeta fields;
      try {
        fields =
            resultSet == null
                ? new RowMeta()
                : getRowInfo(resultSet.getMetaData(), databaseMeta.isMySqlVariant(), false);
      } catch (SQLException e) {
        HopDatabaseException failure =
            new HopDatabaseException("Unable to get procedure result fields", e);
        closeProcedureResults(resultSet, failure);
        throw failure;
      } catch (HopDatabaseException | RuntimeException e) {
        closeProcedureResults(resultSet, e);
        throw e;
      }
      closeProcedureResults(resultSet, null);
      return fields;
    } finally {
      closeProcedureStatement();
    }
  }

  private IRowMeta procedureMetadataBeforeExecute() throws HopDatabaseException {
    if (cstmt == null) {
      return null;
    }
    ResultSetMetaData metadata = null;
    try {
      metadata = cstmt.getMetaData();
    } catch (SQLException e) {
      return null;
    }
    if (metadata == null) {
      return null;
    }
    try {
      if (metadata.getColumnCount() <= 0) {
        return null;
      }
    } catch (SQLException e) {
      return null;
    }
    return getRowInfo(metadata, databaseMeta.isMySqlVariant(), false);
  }

  private void limitProcedureRows() {
    if (cstmt == null) {
      return;
    }
    try {
      cstmt.setMaxRows(1);
    } catch (SQLException e) {
      // Not every driver accepts a row limit on a callable statement.
    }
  }

  private void bindNullProcedureArguments(String[] arg, String[] argdir, int[] argtype)
      throws HopDatabaseException {
    if (arg.length == 0) {
      return;
    }
    boolean hasInput = false;
    for (String direction : argdir) {
      if (direction != null
          && (direction.equalsIgnoreCase("IN") || direction.equalsIgnoreCase(CONST_INOUT))) {
        hasInput = true;
        break;
      }
    }
    if (!hasInput) {
      return;
    }
    IRowMeta paramMeta = new RowMeta();
    Object[] data = new Object[arg.length];
    int[] argnrs = new int[arg.length];
    try {
      for (int i = 0; i < arg.length; i++) {
        argnrs[i] = i;
        int type = argtype.length > i ? argtype[i] : IValueMeta.TYPE_NONE;
        String name = arg[i] == null ? "arg" + i : arg[i];
        paramMeta.addValueMeta(ValueMetaFactory.createValueMeta(name, type));
      }
    } catch (HopException e) {
      throw new HopDatabaseException("Unable to prepare database procedure call", e);
    }
    setProcValues(paramMeta, data, argnrs, argdir, false);
  }

  private RowMetaAndData readProcedureOutputs(
      String[] arg, String[] argdir, int[] argtype, String resultname, int resulttype)
      throws HopException, SQLException {
    RowMetaAndData ret = new RowMetaAndData();
    int pos = 1;
    if (!Utils.isEmpty(resultname)) {
      IValueMeta vMeta = ValueMetaFactory.createValueMeta(resultname, resulttype);
      Object v = null;
      switch (resulttype) {
        case IValueMeta.TYPE_BOOLEAN:
          v = cstmt.getBoolean(pos);
          break;
        case IValueMeta.TYPE_NUMBER:
          v = cstmt.getDouble(pos);
          break;
        case IValueMeta.TYPE_BIGNUMBER:
          v = cstmt.getBigDecimal(pos);
          break;
        case IValueMeta.TYPE_INTEGER:
          v = cstmt.getLong(pos);
          break;
        case IValueMeta.TYPE_STRING:
          v = cstmt.getString(pos);
          break;
        case IValueMeta.TYPE_BINARY:
          v = cstmt.getBytes(pos);
          break;
        case IValueMeta.TYPE_DATE:
          if (databaseMeta.supportsTimeStampToDateConversion()) {
            v = cstmt.getTimestamp(pos);
          } else {
            v = cstmt.getDate(pos);
          }
          break;
        default:
          break;
      }
      ret.addValue(vMeta, v);
      pos++;
    }
    for (int i = 0; i < arg.length; i++) {
      if (argdir[i].equalsIgnoreCase("OUT") || argdir[i].equalsIgnoreCase(CONST_INOUT)) {
        IValueMeta vMeta = ValueMetaFactory.createValueMeta(arg[i], argtype[i]);
        Object v = null;
        switch (argtype[i]) {
          case IValueMeta.TYPE_BOOLEAN:
            v = cstmt.getBoolean(pos + i);
            break;
          case IValueMeta.TYPE_NUMBER:
            v = cstmt.getDouble(pos + i);
            break;
          case IValueMeta.TYPE_BIGNUMBER:
            v = cstmt.getBigDecimal(pos + i);
            break;
          case IValueMeta.TYPE_INTEGER:
            v = cstmt.getLong(pos + i);
            break;
          case IValueMeta.TYPE_STRING:
            v = cstmt.getString(pos + i);
            break;
          case IValueMeta.TYPE_BINARY:
            v = cstmt.getBytes(pos + i);
            break;
          case IValueMeta.TYPE_DATE:
            if (databaseMeta.supportsTimeStampToDateConversion()) {
              v = cstmt.getTimestamp(pos + i);
            } else {
              v = cstmt.getDate(pos + i);
            }
            break;
          default:
            break;
        }
        ret.addValue(vMeta, v);
      }
    }
    return ret;
  }

  /**
   * Leave the first result set open. {@code getMoreResults()} would close it, so this returns
   * before moving on when a result set was found. Update counts before that result set are
   * consumed.
   */
  private void retainFirstResultSet(boolean moreResults) throws SQLException {
    retainedProcedureResultSet = null;
    int updateCount = -1;
    do {
      if (moreResults) {
        ResultSet resultSet = cstmt.getResultSet();
        if (resultSet != null) {
          retainedProcedureResultSet = resultSet;
          return;
        }
      } else {
        updateCount = cstmt.getUpdateCount();
      }
      moreResults = cstmt.getMoreResults();
    } while (moreResults || (updateCount > -1));
  }

  private void discardResultSets(boolean moreResults) throws SQLException {
    int updateCount = -1;
    // Iterate through the result sets and update counts to receive all error messages from within
    // the stored procedure.
    do {
      ResultSet resultSet = null;
      try {
        if (moreResults) {
          resultSet = cstmt.getResultSet();
        } else {
          updateCount = cstmt.getUpdateCount();
        }
        moreResults = cstmt.getMoreResults();
      } finally {
        if (resultSet != null) {
          resultSet.close();
        }
      }
    } while (moreResults || (updateCount > -1));
  }

  /** The result set retained by {@link #callProcedure}, or {@code null}. The caller closes it. */
  public ResultSet takeProcedureResultSet() {
    ResultSet resultSet = retainedProcedureResultSet;
    retainedProcedureResultSet = null;
    return resultSet;
  }

  /**
   * Close a result set taken with {@link #takeProcedureResultSet()}, then drain every later result
   * of the current procedure call. Both happen whatever goes wrong with either.
   *
   * @param resultSet the taken result set, or {@code null}
   * @param failure the error the caller is already failing with, or {@code null}. A problem closing
   *     is added to it instead of replacing it, so the first error is the one reported.
   * @throws HopDatabaseException when closing fails and the caller is not failing already
   */
  public void closeProcedureResults(ResultSet resultSet, Throwable failure)
      throws HopDatabaseException {
    HopDatabaseException closing = null;
    if (resultSet != null) {
      try {
        resultSet.close();
      } catch (SQLException e) {
        closing = new HopDatabaseException("Unable to close procedure result set", e);
      }
    }
    try {
      discardProcedureResults();
    } catch (HopDatabaseException e) {
      if (closing == null) {
        closing = e;
      } else {
        closing.addSuppressed(e);
      }
    }
    if (closing == null) {
      return;
    }
    if (failure != null) {
      failure.addSuppressed(closing);
      return;
    }
    throw closing;
  }

  /**
   * Close a retained result set that was not taken, then drain every later result of the current
   * procedure call.
   */
  public void discardProcedureResults() throws HopDatabaseException {
    if (cstmt == null) {
      try {
        closeRetainedProcedureResultSet();
      } catch (SQLException ex) {
        throw new HopDatabaseException("Unable to call procedure", ex);
      }
      return;
    }
    try {
      closeRetainedProcedureResultSet();
      boolean moreResults = cstmt.getMoreResults();
      discardResultSets(moreResults);
    } catch (SQLException ex) {
      throw new HopDatabaseException("Unable to call procedure", ex);
    }
  }

  private void closeRetainedProcedureResultSet() throws SQLException {
    if (retainedProcedureResultSet != null) {
      retainedProcedureResultSet.close();
      retainedProcedureResultSet = null;
    }
  }

  public void closeProcedureStatement() throws HopDatabaseException {
    try {
      closeRetainedProcedureResultSet();
      if (cstmt != null) {
        closeJdbcPreparedStatement(cstmt);
        cstmt = null;
      }
    } catch (SQLException ex) {
      throw new HopDatabaseException(
          BaseMessages.getString(PKG, "Database.Exception.ErrorClosingCallableStatement"), ex);
    }
  }

  /**
   * Return SQL CREATION statement for a Table
   *
   * @param tableName The table to create
   */
  public String getDDLCreationTable(String tableName, IRowMeta fields) {
    String retval;

    // First, check for reserved SQL in the input row r...
    databaseMeta.quoteReservedWords(fields);
    String quotedTk = databaseMeta.quoteField(null);
    retval = getCreateTableStatement(tableName, fields, quotedTk, false, null, true);

    return retval;
  }

  /**
   * Return SQL TRUNCATE statement for a Table
   *
   * @param schema The schema
   * @param tableName The table to create
   * @throws HopDatabaseException
   */
  public String getDDLTruncateTable(String schema, String tableName) throws HopDatabaseException {
    if (Utils.isEmpty(connectionGroup)) {
      String truncateStatement = databaseMeta.getTruncateTableStatement(this, schema, tableName);
      if (truncateStatement == null) {
        throw new HopDatabaseException(
            CONST_TRUNCATE_NOT_SUPPORTED + databaseMeta.getIDatabase().getPluginName());
      }
      return truncateStatement;
    } else {
      return (databaseMeta.getSqlDeleteStmt(
          databaseMeta.getQuotedSchemaTableCombination(this, schema, tableName)));
    }
  }

  /**
   * Return SQL statement (INSERT INTO TableName ...
   *
   * <p>This quotes the table and column names again for every call. To render many rows of the same
   * layout use {@link #getSqlOutputTemplate(String, String, IRowMeta, String)} once and {@link
   * SqlInsertTemplate#getSql(Object[])} per row; the output is identical.
   *
   * @param schemaName tableName The schema
   * @param tableName
   * @param fields
   * @param dateFormat date format of field
   * @throws HopDatabaseException
   */
  public String getSqlOutput(
      String schemaName, String tableName, IRowMeta fields, Object[] r, String dateFormat)
      throws HopDatabaseException {
    return getSqlOutputTemplate(schemaName, tableName, fields, dateFormat).getSql(r);
  }

  /**
   * Prepare the rendering of literal INSERT statements for rows of one layout: the quoted table and
   * column names and the date formatters are worked out once.
   *
   * @param schemaName the schema, may be empty
   * @param tableName the table, variables are resolved
   * @param fields the layout of the rows
   * @param dateFormat date format of date fields, or empty for the dialect default
   * @return a template rendering the same text as {@link #getSqlOutput(String, String, IRowMeta,
   *     Object[], String)}
   * @throws HopDatabaseException when the names cannot be quoted
   */
  public SqlInsertTemplate getSqlOutputTemplate(
      String schemaName, String tableName, IRowMeta fields, String dateFormat)
      throws HopDatabaseException {
    return new SqlInsertTemplate(databaseMeta, this, schemaName, tableName, fields, dateFormat);
  }

  public Savepoint setSavepoint() throws HopDatabaseException {
    try {
      return connection.setSavepoint();
    } catch (SQLException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(PKG, "Database.Exception.UnableToSetSavepoint"), e);
    }
  }

  public Savepoint setSavepoint(String savePointName) throws HopDatabaseException {
    try {
      return connection.setSavepoint(savePointName);
    } catch (SQLException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(PKG, "Database.Exception.UnableToSetSavepointName", savePointName),
          e);
    }
  }

  public void releaseSavepoint(Savepoint savepoint) throws HopDatabaseException {
    try {
      connection.releaseSavepoint(savepoint);
    } catch (SQLException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(PKG, "Database.Exception.UnableToReleaseSavepoint"), e);
    }
  }

  public void rollback(Savepoint savepoint) throws HopDatabaseException {
    try {
      connection.rollback(savepoint);
    } catch (SQLException e) {
      throw new HopDatabaseException(
          BaseMessages.getString(PKG, "Database.Exception.UnableToRollbackToSavepoint"), e);
    }
  }

  /**
   * Whether a transform should run each row behind a savepoint ({@link
   * #runInSavepoint(ISavepointWork)}): it sends failed rows to an error hop, and on this database a
   * failed statement aborts the transaction until it is rolled back (PostgreSQL and its
   * look-alikes), so without a savepoint every row after a failed one would fail too.
   *
   * @param errorHandling whether the transform sends failed rows to an error hop
   * @return true if every row needs a savepoint
   */
  public boolean isUsingRowSavepoints(boolean errorHandling) {
    return errorHandling && databaseMeta.getIDatabase().isUseSafePoints() && !isAutoCommit();
  }

  /**
   * Runs the SQL of one row behind a savepoint. When the work succeeds the savepoint is released
   * (where the database releases savepoints) and the work's result is returned. When it fails, the
   * transaction is rolled back to the savepoint, so only this row's statements are undone and the
   * next rows can still run, and the failure is thrown again.
   *
   * <p>On a connection shared by a transactional pipeline the whole section, from the savepoint to
   * its release or rollback, holds the {@link SharedConnectionLock}: no other transform runs a
   * statement inside it. Pass rows on and commit after this method returns, never inside the work.
   *
   * @param work the statements of the row
   * @return what the work returned
   * @throws HopException the failure of the work, with a failed rollback added as suppressed
   */
  public <T> T runInSavepoint(ISavepointWork<T> work) throws HopException {
    SharedConnectionLock lock = sharedConnectionLock;
    boolean release = getDatabaseMeta().getIDatabase().isReleaseSavepoint();
    if (lock != null) {
      lock.lock();
    }
    try {
      Savepoint savepoint = setSavepoint();
      T result;
      try {
        result = work.run();
      } catch (HopException | RuntimeException e) {
        try {
          rollback(savepoint);
          if (release) {
            releaseSavepoint(savepoint);
          }
        } catch (HopException rollbackFailure) {
          e.addSuppressed(rollbackFailure);
        }
        throw e;
      }
      if (release) {
        releaseSavepoint(savepoint);
      }
      return result;
    } finally {
      if (lock != null) {
        lock.unlock();
      }
    }
  }

  public Object getParentObject() {
    return parentLoggingObject;
  }

  /**
   * Return primary key column names ...
   *
   * @param tableName
   * @throws HopDatabaseException
   */
  public String[] getPrimaryKeyColumnNames(String tableName) throws HopDatabaseException {
    return getPrimaryKeyColumnNames(null, null, tableName);
  }

  /**
   * Return the primary key column names of a table in a specific catalog and schema.
   *
   * @param catalogName The catalog as listed by the database (TABLE_CAT, see {@link
   *     #getTableObjectNames(String, Map)}). Null or empty does not filter on catalog.
   * @param schemaName The unquoted schema name (TABLE_SCHEM). Null or empty does not filter on
   *     schema.
   * @param tableName The unquoted table name.
   * @throws HopDatabaseException
   */
  public String[] getPrimaryKeyColumnNames(String catalogName, String schemaName, String tableName)
      throws HopDatabaseException {
    List<String> names = new ArrayList<>();
    ResultSet allkeys = null;
    try {
      allkeys =
          getDatabaseMetaData()
              .getPrimaryKeys(
                  Utils.isEmpty(catalogName) ? null : catalogName,
                  Utils.isEmpty(schemaName) ? null : schemaName,
                  tableName);
      while (allkeys.next()) {
        String keyname = allkeys.getString("PK_NAME");
        String colName = allkeys.getString("COLUMN_NAME");
        if (!names.contains(colName)) {
          names.add(colName);
        }
        if (log.isRowLevel()) {
          log.logRowlevel(toString(), "getting key : " + keyname + " on column " + colName);
        }
      }
    } catch (SQLException e) {
      log.logError(toString(), "Error getting primary keys columns from table [" + tableName + "]");
    } finally {
      try {
        if (allkeys != null) {
          allkeys.close();
        }
      } catch (SQLException e) {
        log.logError(
            "Error closing connection while searching primary keys in table [" + tableName + "]",
            e);
      }
    }
    return names.toArray(new String[0]);
  }

  /**
   * Return all sequence names from connection
   *
   * @return The sequences name list.
   * @throws HopDatabaseException
   */
  public String[] getSequences() throws HopDatabaseException {
    if (databaseMeta.supportsSequences()) {
      String sql = databaseMeta.getSqlListOfSequences();
      if (sql != null) {
        List<Object[]> seqs = getRows(sql, 0);
        String[] str = new String[seqs.size()];
        for (int i = 0; i < seqs.size(); i++) {
          str[i] = seqs.get(i)[0].toString();
        }
        return str;
      }
    } else {
      throw new HopDatabaseException("Sequences are only available for Oracle databases.");
    }
    return null;
  }

  @Override
  public String getFilename() {
    return null;
  }

  @Override
  public String getLogChannelId() {
    return log.getLogChannelId();
  }

  @Override
  public String getObjectName() {
    return databaseMeta.getName();
  }

  @Override
  public String getObjectCopy() {
    return null;
  }

  @Override
  public LoggingObjectType getObjectType() {
    return LoggingObjectType.DATABASE;
  }

  @Override
  public ILoggingObject getParent() {
    return parentLoggingObject;
  }

  @Override
  public LogLevel getLogLevel() {
    return logLevel;
  }

  public void setLogLevel(LogLevel logLevel) {
    this.logLevel = logLevel;
    log.setLogLevel(logLevel);
  }

  /**
   * @return the serverObjectId
   */
  @Override
  public String getContainerId() {
    return containerObjectId;
  }

  /** Stub */
  @Override
  public Date getRegistrationDate() {
    return null;
  }

  /**
   * Execute an SQL statement inside a file on the database connection (has to be open)
   *
   * @param filename the file containing the SQL to execute
   * @param sendSinglestatement set to true if you want to send the whole file as a single
   *     statement. If false separate statements will be isolated and executed.
   * @return a Result object indicating the number of lines read, deleted, inserted, updated, ...
   * @throws HopDatabaseException in case anything goes wrong.
   */
  public Result execStatementsFromFile(String filename, boolean sendSinglestatement)
      throws HopException {
    FileObject sqlFile = null;
    InputStream is = null;
    InputStreamReader bis = null;
    try {
      if (Utils.isEmpty(filename)) {
        throw new HopException("Filename is missing!");
      }
      sqlFile = HopVfs.getFileObject(filename);
      if (!sqlFile.exists()) {
        throw new HopException("We can not find file [" + filename + "]!");
      }

      is = HopVfs.getInputStream(sqlFile);
      bis = new InputStreamReader(new BufferedInputStream(is, 500));
      StringBuilder lineStringBuilder = new StringBuilder(256);
      lineStringBuilder.setLength(0);

      BufferedReader buff = new BufferedReader(bis);
      String sLine = null;
      StringBuilder sql = new StringBuilder();

      sql.append(Const.CR);

      while ((sLine = buff.readLine()) != null) {
        if (Utils.isEmpty(sLine)) {
          sql.append(Const.CR);
        } else {
          sql.append(Const.CR).append(sLine);
        }
      }

      if (sendSinglestatement) {
        return execStatement(sql.toString());
      } else {
        return execStatements(sql.toString());
      }

    } catch (Exception e) {
      throw new HopException(e);
    } finally {
      try {
        if (sqlFile != null) {
          sqlFile.close();
        }
        if (is != null) {
          is.close();
        }
        if (bis != null) {
          bis.close();
        }
      } catch (Exception e) {
        // Ignore
      }
    }
  }

  @Override
  public boolean isGatheringMetrics() {
    return log != null && log.isGatheringMetrics();
  }

  @Override
  public void setGatheringMetrics(boolean gatheringMetrics) {
    if (log != null) {
      log.setGatheringMetrics(gatheringMetrics);
    }
  }

  @Override
  public boolean isForcingSeparateLogging() {
    return log != null && log.isForcingSeparateLogging();
  }

  @Override
  public void setForcingSeparateLogging(boolean forcingSeparateLogging) {
    if (log != null) {
      log.setForcingSeparateLogging(forcingSeparateLogging);
    }
  }
}
