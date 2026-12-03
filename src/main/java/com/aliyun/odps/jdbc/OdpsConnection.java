/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.aliyun.odps.jdbc;

import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.Statement;
import java.sql.Struct;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TimeZone;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

import com.aliyun.odps.Odps;
import com.aliyun.odps.OdpsException;
import com.aliyun.odps.Project;
import com.aliyun.odps.Quota;
import com.aliyun.odps.ReloadException;
import com.aliyun.odps.account.Account;
import com.aliyun.odps.account.AliyunAccount;
import com.aliyun.odps.account.StsAccount;
import com.aliyun.odps.jdbc.data.OdpsArray;
import com.aliyun.odps.jdbc.data.OdpsStruct;
import com.aliyun.odps.jdbc.utils.ConnectionResource;
import com.aliyun.odps.jdbc.utils.OdpsLogger;
import com.aliyun.odps.jdbc.utils.SqlStates;
import com.aliyun.odps.jdbc.utils.Utils;
import com.aliyun.odps.sqa.ExecuteMode;
import com.aliyun.odps.sqa.FallbackPolicy;
import com.aliyun.odps.sqa.SQLExecutor;
import com.aliyun.odps.sqa.SQLExecutorBuilder;
import com.aliyun.odps.sqa.v2.FallbackInfo;
import com.aliyun.odps.sqa.v2.MaxQAConnInfo;
import com.aliyun.odps.type.ArrayTypeInfo;
import com.aliyun.odps.type.StructTypeInfo;
import com.aliyun.odps.type.TypeInfo;
import com.aliyun.odps.type.TypeInfoFactory;
import com.aliyun.odps.type.TypeInfoParser;
import com.aliyun.odps.utils.OdpsConstants;
import com.aliyun.odps.utils.StringUtils;

public class OdpsConnection extends WrapperAdapter implements Connection {

  private static final AtomicLong CONNECTION_ID_GENERATOR = new AtomicLong(0);
  private static final String MAJOR_VERSION = "odps.task.major.version";
  private static String ODPS_SETTING_PREFIX = "odps.";
  private final Odps odps;
  private final TimeZone tz;
  private final Properties info;
  /**
   * Statements created by this connection, kept so that {@link #close()} can close the ones the
   * caller left open. A closed statement removes itself (see {@link #forgetStatement}); without
   * that, a connection that a pool keeps open for hours accumulates one entry per statement ever
   * created on it.
   *
   * <p>Synchronized view: pooled connections are handed to different application threads over
   * time, and {@code HikariCP} may close the connection's statements from the returning thread
   * while {@link #close()} walks the same list.
   */
  private final List<Statement> stmtHandles = Collections.synchronizedList(new ArrayList<>());
  /**
   * For each connection, keep a character set label for layout the ODPS's byte[] storage
   */
  private final String charset;
  private final String logviewHost;
  private final Properties sqlTaskProperties = new Properties();
  /**
   * Per-connection logger. All its statements produced by this connection will share this logger
   */
  protected OdpsLogger log;
  private volatile boolean isClosed = false;
  private SQLWarning warningChain = null;
  private String connectionId;
  private String tunnelEndpoint;
  private String majorVersion;
  private String fallbackQuota;
  private ExecuteMode interactiveMode;
  private Long autoSelectLimit = null;
  private Map<String, Map<String, List<String>>> tables;
  //Unit: result record row count, only applied in interactive mode
  private Long resultCountLimit = null;
  //Unit: Bytes, only applied in interactive mode
  private Long resultSizeLimit = null;
  //Tunnel get result retry time, tunnel will retry every 10s
  private int tunnelRetryTime;
  //Unit: seconds, only applied in interactive mode
  private Long attachTimeout;

  private boolean disableConnSetting = false;

  private boolean useProjectTimeZone = false;

  private boolean enableLimit = false;

  private boolean autoLimitFallback = false;

  private SQLExecutorBuilder executorBuilder;

  private SQLExecutor executor = null;

  private String executeProject = null;

  private CatalogSchema catalogSchema = null;
  private boolean odpsNamespaceSchema = false;
  private int retryTime = -1;
  private int readTimeout = -1;
  private int connectTimeout = -1;
  private boolean enableCommandApi;
  private boolean useInstanceTunnel;
  private boolean enableTypedResult = true;
  private boolean httpsCheck;
  private boolean skipSqlCheck;
  private boolean skipSqlInjectCheck;
  private Level logLevel = Level.INFO;
  private int tunnelReadTimeout = -1;
  private int tunnelConnectTimeout = -1;
  private boolean tunnelDownloadUseSingleReader = false;
  private String quotaName;
  private String tunnelQuotaName;
  private boolean enableMaxQA = false;
  private Exception maxQARoutingCheckFailure;
  private boolean disableFallback = false;
  private String serviceName = null;
  private FallbackPolicy fallbackPolicy;
  private boolean verbose;
  private int logviewVersion;
  private boolean async;
  private boolean skipCheckIfSelect;
  private boolean legacyArrayGetObject = true;
  private long longJobWarningThreshold;
  private long fetchResultSplitSize;
  private int fetchResultPreloadSplitNum;
  private int fetchResultThreadNum;
  private boolean readOnly = false;
  OdpsConnection(String url, Properties info) throws SQLException {

    ConnectionResource connRes = new ConnectionResource(url, info);
    String accessId = connRes.getAccessId();
    String accessKey = connRes.getAccessKey();
    String charset = connRes.getCharset();
    String project = connRes.getProject();
    String schema = connRes.getSchema();
    String endpoint = connRes.getEndpoint();
    String tunnelEndpoint = connRes.getTunnelEndpoint();
    String logviewHost = connRes.getLogview();
    logviewVersion = connRes.getLogviewVersion();
    String logConfFile = connRes.getLogConfFile();
    serviceName = connRes.getInteractiveServiceName();
    fallbackPolicy = connRes.getFallbackPolicy();
    String stsToken = connRes.getStsToken();
    String logLevel = connRes.getLogLevel();
    sqlTaskProperties.put(Utils.JDBC_USER_AGENT, Utils.JDBCVersion + " " + Utils.SDKVersion);

    connectionId = Long.toString(CONNECTION_ID_GENERATOR.incrementAndGet());

    int readTimeout = parseIntOption(connRes.getReadTimeout(),
                                     ConnectionResource.READ_TIMEOUT_URL_KEY,
                                     ConnectionResource.READ_TIMEOUT_PROP_KEY);
    int connectTimeout = parseIntOption(connRes.getConnectTimeout(),
                                        ConnectionResource.CONNECT_TIMEOUT_URL_KEY,
                                        ConnectionResource.CONNECT_TIMEOUT_PROP_KEY);
    this.tunnelReadTimeout = parseIntOption(connRes.getTunnelReadTimeout(),
                                            ConnectionResource.TUNNEL_READ_TIMEOUT_URL_KEY,
                                            ConnectionResource.TUNNEL_READ_TIMEOUT_PROP_KEY);
    this.tunnelConnectTimeout = parseIntOption(connRes.getTunnelConnectTimeout(),
                                               ConnectionResource.TUNNEL_CONNECT_TIMEOUT_URL_KEY,
                                               ConnectionResource.TUNNEL_CONNECT_TIMEOUT_PROP_KEY);

    if (logLevel != null) {
      logLevel = logLevel.toUpperCase();

      switch (logLevel) {
        case "DEBUG":
          logLevel = "FINE";
          break;
        case "WARN":
          logLevel = "WARNING";
          break;
        case "ERROR":
          logLevel = "SEVERE";
          break;
        default:
          logLevel = "INFO";
      }
      this.logLevel = Level.parse(logLevel);
    }

    log = new OdpsLogger(this.getClass().getName(),
                         connectionId,
                         null,
                         logConfFile,
                         false,
                         connRes.isEnableOdpsLogger(),
                         this.logLevel);

    String version = Utils.retrieveVersion("driver.version");
    log.info("ODPS JDBC driver, Version " + version);
    log.info(String.format("endpoint=%s, project=%s, schema=%s", endpoint, project, schema));
    log.info(String.format("charset=%s, logview host=%s", charset, logviewHost));
    Account account;
    if (StringUtils.isBlank(stsToken)) {
      log.debug("use ak, sk to auth");
      account = new AliyunAccount(accessId, accessKey);
    } else {
      log.debug("use ak, sk, ststoken to auth");
      account = new StsAccount(accessId, accessKey, stsToken);
    }
    log.debug("debug mode on");
    odps = new Odps(account);
    connRes.applyRequestMetadata(odps.options());
    odps.setEndpoint(endpoint);
    odps.setTunnelEndpoint(tunnelEndpoint);
    odps.setDefaultProject(project);
    odps.setCurrentSchema(schema);
    odps.setUserAgent("odps-jdbc-" + version);
    odps.setLogViewHost(logviewHost);

    Boolean skipCheckIfEpv2 = connRes.getSkipCheckIfEpv2();
    if (skipCheckIfEpv2 != null) {
      odps.options().setSkipCheckIfEpv2(skipCheckIfEpv2);
    }

    int retryTime = connRes.getRetryTime();
    if (retryTime > 0) {
      this.retryTime = retryTime;
      odps.getRestClient().setRetryTimes(this.retryTime);
    }

    if (readTimeout > 0) {
      this.readTimeout = readTimeout;
      odps.getRestClient().setReadTimeout(this.readTimeout);
    }

    if (connectTimeout > 0) {
      this.connectTimeout = connectTimeout;
      odps.getRestClient().setConnectTimeout(this.connectTimeout);
    }

    this.info = info;
    this.charset = charset;
    this.logviewHost = logviewHost;
    this.tunnelEndpoint = tunnelEndpoint;
    log.info("tunnel endpoint=" + (tunnelEndpoint == null ? "automatic" : tunnelEndpoint));
    this.sqlTaskProperties.putAll(connRes.getSettings());

    this.tunnelRetryTime = connRes.getTunnelRetryTime();
    this.majorVersion = connRes.getMajorVersion();
    this.interactiveMode = connRes.isInteractiveMode();
    this.tables = Collections.unmodifiableMap(connRes.getTables());
    this.executeProject = connRes.getExecuteProject();
    this.autoSelectLimit = connRes.getAutoSelectLimit();
    this.resultCountLimit = connRes.getCountLimit();
    this.resultSizeLimit = connRes.getSizeLimit();
    this.attachTimeout = connRes.getAttachTimeout();
    this.disableConnSetting = connRes.isDisableConnSetting();
    this.useProjectTimeZone = connRes.isUseProjectTimeZone();
    this.enableLimit = connRes.isEnableLimit();
    this.fallbackQuota = connRes.getFallbackQuota();
    this.disableFallback = connRes.isDisableFallback();
    this.autoLimitFallback = connRes.isAutoLimitFallback();
    this.enableCommandApi = connRes.isEnableCommandApi();
    this.httpsCheck = connRes.isHttpsCheck();
    this.skipSqlCheck = connRes.isSkipSqlRewrite();
    this.skipSqlInjectCheck = connRes.isSkipSqlInjectCheck();
    this.tunnelDownloadUseSingleReader = connRes.isTunnelDownloadUseSingleReader();
    this.useInstanceTunnel = connRes.isUseInstanceTunnel();
    this.enableTypedResult = connRes.isEnableTypedResult();
    this.verbose = connRes.isVerbose();
    this.async = connRes.isAsync();
    this.readOnly = connRes.isReadOnly();
    this.fetchResultSplitSize = connRes.getFetchResultSplitSize();
    this.fetchResultThreadNum = connRes.getFetchResultThreadNum();
    this.fetchResultPreloadSplitNum = connRes.getFetchResultPreloadSplitNum();
    this.skipCheckIfSelect = connRes.isSkipCheckIfSelect();
    this.legacyArrayGetObject = connRes.isLegacyArrayGetObject();
    this.longJobWarningThreshold = connRes.getLongJobWarningThreshold();

    if (!httpsCheck) {
      odps.getRestClient().setIgnoreCerts(true);
    }
    long startTime = System.currentTimeMillis();
    Project currentProject;
    try {
      currentProject = odps.projects().get(project);
    } catch (OdpsException ignored) {
      throw new IllegalStateException("no excpetion will throw here.");
    }

    if (null == connRes.isOdpsNamespaceSchema()) {
      try {
        this.odpsNamespaceSchema =
          Boolean.parseBoolean(currentProject.getProperty("odps.schema.model.enabled"));
      } catch (ReloadException e) {
        this.odpsNamespaceSchema = false;
      }
    } else {
      this.odpsNamespaceSchema = connRes.isOdpsNamespaceSchema();
    }
    log.info("Support odps namespace schema: " + this.odpsNamespaceSchema);
    if (this.odpsNamespaceSchema) {
      sqlTaskProperties.put("odps.namespace.schema", "true");
    }
    this.catalogSchema = new CatalogSchema(odps, this.odpsNamespaceSchema);

    this.quotaName = connRes.getQuotaName();
    this.tunnelQuotaName = connRes.getTunnelQuotaName();

    MaxQAConnInfo maxQAQuota = null;
    if (this.interactiveMode == ExecuteMode.OFFLINE) {
      if (StringUtils.isNotBlank(this.quotaName)) {
        sqlTaskProperties.put("odps.task.wlm.quota", this.quotaName);
      }
    } else {
      maxQAQuota = checkIfEnableMaxQA(this.quotaName);
    }
    this.enableMaxQA = maxQAQuota != null;
    if (this.enableMaxQA && !this.disableFallback) {
      FallbackInfo fallbackInfo = StringUtils.isNullOrEmpty(fallbackQuota)
          ? FallbackInfo.enable()
          : FallbackInfo.enable(fallbackQuota);
      maxQAQuota.setFallbackInfo(fallbackInfo);
    }

    try {
      // Default value for odps.sql.timezone
      String projectTimeZoneId = "not-fetched";
      if (!StringUtils.isNullOrEmpty(connRes.getTimeZone())) {
        tz = TimeZone.getTimeZone(connRes.getTimeZone());
        sqlTaskProperties.setProperty("odps.sql.timezone", connRes.getTimeZone());
      } else {
        projectTimeZoneId = currentProject.getProperty("odps.sql.timezone");
        if (useProjectTimeZone && !StringUtils.isNullOrEmpty(projectTimeZoneId)) {
          tz = TimeZone.getTimeZone(projectTimeZoneId);
        } else {
          tz = TimeZone.getDefault();
        }
      }
      log.info("Connection timezone: " + tz.getID() + " ,serverTimezone: " + projectTimeZoneId
               + " , localTimezone: " + TimeZone.getDefault().getID());

      long cost = System.currentTimeMillis() - startTime;
      log.info(String.format("load project meta infos time cost=%d", cost));
      initSQLExecutor(serviceName, fallbackPolicy, maxQAQuota);
      String msg = "Connect to odps project %s successfully";
      log.info(String.format(msg, odps.getDefaultProject()));

    } catch (OdpsException | ReloadException e) {
      // ReloadException is what the SDK raises for a project it cannot read: an unreachable
      // endpoint, a project that does not exist, credentials it will not accept. Reading the
      // project is part of opening the connection, so it has to fail the same way the
      // OdpsException variants above already do, or the caller gets a RuntimeException where it
      // was promised a SQLException.
      log.error("Connect to odps failed:" + e.getMessage());
      // Opening is the one place the driver can say "there is no connection" with confidence:
      // if the chain carries no service answer, this URL did not get one.
      throw createConnectSQLException(e.getMessage(), e);
    }
  }

  /**
   * Reads an integer connection option without letting a mistyped value escape as an unchecked
   * exception.
   *
   * <p>A driver may only report a refused connection through {@link SQLException}. Left to
   * {@code Integer.parseInt}, {@code readTimeout=abc} would arrive as a
   * {@link NumberFormatException}, which the consumers that care -- a pool deciding whether to
   * retry, back off or fail -- do not treat as a connection failure at all, so they keep retrying
   * a configuration that can never work. Name the option in both accepted spellings, quote the
   * rejected value, and keep the parse failure as the cause.
   */
  private static int parseIntOption(String rawValue, String urlKey, String propertyKey)
      throws SQLException {
    try {
      return Integer.parseInt(rawValue);
    } catch (NumberFormatException e) {
      throw new SQLException(
          ConnectionResource.invalidOptionMessage(rawValue, urlKey, propertyKey, "an integer"),
          SqlStates.UNABLE_TO_CONNECT, 0, e);
    }
  }

  public boolean isOdpsNamespaceSchema() {
    return odpsNamespaceSchema;
  }

  /**
   * @return true when ARRAY columns must keep returning {@code java.util.List} from
   *     {@code getObject()} for backward compatibility.
   */
  public boolean isLegacyArrayGetObject() {
    return legacyArrayGetObject;
  }

  public MaxQAConnInfo checkIfEnableMaxQA(String quotaName) {
    try {
      MaxQAConnInfo quotaInfo = odps.quotas().getMaxQAConnInfo(quotaName);
      return quotaInfo;
    } catch (Exception e) {
      log.warn(
        "Get MaxQA connection(" + quotaName + ") failed because " + e.getMessage());
      if (interactiveMode == ExecuteMode.INTERACTIVE) {
        maxQARoutingCheckFailure = e;
      }
      return null;
    }
  }

  SQLException createSQLException(String message, Exception cause) {
    return createSQLException(message, cause, maxQARoutingCheckFailure);
  }

  /** The same report for a failure that happened while the connection was being opened. */
  SQLException createConnectSQLException(String message, Exception cause) {
    return createSQLException(message, cause, maxQARoutingCheckFailure, true);
  }

  static SQLException createSQLException(String message, Exception cause,
                                        Exception maxQARoutingCheckFailure) {
    return createSQLException(message, cause, maxQARoutingCheckFailure, false);
  }

  static SQLException createSQLException(String message, Exception cause,
                                        Exception maxQARoutingCheckFailure, boolean opening) {
    String combinedMessage = message;
    if (maxQARoutingCheckFailure != null
        && !StringUtils.isNullOrEmpty(maxQARoutingCheckFailure.getMessage())) {
      String routingFailure = "MaxQA routing check failed before fallback: "
                              + maxQARoutingCheckFailure.getMessage();
      combinedMessage = StringUtils.isNullOrEmpty(message)
                        ? routingFailure
                        : message + "\n" + routingFailure;
    }

    SQLException sqlException = opening
                                ? SqlStates.connectFailure(combinedMessage, cause)
                                : SqlStates.sqlException(combinedMessage, cause);
    if (maxQARoutingCheckFailure != null && maxQARoutingCheckFailure != cause) {
      sqlException.addSuppressed(maxQARoutingCheckFailure);
    }
    return sqlException;
  }

  public void initSQLExecutor(String serviceName, FallbackPolicy fallbackPolicy,
                              MaxQAConnInfo maxQAQuota)
    throws OdpsException {
    // only support major version when attaching a session
    Map<String, String> hints = new HashMap<>();
    if (!StringUtils.isNullOrEmpty(majorVersion)) {
      hints.put(MAJOR_VERSION, majorVersion);
    }
    for (String key : info.stringPropertyNames()) {
      if (key.startsWith(ODPS_SETTING_PREFIX)) {
        hints.put(key, info.getProperty(key));
      }
    }
    SQLExecutorBuilder builder = new SQLExecutorBuilder();
    Odps executeOdps = this.odps;
    if (!StringUtils.isNullOrEmpty(executeProject)) {
      executeOdps = this.odps.clone();
      executeOdps.setDefaultProject(executeProject);
    }
    builder.odps(executeOdps)
      .executeMode(interactiveMode)
      .properties(hints)
      .serviceName(serviceName)
      .fallbackPolicy(fallbackPolicy)
      .enableReattach(true)
      .attachTimeout(attachTimeout)
      .quotaName(fallbackQuota)
      .tunnelQuotaName(tunnelQuotaName)
      .tunnelEndpoint(tunnelEndpoint)
      .tunnelGetResultMaxRetryTime(tunnelRetryTime)
      .taskName(OdpsStatement.getDefaultTaskName())
      .enableCommandApi(enableCommandApi)
      .tunnelSocketTimeout(tunnelConnectTimeout)
      .tunnelReadTimeout(tunnelReadTimeout)
      .enableOdpsNamespaceSchema(odpsNamespaceSchema)
      .useInstanceTunnel(useInstanceTunnel)
      .setEnableTypedResult(enableTypedResult)
      .logviewVersion(logviewVersion)
      .setSkipCheckIfSelect(skipCheckIfSelect);

    if (enableMaxQA || interactiveMode == ExecuteMode.INTERACTIVE_V2) {
      builder.maxQAConnInfo(maxQAQuota);
      builder.enableMaxQA(true);
      this.interactiveMode = ExecuteMode.INTERACTIVE_V2;
    }
    long startTime = System.currentTimeMillis();
    this.executorBuilder = builder;
    this.executor = builder.build();
    if (interactiveMode == ExecuteMode.INTERACTIVE && executor.getInstance() != null) {
      long cost = System.currentTimeMillis() - startTime;
      log.info(String.format(
        "Attach success, instanceId:%s, attach and get tunnel endpoint time cost=%d",
        executor.getInstance().getId(), cost));
    }
  }

  @Override
  public OdpsPreparedStatement prepareStatement(String sql) throws SQLException {
    OdpsPreparedStatement stmt;
    if (async) {
      stmt = new OdpsAsyncPreparedStatement(this, sql);
    } else {
      stmt = new OdpsPreparedStatement(this, sql);
    }
    stmtHandles.add(stmt);
    return stmt;
  }

  @Override
  public PreparedStatement prepareStatement(String sql, int autoGeneratedKeys) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public PreparedStatement prepareStatement(String sql, int[] columnIndexes) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public PreparedStatement prepareStatement(String sql, String[] columnNames) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  /**
   * Only support the following type
   *
   * @param sql                  the prepared sql
   * @param resultSetType        TYPE_SCROLL_INSENSITIVE or ResultSet.TYPE_FORWARD_ONLY
   * @param resultSetConcurrency CONCUR_READ_ONLY
   * @return OdpsPreparedStatement
   * @throws SQLException wrong type
   */
  @Override
  public OdpsPreparedStatement prepareStatement(String sql, int resultSetType,
                                                int resultSetConcurrency) throws SQLException {
    checkClosed();

    if (resultSetType == ResultSet.TYPE_SCROLL_SENSITIVE) {
      throw new SQLFeatureNotSupportedException("Statement with resultset type: " + resultSetType
                                                + " is not supported");
    }

    if (resultSetConcurrency == ResultSet.CONCUR_UPDATABLE) {
      throw new SQLFeatureNotSupportedException("Statement with resultset concurrency: "
                                                + resultSetConcurrency + " is not supported");
    }

    boolean isResultSetScrollable = (resultSetType == ResultSet.TYPE_SCROLL_INSENSITIVE);
    OdpsPreparedStatement stmt;
    if (async) {
      stmt = new OdpsAsyncPreparedStatement(this, sql, isResultSetScrollable);
    } else {
      stmt = new OdpsPreparedStatement(this, sql, isResultSetScrollable);
    }
    stmtHandles.add(stmt);
    return stmt;
  }

  @Override
  public PreparedStatement prepareStatement(String sql, int resultSetType,
                                            int resultSetConcurrency, int resultSetHoldability)
    throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public CallableStatement prepareCall(String sql) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency)
    throws SQLException {
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public CallableStatement prepareCall(String sql, int resultSetType, int resultSetConcurrency,
                                       int resultSetHoldability) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public String nativeSQL(String sql) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public boolean getAutoCommit() throws SQLException {
    return true;
  }

  @Override
  public void setAutoCommit(boolean autoCommit) throws SQLException {
    if (!autoCommit) {
      log.error(Thread.currentThread().getStackTrace()[1].getMethodName()
                + " to false is not supported!!!");
      throw new SQLFeatureNotSupportedException("disabling autocommit is not supported");
    }
  }

  @Override
  public void commit() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public void rollback() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public void rollback(Savepoint savepoint) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public void close() throws SQLException {
    SQLException firstFailure = null;
    RuntimeException escaped = null;
    try {
      if (!isClosed) {
        // Snapshot: stmt.close() removes the handle from the live list.
        // One statement failing to clean up must not stop the statements after it, whose own
        // upload is still theirs to finish, and must not leave the connection reporting itself
        // open after close() already returned to the caller. Every failure is reported: the one
        // that leads as the thrown exception, the rest attached to it.
        for (Statement stmt : snapshotOfStatementHandles()) {
          try {
            // The guard is inside the per-handle try on purpose: Statement.isClosed() is declared
            // to throw SQLException, so a handle that cannot even answer whether it is closed must
            // not be able to stop the cleanup of the handles behind it either.
            if (stmt != null && !stmt.isClosed()) {
              stmt.close();
            }
          } catch (SQLException cleanupFailure) {
            firstFailure = keep(firstFailure, cleanupFailure);
          }
        }
        // SQLExecutor.close() declares no checked exception, so only an unchecked failure can
        // escape here. It still leads the way out, as it does today, but the statement failures
        // already collected are attached to it rather than dropped, and the executor leg can no
        // longer skip isClosed -- the finally block below owns that.
        if (runningInInteractiveMode()) {
          try {
            executor.close();
          } catch (RuntimeException executorFailure) {
            escaped = executorFailure;
          }
        }
      }
    } finally {
      // Closed is a fact about this call, whatever the cleanup did.
      isClosed = true;
    }
    log.info("connection closed");
    if (escaped != null) {
      if (firstFailure != null) {
        escaped.addSuppressed(firstFailure);
      }
      throw escaped;
    }
    if (firstFailure != null) {
      throw firstFailure;
    }
  }

  /** Keep the failure that leads and attach the later ones, so no cleanup error is dropped. */
  private static SQLException keep(SQLException first, SQLException next) {
    if (first == null) {
      return next;
    }
    first.addSuppressed(next);
    return first;
  }

  @Override
  public boolean isClosed() throws SQLException {
    return isClosed;
  }

  @Override
  public DatabaseMetaData getMetaData() throws SQLException {
    checkClosed();
    return new OdpsDatabaseMetaData(this);
  }

  @Override
  public boolean isReadOnly() throws SQLException {
    return readOnly;
  }

  @Override
  public void setReadOnly(boolean readOnly) throws SQLException {
    this.readOnly = readOnly;
    if (readOnly) {
      log.info("Read-only mode enabled");
    } else {
      log.info("Read-only mode disabled");
    }
  }

  @Override
  public String getCatalog() throws SQLException {
    return catalogSchema.getCatalog();
  }

  /**
   * ODPS doesn't support the concept of catalog Each connection is associated with one endpoint
   * (embedded in the connection url). Each endpoint has a couple of projects (schema)
   */
  @Override
  public void setCatalog(String catalog) throws SQLException {
    catalogSchema.setCatalog(catalog);
  }

  @Override
  public int getTransactionIsolation() throws SQLException {
    return Connection.TRANSACTION_NONE;
  }

  @Override
  public void setTransactionIsolation(int level) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public SQLWarning getWarnings() throws SQLException {
    return warningChain;
  }

  @Override
  public void clearWarnings() throws SQLException {
    warningChain = null;
  }

  @Override
  public Map<String, Class<?>> getTypeMap() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public void setTypeMap(Map<String, Class<?>> map) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int getHoldability() throws SQLException {
    return ResultSet.HOLD_CURSORS_OVER_COMMIT;
  }

  @Override
  public void setHoldability(int holdability) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public Savepoint setSavepoint() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public Savepoint setSavepoint(String name) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public void releaseSavepoint(Savepoint savepoint) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public OdpsStatement createStatement() throws SQLException {
    checkClosed();
    OdpsStatement stmt;
    if (async) {
      stmt = new OdpsAsyncStatement(this, false);
    } else {
      stmt = new OdpsStatement(this, false);
    }
    stmtHandles.add(stmt);
    return stmt;
  }

  /**
   * Only support the following type:
   *
   * @param resultSetType        TYPE_SCROLL_INSENSITIVE or ResultSet.TYPE_FORWARD_ONLY
   * @param resultSetConcurrency CONCUR_READ_ONLY
   * @return OdpsStatement object
   * @throws SQLException wrong type
   */
  @Override
  public OdpsStatement createStatement(int resultSetType, int resultSetConcurrency)
    throws SQLException {
    checkClosed();

    boolean isResultSetScrollable;

    switch (resultSetType) {
      case ResultSet.TYPE_FORWARD_ONLY:
        isResultSetScrollable = false;
        break;
      case ResultSet.TYPE_SCROLL_INSENSITIVE:
        isResultSetScrollable = true;
        break;
      default:
        throw new SQLFeatureNotSupportedException(
          "only support statement with ResultSet type: TYPE_SCROLL_INSENSITIVE, ResultSet.TYPE_FORWARD_ONLY");
    }

    switch (resultSetConcurrency) {
      case ResultSet.CONCUR_READ_ONLY:
        break;
      default:
        throw new SQLFeatureNotSupportedException(
          "only support statement with ResultSet concurrency: CONCUR_READ_ONLY");
    }
    OdpsStatement stmt;
    if (async) {
      stmt = new OdpsAsyncStatement(this, isResultSetScrollable);
    } else {
      stmt = new OdpsStatement(this, isResultSetScrollable);
    }
    stmtHandles.add(stmt);
    return stmt;
  }

  @Override
  public Statement createStatement(int resultSetType, int resultSetConcurrency,
                                   int resultSetHoldability) throws SQLException {
    log.warn("Ingore resultSetHoldability when create Statement");
    return createStatement(resultSetType, resultSetConcurrency);
  }

  @Override
  public Clob createClob() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public Blob createBlob() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public NClob createNClob() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public SQLXML createSQLXML() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  /**
   * Report whether this connection can still be used.
   *
   * <p>There is nothing to probe: {@code OdpsConnection} holds no server session in the default
   * (offline) mode and the REST layer re-authenticates per request, so the checks the constructor
   * already performed are the checks. What must not happen is answering {@code true} for a
   * connection that was closed -- a pool uses this call to decide whether to keep or discard the
   * physical connection, and a {@code true} there makes it hand a dead connection to the next
   * caller instead of opening a new one.
   *
   * @param timeout seconds to wait for the validity check; {@code 0} means no timeout is applied
   * @return {@code false} once this connection has been closed, {@code true} while it is open
   * @throws SQLException if {@code timeout} is negative
   */
  @Override
  public boolean isValid(int timeout) throws SQLException {
    if (timeout < 0) {
      throw new SQLException("isValid timeout must not be negative, but was " + timeout);
    }
    return !isClosed;
  }

  @Override
  public void setClientInfo(String name, String value) throws SQLClientInfoException {
    this.info.put(name, value);
  }

  @Override
  public Properties getClientInfo() throws SQLException {
    return info;
  }

  @Override
  public void setClientInfo(Properties properties) throws SQLClientInfoException {
    this.info.putAll(properties);
  }

  @Override
  public String getClientInfo(String name) throws SQLException {
    return info.getProperty(name);
  }

  @Override
  public Array createArrayOf(String typeName, Object[] elements) throws SQLException {
    TypeInfo typeInfo = TypeInfoParser.getTypeInfoFromTypeString(typeName);
    ArrayTypeInfo arrayTypeInfo = TypeInfoFactory.getArrayTypeInfo(typeInfo);
    return new OdpsArray(elements, arrayTypeInfo);
  }

  @Override
  public Struct createStruct(String typeName, Object[] attributes) throws SQLException {
    TypeInfo typeInfo = TypeInfoParser.getTypeInfoFromTypeString(typeName);
    if (typeInfo instanceof StructTypeInfo) {
      return new OdpsStruct(attributes, (StructTypeInfo) typeInfo);
    } else {
      throw new SQLException(
        "createStruct only support StructTypeInfo, but got " + typeInfo.getTypeName());
    }
  }

  @Override
  public String getSchema() throws SQLException {
    checkClosed();
    return catalogSchema.getSchema();
  }

  @Override
  public void setSchema(String schema) throws SQLException {
    checkClosed();
    catalogSchema.setSchema(schema);
  }

  @Override
  public void abort(Executor executor) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  @Override
  public int getNetworkTimeout() throws SQLException {
    log.error(Thread.currentThread().getStackTrace()[1].getMethodName() + " is not supported!!!");
    throw new SQLFeatureNotSupportedException();
  }

  public Odps getOdps() {
    return this.odps;
  }

  /**
   * Drop a statement handle that the caller has already closed.
   *
   * <p>Called from {@link OdpsStatement#close()}. Statements are only tracked so that
   * {@link #close()} can clean up handles the application forgot; keeping closed ones costs the
   * pool a per-statement leak over the life of the connection.
   */
  void forgetStatement(Statement stmt) {
    stmtHandles.remove(stmt);
  }

  private List<Statement> snapshotOfStatementHandles() {
    synchronized (stmtHandles) {
      return new ArrayList<>(stmtHandles);
    }
  }

  public TimeZone getTimezone() {
    return tz;
  }

  public boolean isUseProjectTimeZone() {
    return useProjectTimeZone;
  }

  /**
   * For test
   *
   * @param useProjectTimeZone
   */
  public void setUseProjectTimeZone(boolean useProjectTimeZone) {
    this.useProjectTimeZone = useProjectTimeZone;
  }

  private void checkClosed() throws SQLException {
    if (isClosed) {
      throw new SQLException("the connection has already been closed",
                             SqlStates.CONNECTION_NOT_IN_USE);
    }
  }

  protected String getCharset() {
    return charset;
  }

  protected String getLogviewHost() {
    return logviewHost;
  }

  public Properties getSqlTaskProperties() {
    return sqlTaskProperties;
  }

  public String getTunnelEndpoint() {
    return tunnelEndpoint;
  }

  public String getTunnelQuotaName() {
    return tunnelQuotaName;
  }

  public SQLExecutor getExecutor() {
    return executor;
  }

  public SQLExecutorBuilder getExecutorBuilder() {
    return executorBuilder;
  }

  public ExecuteMode getInteractiveMode() {
    return interactiveMode;
  }

  public boolean runningInInteractiveMode() {
    return interactiveMode != ExecuteMode.OFFLINE;
  }

  Map<String, Map<String, List<String>>> getTables() {
    return tables;
  }

  public String getExecuteProject() {
    return executeProject;
  }

  public Long getAutoSelectLimit() {
    return autoSelectLimit;
  }

  public Long getCountLimit() {
    return resultCountLimit;
  }

  public Long getSizeLimit() {
    return resultSizeLimit;
  }

  public boolean disableConnSetting() {
    return disableConnSetting;
  }

  public boolean enableLimit() {
    return enableLimit;
  }

  public boolean isAutoLimitFallback() {
    return autoLimitFallback;
  }

  public void setEnableLimit(boolean enableLimit) {
    this.enableLimit = enableLimit;
  }

  public int getRetryTime() {
    if (retryTime <= 0) {
      return odps.getRestClient().getRetryTimes();
    }
    return retryTime;
  }

  public void setRetryTime(int retryTime) {
    if (retryTime <= 0) {
      throw new IllegalArgumentException("retry-times should be positive.");
    }
    this.retryTime = retryTime;
    odps.getRestClient().setRetryTimes(this.retryTime);
  }

  public int getReadTimeout() {
    if (readTimeout == -1) {
      return odps.getRestClient().getReadTimeout();
    }

    return readTimeout;
  }

  public void setReadTimeout(int readTimeout) {
    if (readTimeout <= 0) {
      throw new IllegalArgumentException("read-timeout should be positive.");
    }
    this.readTimeout = readTimeout;
    odps.getRestClient().setReadTimeout(this.readTimeout);
  }

  public int getConnectTimeout() {
    if (connectTimeout == -1) {
      return odps.getRestClient().getConnectTimeout();
    }

    return connectTimeout;
  }

  public void setConnectTimeout(int connectTimeout) {
    if (connectTimeout <= 0) {
      throw new IllegalArgumentException("connect-timeout should be positive.");
    }
    this.connectTimeout = connectTimeout;
    odps.getRestClient().setConnectTimeout(this.connectTimeout);
  }

  public int getTunnelReadTimeout() {
    return tunnelReadTimeout;
  }

  public int getTunnelConnectTimeout() {
    return tunnelConnectTimeout;
  }

  public boolean isEnableCommandApi() {
    return enableCommandApi;
  }

  public boolean isEnableMaxQA() {
    return enableMaxQA;
  }

  public boolean isHttpsCheck() {
    return httpsCheck;
  }

  public boolean isSkipSqlCheck() {
    return skipSqlCheck;
  }

  public boolean isSkipSqlInjectCheck() {
    return skipSqlInjectCheck;
  }

  public boolean isTunnelDownloadUseSingleReader() {
    return tunnelDownloadUseSingleReader;
  }

  public boolean isUseInstanceTunnel() {
    return useInstanceTunnel;
  }

  public boolean isVerbose() {
    return verbose;
  }

  public boolean isReadOnlyConnection() {
    return readOnly;
  }

  public long getFetchResultSplitSize() {
    return fetchResultSplitSize;
  }

  public int getFetchResultThreadNum() {
    return fetchResultThreadNum;
  }

  public int getFetchResultPreloadSplitNum() {
    return fetchResultPreloadSplitNum;
  }

  public long getLongJobWarningThreshold() {
    return longJobWarningThreshold;
  }

  /**
   * get/set catalog/schema depends on odpsNamespaceSchema flag
   */
  static class CatalogSchema {

    private Odps odps;
    private boolean twoTier = true;

    CatalogSchema(Odps odps, boolean odpsNamespaceSchema) {
      this.odps = odps;
      this.twoTier = !odpsNamespaceSchema;
    }

    String getCatalog() {
      return odps.getDefaultProject();
    }

    void setCatalog(String catalog) {
      odps.setDefaultProject(catalog);
    }

    String getSchema() {
      if (twoTier) {
        return null;
      } else {
        return odps.getCurrentSchema();
      }
    }

    void setSchema(String schema) {
      if (!twoTier) {
        this.odps.setCurrentSchema(schema);
      }
    }
  }
}
