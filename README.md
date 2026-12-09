# ODPS JDBC

![build](https://github.com/aliyun/aliyun-odps-jdbc/actions/workflows/maven.yml/badge.svg)
[![Maven Central](https://maven-badges.herokuapp.com/maven-central/com.aliyun.odps/odps-jdbc/badge.svg)](https://maven-badges.herokuapp.com/maven-central/com.aliyun.odps/odps-jdbc)

## Chinese Docs

[MaxCompute JDBC介绍](https://help.aliyun.com/document_detail/143408.html)

## Installation

Generally, there are two ways to use ODPS JDBC driver in your project.

1.The first one is to use the standalone library:

* Download the with-dependencies-jar
  from [release page](https://github.com/aliyun/aliyun-odps-jdbc/releases).
* Checkout the [CHANGELOG](https://github.com/aliyun/aliyun-odps-jdbc/blob/master/CHANGELOG.md).

Starting in 3.10.20, the GitHub release JAR includes the SLF4J API and runs as a single JAR.
For Maven Central, use the dependency below instead: its driver leaves SLF4J outside the JAR
and Maven resolves the API transitively. Neither distribution bundles a logging provider.

2.The second is to rely on maven to resolve the dependencies for you:

```xml

<dependency>
    <groupId>com.aliyun.odps</groupId>
    <artifactId>odps-jdbc</artifactId>
    <version>VERSION</version>
</dependency>
```

## Getting Started

Using ODPS JDBC driver is just as using other JDBC drivers. It contains the following few steps:

1\. Explictly load the ODPS JDBC driver using `Class.forName()`:

```java
Class.forName("com.aliyun.odps.jdbc.OdpsDriver");
```

2\. Connect to the ODPS by creating a `Connection` object with the JDBC driver:

```java
Connection conn=DriverManager.getConnection(url,accessId,accessKey);
```

The ODPS server works with RESTful API, so the url looks like:

```java
String url="jdbc:odps:ENDPOINT?project=PROJECT_NAME&charset=UTF-8";
```

The connection properties can also be passed through `Properties`. For example:

```java
Properties config=new Properties();
    config.put("access_id","...");
    config.put("access_key","...");
    config.put("project_name","...");
    config.put("charset","...");
    Connection conn=DriverManager.getConnection("jdbc:odps:<endpoint>",config);
```

3\. Submit SQL to ODPS by creating `Statement` object and using its `executeQuery()` method:

```java
Statement stmt=conn.createStatement();
    ResultSet rs=stmt.executeQuery("SELECT foo FROM bar");
```

4\. Process the result set.

For example:

```java
while(rs.next()){
    ...
    }
```

### Connection String Parameters

It is recommended that the key and value in URL should be encoded by using
java.net.URLEncoder#encode(java.lang.String).

#### Basic

|      URL key       |     Property Key     | Required | Default value  | Description                                                                          |
|:------------------:|:--------------------:|:--------:|:--------------:|:-------------------------------------------------------------------------------------|
|     `endpoint`     |     `end_point`      |   True   |                | The endpoint of your MaxCompute service                                              |
|     `project`      |    `project_name`    |   True   |                | The name of your MaxCompute project                                                  |
|     `accessId`     |     `access_id`      |   True   |                | Your Alibaba Cloud access key ID                                                     |
|    `accessKey`     |     `access_key`     |   True   |                | Your Alibaba Cloud access key secret                                                 |
| `interactiveMode`  |  `interactive_mode`  |  False   |     false      | Enable MCQA (interactive mode: maxqa/mcqa/offline, or true/false for simple boolean) |
|     `logview`      |    `logview_host`    |  False   | Provided by MC | The endpoint of MaxCompute Logview                                                   |
|  `tunnelEndpoint`  |  `tunnel_endpoint`   |  False   | Provided by MC | The endpoint of the MaxCompute Tunnel service. Supplying it skips that routing request as well -- see [Connection validation](#connection-validation). |
| `enableOdpsLogger` | `enable_odps_logger` |  False   |     false      | Enable MaxCompute JDBC logger                                                        |

#### Advanced

|          URL key          |         Property Key         | Required |      Default value      | Description                                                                                                                                         |
|:-------------------------:|:----------------------------:|:--------:|:-----------------------:|:----------------------------------------------------------------------------------------------------------------------------------------------------|
|        `stsToken`         |         `sts_token`          |  False   |                         | The Alibaba Cloud STS token                                                                                                                         |
|       `logConfFile`       |       `log_conf_file`        |  False   |                         | The configuration path for SLF4J                                                                                                                    |
|         `charset`         |          `charset`           |  False   |          UTF-8          | The charset of the inputs and outputs                                                                                                               |
| `enableTypedResult` | `enable_typed_result` | False | true | Parse MaxQA direct CSV results using their schema; false returns all columns as strings. Tunnel results are unchanged. |
|     `executeProject`      |    `execute_project_name`    |  False   |                         | For MCQA, the name of the MaxCompute project in which actually execute the queries                                                                  |
|     `alwaysFallback`      |      `always_fallback`       |  False   |          false          | For MCQA, fall back to regular mode if any exception happened                                                                                       |
| `instanceTunnelMaxRecord` | `instance_tunnel_max_record` |  False   |     -1 (unlimited)      | For MCQA, max number of records within a result set, enableLimit option should set to false                                                         |
|  `instanceTunnelMaxSize`  |  `instance_tunnel_max_size`  |  False   |     -1 (unlimited)      | For MCQA, max size of a result set in byte                                                                                                          |
|       `enableLimit`       |        `enable_limit`        |  False   |      true(limited)      | Download permission won't be checked if enableLimit is set true, but your result record count will be limited to 10000                              |
|    `autoLimitFallback`    |    `auto_limit_fallback`     |  False   | False(no auto fallback) | For non-MCQA mode, result record count will be limited to 10000 when no download permission exception happened and autoLimitFallback is set to true |

#### MCQA

|             URL key             |           Property Key            | Required |  Default value   | Description                                                                                |
|:-------------------------------:|:---------------------------------:|:--------:|:----------------:|:-------------------------------------------------------------------------------------------|
|        `interactiveMode`        |        `interactive_mode`         |  False   |      false       | Enable MCQA (interactive mode: maxqa/mcqa/offline, or true/false for simple boolean)       |
|    `interactiveServiceName`     |    `interactive_service_name`     |  False   | `public.default` | The interactive service name to use (for MCQA)                                             |
|         `majorVersion`          |          `major_version`          |  False   |    `default`     | The major version to use for execution                                                     |
|        `autoSelectLimit`        |        `auto_select_limit`        |  False   |   -1(limited)    | Set limit for number of records returned in selects without explicit limit conditions      |
|    `fallbackForUnknownError`    |    `fallback_for_unknownerror`    |  False   |       true       | Whether to fall back for unknown errors                                                    |
| `fallbackForResourceNotEnough`  | `fallback_for_resourcenotenough`  |  False   |       true       | Whether to fall back for resource not enough errors                                        |
|     `fallbackForUpgrading`      |     `fallback_for_upgrading`      |  False   |       true       | Whether to fall back for service upgrading errors                                          |
|   `fallbackForRunningTimeout`   |   `fallback_for_runningtimeout`   |  False   |       true       | Whether to fall back for running timeout errors                                            |
| `fallbackForUnsupportedFeature` | `fallback_for_unsupportedfeature` |  False   |       true       | Whether to fall back for unsupported feature errors                                        |
|        `disableFallback`        |        `disable_fallback`         |  False   |      false       | Disable all fallback behavior                                                              |
|         `fallbackQuota`         |         `fallback_quota`          |  False   |                  | The fallback quota to use                                                                  |
|         `attachTimeout`         |         `attach_timeout`          |  False   |        -1        | The timeout for attaching to running jobs, unit depends on specific timeout implementation |

#### Tunnel and Network Settings

|             URL key             |            Property Key             | Required | Default value | Description                                                                           |
|:-------------------------------:|:-----------------------------------:|:--------:|:-------------:|:--------------------------------------------------------------------------------------|
|        `tunnelRetryTime`        |         `tunnel_retry_time`         |  False   |       6       | The number of times to retry tunnel operations upon failure                           |
|       `useInstanceTunnel`       |        `use_instance_tunnel`        |  False   |     true      | Whether to use instance tunnel for reading result sets, not recommend set it to false. Turning it off also removes the Tunnel routing request `getConnection()` would otherwise make -- see [Connection validation](#connection-validation). |
|       `tunnelReadTimeout`       |        `tunnel_read_timeout`        |  False   |      -1       | Tunnel read timeout, **in seconds**. -1 leaves the Java SDK default (300 s) in place, it does not mean "no timeout" |
|     `tunnelConnectTimeout`      |      `tunnel_connect_timeout`       |  False   |      -1       | Tunnel connect timeout, **in seconds**. -1 leaves the Java SDK default (180 s) in place, it does not mean "no timeout" |
| `tunnelDownloadUseSingleReader` | `tunnel_download_use_single_reader` |  False   |    `true`     | Whether to use a single reader for tunnel downloads                                   |
|     `fetchResultSplitSize`      |      `fetch_result_split_size`      |  False   |     10000     | The size of result splits for fetching                                                |
|  `fetchResultPreloadSplitNum`   |  `fetch_result_preload_split_num`   |  False   |      `5`      | Number of splits to preload when fetching results                                     |
|     `fetchResultThreadNum`      |      `fetch_result_thread_num`      |  False   |       5       | Number of threads to use for result fetching                                          |

> **Units, and what `-1` really means.** Both tunnel timeouts count **seconds**, not milliseconds:
> `tunnelConnectTimeout=3` bounds the attempt at three seconds. The driver copies the number into the
> Java SDK's tunnel configuration (`setSocketConnectTimeout` / `setSocketTimeout`, javadoc 单位秒,
> defaults 180 s and 300 s), which becomes milliseconds only at the last step -- `DefaultConnection`
> multiplies the REST client's value by 1000, the netty upsert client sets `CONNECT_TIMEOUT_MILLIS` to
> it times 1000. Every tunnel client the driver builds from the connection consumes them: the
> instance-tunnel paths that read query results (direct download and the parallel offline reader),
> and the write sessions (table upload and transactional upsert). Measured against a
> TEST-NET blackhole and a silent loopback listener (JDK 8, SDK 0.58.1-public, one attempt): connect
> `1 / 3 / 6` returned in 1.09 / 3.09 / 6.09 s and read `1 / 2 / 4` in 1.09 / 2.09 / 4.09 s. Read as
> milliseconds, all six would have returned within ~10 ms, and a `tunnelReadTimeout=60000` written
> with "one minute" in mind is really 60000 s.
> `-1` is never handed over: the driver writes the option only when it is `>= 0`, so the documented
> default keeps the SDK's own 180 s / 300 s instead of removing the timeout. `0` does get written,
> and it leaves no SDK-imposed bound: with `0` in the configuration neither call returned within the
> 30 s cap of the measurement, while `1` returned in ~1 s.

#### Security and Connection Settings

|          URL key           |         Property Key         | Required | Default value | Description                                                 |
|:--------------------------:|:----------------------------:|:--------:|:-------------:|:------------------------------------------------------------|
|         `stsToken`         |         `sts_token`          |  False   |               | STS token for temporary security credentials                |
| `disableConnectionSetting` | `disable_connection_setting` |  False   |     false     | Disable connection setting updates                          |
|     `enableCommandApi`     |     `enable_command_api`     |  False   |     false     | Enable command API functionality                            |
|        `httpsCheck`        |        `https_check`         |  False   |     false     | Enable HTTPS check for connection security                  |
|      `skipSqlRewrite`      |      `skip_sql_rewrite`      |  False   |     false     | Skip SQL rewriting and optimization during query processing |
|    `skipSqlInjectCheck`    |   `skip_sql_inject_check`    |  False   |     false     | Skip SQL injection check during query processing            |
|    `skipCheckIfSelect`     |     `skipCheckIfSelect`      |  False   |     true      | Skip use antlr4 to check if query is select                 |
|  `legacyArrayGetObject`  |  `legacy_array_get_object`  |  False   |     true      | Keep the raw `java.util.List` produced by the record reader when an ARRAY column is read through the untyped `getObject()` -- the behaviour shipped since 3.6.x, so existing applications that cast the value to `java.util.List` keep working. Set it to `false` to get the standard `java.sql.Array` mapping declared by `Types.ARRAY` instead. Only the untyped path is affected: `getObject(int, Class)` always honours the explicitly requested type, so `getObject(i, List.class)` returns the list and `getObject(i, Array.class)` returns a `java.sql.Array` regardless of this flag |
|        `quotaName`         |         `quota_name`         |  False   |    Not set    | The name of the query quota class to use for execution      |

#### Timeouts and Networking

|     URL key      |   Property Key    | Required | Default value | Description                                                         |
|:----------------:|:-----------------:|:--------:|:-------------:|:--------------------------------------------------------------------|
|  `readTimeout`   |  `read_timeout`   |  False   |      -1       | Read timeout in milliseconds, -1 means no timeout                   |
| `connectTimeout` | `connect_timeout` |  False   |      -1       | Connect timeout in milliseconds, -1 means no timeout                |
|   `retryTime`    |   `retry_time`    |  False   |      -1       | Number of retry attempts for failed operations, -1 means no retries |

#### Schema and Catalog Settings

|        URL key        |      Property Key       | Required |       Default value       | Description                                                            |
|:---------------------:|:-----------------------:|:--------:|:-------------------------:|:-----------------------------------------------------------------------|
| `odpsNamespaceSchema` | `odps_namespace_schema` |  False   | Judge by project settings | Whether to use ODPS namespace schema feature (true/false). Left unset, the driver takes the answer from the project itself (project property `odps.schema.model.enabled`); **an explicit `true`/`false` overrides that answer** rather than hinting at it -- `true` puts a two-tier project into namespace mode, `false` hides the schemas of a three-tier one. Enable it explicitly on three-tier projects only: on a two-tier project the connection still opens and ordinary statements still run, but the metadata calls that need the schema layer are rejected by the service with `ODPS-0110061 ... Invalid database operations on two-tier model` -- that is `getSchemas()`, and `getTables(..)` called with a `null` schema criterion and no `schema` parameter (see the next row). |
|       `schema`        |        `schema`         |  False   |          default          | Default schema to use for connection (used with namespace schema mode). It also **switches namespace mode on** when `odpsNamespaceSchema` is left unset (set both and the explicit value wins; `schema` together with `odpsNamespaceSchema=false` is refused when the connection is opened). In namespace mode it narrows the work: `getTables(..)` with a `null` schema criterion is restricted to this schema instead of walking one by one through every schema of the project -- which is also how to keep `getTables(..)` usable on a two-tier project that was forced into namespace mode. The no-argument `getSchemas()` is not narrowed by it -- it asks the service to list the project's schemas, so that is the call to expect to fail on a two-tier project. |
| `useProjectTimeZone`  | `use_project_time_zone` |  False   |           false           | Use project time zone instead of client time zone                      |
|      `timeZone`       |       `timezone`        |  False   |        JVM default        | Explicit time zone setting for the connection. Setting it also tells the driver not to read the project's `odps.sql.timezone` -- see [Connection validation](#connection-validation). |

#### Logging and Debugging

|      URL key       |     Property Key     | Required | Default value | Description                          |
|:------------------:|:--------------------:|:--------:|:-------------:|:-------------------------------------|
| `enableOdpsLogger` | `enable_odps_logger` |  False   |     false     | Enable MaxCompute JDBC logger        |
|     `logLevel`     |     `log_level`      |  False   |     INFO      | Set the logging level for the driver |
|     `verbose`      |      `verbose`       |  False   |     false     | Enable verbose output for debugging  |

#### SQL Settings and Feature Control

|          URL key          |         Property Key         | Required | Default value | Description                                                                  |
|:-------------------------:|:----------------------------:|:--------:|:-------------:|:-----------------------------------------------------------------------------|
|       `enableLimit`       |        `enable_limit`        |  False   |     true      | Enable result limits for MCQA mode                                           |
|    `autoLimitFallback`    |    `auto_limit_fallback`     |  False   |     false     | Automatically fallback when auto limit is reached                            |
|        `settings`         |          `settings`          |  False   |    Not set    | A JSON string with additional settings to apply on connection                |
|        `tableList`        |         `table_list`         |  False   |    Not set    | CSV list of table names to preload: project.table[,project.table]            |
|     `logviewVersion`      |      `logview_version`       |  False   |       1       | Set the LogView version to use, 1 or 2                                       |
|          `async`          |           `async`            |  False   |     false     | Enable async execution mode for queries                                      |
| `longJobWarningThreshold` | `long_job_warning_threshold` |  False   |      -1       | Threshold in milliseconds for long-running job warnings, -1 disables warning |

#### ODPS Configuration File

|    URL key    | Description                                              |
|:-------------:|:---------------------------------------------------------|
| `odps_config` | Path to an external ODPS configuration file to load from |

### Request metadata

These options are available starting in JDBC 3.10.20. Set them when opening a connection.
With SDK `0.62.1-public`, the driver sends call context on MaxCompute REST and Tunnel data
requests. The JDBC 3.10.20 release used SDK `0.62.0-public`, which sent
`x-odps-call-context` on MaxCompute REST requests.

| Connection property | URL parameter | Request metadata |
| --- | --- | --- |
| `mc_user_agent_suffix` | `mcUserAgentSuffix` | Appends to the JDBC User-Agent |
| `mc_call_context` | `mcCallContext` | Original JSON. The SDK encodes its UTF-8 bytes as unpadded Base64URL and sets `odps-call-context` |
| `traceparent` | `traceparent` | `traceparent` header |
| `tracestate` | `tracestate` | `tracestate` header |

Connection properties take precedence over URL parameters. An empty value clears the field.
When either trace property is supplied, both trace values come from the properties. Encode URL
parameter values as UTF-8. Connections use their own metadata and ignore the SDK environment
defaults for these fields. Set new values by opening a new connection.

### Connection validation

`getConnection()` runs no dedicated check that the endpoint, the project and the credentials are
correct. What can reject them is the requests it happens to make while opening **in offline
mode** (the default, `interactiveMode=false`): a read of the project property
`odps.schema.model.enabled`, a read of `odps.sql.timezone`, and -- unless a Tunnel endpoint is
already known -- one request to find one. Interactive mode does its own work while opening;
the request counts and timings below are the offline ones. The request-metadata options added in
3.10.20 ([`mcUserAgentSuffix`, `mcCallContext`, `traceparent`, `tracestate`](#request-metadata))
are not on that list: measured on 3.10.21, a connection that sets all four still issues 0 requests
when the reads and the routing lookup are silenced, and still 1 project `GET` when one read is
left in place -- they attach to requests the driver already makes.

- Setting `timeZone` skips the timezone read; giving `odpsNamespaceSchema` an explicit value
  skips the other property read -- and so does setting [`schema`](#connection-string-parameters),
  which switches namespace mode on when `odpsNamespaceSchema` is left unset (the row on `schema`
  documents that, including the refusal when it meets an explicit `odpsNamespaceSchema=false`);
  supplying `tunnelEndpoint` or setting `useInstanceTunnel=false` skips the routing request.
- A **failed** read of `odps.schema.model.enabled` is caught and the driver continues as if the
  project were two-tier, so a three-tier project whose read failed keeps working with two-tier
  semantics and its schema layer stays invisible. In that mode `getSchemas()` answers from the
  project name alone: `OdpsDatabaseMetaData.getSchemas` adds one synthesized row without asking the
  service (measured against a closed port and against a stub replying 403: one row either way, and
  no request from the metadata call). Nothing alerts you. Rejecting a call with
  `ODPS-0110061 ... Invalid database operations on two-tier model` is the **different** case --
  forcing namespace mode *on* for a two-tier project -- and it is documented on `odpsNamespaceSchema`.
- `Connection.isValid()` does not contact the service either: after checking its timeout argument
  it reports whether the handle is closed. That limit reaches pool validation only where the pool
  validates *through* `isValid()`. Measured on 3.10.18 with HikariCP against a closed loopback
  port in this option shape: a pool with no `connectionTestQuery` (so it validates through
  `isValid()`) handed out a connection in 0.19 s, while the same pool configured with
  `connectionTestQuery=SELECT 1` could not come up at all (0.37 s, `ConnectException`) -- a
  validation query does reach the service, so configure one if you want borrowed
  connections to mean something.

With `timeZone` set and either Tunnel silencer set -- documented options, none of them unusual --
`getConnection()` therefore answers success against an unreachable endpoint, a project that does
not exist and an access key the service turns away (measured against a closed loopback port and
against stubs replying 404 and 403: 0.2 s to 8.2 s, 0 or 1 request; re-measured on 3.10.19 on
2026-11-28 at 0.20-0.21 s and 8.20 s for those two shapes, and again on 2026-12-09 on 3.10.21 at
0.207-0.210 s and 8.203-8.205 s, all of them offline). Setting
`schema` instead of an explicit `odpsNamespaceSchema` silences the same namespace read, and that
shape makes **no** request while opening: on 3.10.19, 0 requests in 0.207 s against a 403 stub
where the same URL without `schema` made 1 project `GET`, and 0.21 s against a closed port where
the URL without `schema` spent 8.20 s retrying that read. The first statement is where it
surfaces: a `SQLException`, whose message names the endpoint when the endpoint itself is
unreachable.

None of that transfers to an interactive connection. On 3.10.19 and again on 3.10.21 the same
silenced URL (`timezone`, `tunnelEndpoint`, `schema`) with `interactiveMode=mcqa` made a
`GET /api/connection/mcqa` and a `POST /api/projects/<project>/instances` during
`getConnection()` against a 403 stub -- 2 requests in 0.42 s, and still no rejection of the
endpoint, project or credentials. The options listed above do not predict the request pattern of
an interactive open, so a caller that reasons about what connecting costs has to know which mode
it configured.

If connecting is supposed to mean "this configuration is usable", run one cheap statement
(`SELECT 1`) right after `getConnection()`. A failure there says the statement could not run; it
does not by itself identify the cause, and its `SQLState` depends on what the failing call could
prove, not on the option shape. Measured against a closed loopback port on 3.10.18 (released
2026-10-29), on 3.10.19 (released 2026-11-27) and again on 3.10.21 (released 2026-12-07), a refused
endpoint arrives on this path as
a `SQLException` with `getErrorCode()` `0` and `getSQLState()` `null`: the error-identity work
fills a state only where the failure carries service evidence, and the `08001` fallback lives in
the connection-opening helper (`SqlStates.connectFailure`), so it appears when `getConnection()`
itself fails -- 16.1 s and `08001` on 3.10.19 for a URL that keeps the project read, at
`retryTime=2` -- and not in
a statement run on a handle the driver already handed you. Where the service answers with a
nameable condition, both paths report that state instead: against stubs on 3.10.19 a
`404 NoSuchObject` came back as `42S02` and a `403 AccessDenied` as `42501`, at connect in about
0.3 s and on the first statement in about 0.2 s, both still with `getErrorCode()` `0` because
neither answer carried a numeric `ODPS-` code. So read the message, and see
[Error identity](#error-identity-sqlstate-and-errorcode) for which states exist and what each one
rests on -- in particular `28000` marks credential evidence the driver recognizes, not every
rejection. Do not treat a failure here as proof the configuration is wrong either: a service or
network problem at that moment, or an account that is not allowed to run the query, fails the same
way and needs its own diagnosis.

### Tunnel endpoint

The connection option `tunnelEndpoint` (`tunnel_endpoint` in `Properties`) applies
to ordinary, parallel and scrollable result downloads, MCQA/MaxQA Tunnel results,
and table uploads including transactional Upsert. Read retries keep the same
endpoint. An explicit endpoint failure is reported without switching to automatic
Tunnel routing; omitting the option preserves automatic routing.

Nonblank `Properties` values take precedence over URL values; blank values are
ignored. An `odps_config` file is exclusive, so configure `tunnel_endpoint` inside
that file. If the file omits it while the URL or `Properties` supplies an explicit
endpoint, connection creation fails with a configuration error. Endpoints must be
absolute HTTP(S) base URLs without user information, query parameters or fragments.
The effective connection endpoint is recorded in the connection log.

### Typed MaxQA results

`enableTypedResult` defaults to `true`, preserving schema-based Java types. To return
all columns of a MaxQA direct CSV result as strings, set it to `false` together with
`useInstanceTunnel=false`:

```text
jdbc:odps:https://service.<region>.maxcompute.aliyun.com/api?project=<project>&interactiveMode=MaxQA&quotaName=<quota>&useInstanceTunnel=false&enableTypedResult=false
```

The corresponding `Properties` or `odps_config` key is `enable_typed_result`:

```java
properties.setProperty("enable_typed_result", "false");
```

Only `true` and `false` are accepted, without regard to case. Existing configuration
precedence applies: an `odps_config` file is used exclusively; otherwise `Properties`
override URL options. With typed results disabled, direct CSV values and column
metadata use STRING, including numeric and date/time columns. Null markers such as
`\N` are returned as raw CSV text in this mode. This option does not
change Tunnel result types. The SDK may switch to Tunnel when a direct result is
truncated, so disabling typed results does not guarantee strings on that path.

### Error identity: `SQLState` and `ErrorCode`

Every `SQLException` the driver raises for a failure it can identify carries a standard
`SQLState` and, when the service sent one, the MaxCompute error code in `getErrorCode()`.
Applications and frameworks (connection pools, BI and ETL tools) can branch on those two
fields instead of matching text out of the message.

|   `SQLState`   |                Meaning                |           Typical service evidence           |
|:--------------:|---------------------------------------|----------------------------------------------|
| `08001`        | Could not establish a connection      | Unreachable endpoint, refused option value    |
| `08003`        | Connection already closed             | `createStatement` / `getMetaData` after `close()` |
| `08004`        | The service refused the attempt       | Answered, but not with a nameable condition   |
| `08S01`        | A connection in use failed            | An `IOException` in the cause chain while fetching, closing or transferring |
| `28000`        | The credentials are not accepted      | `ODPS-0410042` invalid signature, bad token   |
| `3D000`        | The project does not exist            | `ODPS-0420111` project not found              |
| `3F000`        | The schema is not usable here         | `ODPS-0110061` on a two-tier project          |
| `42000`        | The statement was rejected            | `ODPS-0130071`, `ODPS-0130161` compile errors |
| `42501`        | Not permitted for this object         | `ODPS-0130013`, Tunnel `NoPermission`         |
| `42S02`        | The table does not exist              | `ODPS-0130131` table not found                |
| `55000`        | The object is closed                  | `execute()` after `Statement.close()`         |
| `0A000`        | Not supported                         | `ODPS-185xxxx` session limits                 |
| `HYT00`        | The query timed out                   | `ODPS-186xxxx` session timeout                |

`getErrorCode()` is the numeric part of the MaxCompute code that the service sent: `ODPS-0130071`
is reported as `130071`. Two rules keep both fields honest:

- A `SQLState` is only reported where the driver has evidence for it. A failure it cannot classify
  -- a `NullPointerException`, or an error code family it has not observed -- keeps
  `getSQLState() == null` rather than answering the generic `HY000`. A fabricated state teaches
  callers to branch on a value that means nothing. `08S01` in particular is reserved for a failure
  whose chain actually contains an I/O failure: a value the driver refuses on the upload path is a
  data error, not a broken connection, and telling a pool otherwise makes it retry or discard a
  connection that is fine.
- Nothing that used to work changes. Exception type, message text and the cause chain are as
  before; these two fields were empty on every service failure before, and `0`/`null` still mean
  "no information".
- A state describes the failure, not its consequence. `08S01` means the communication broke while
  a connection was in use; it does **not** say the operation had no effect. Losing the response to
  a commit is indistinguishable from losing the commit itself, so a caller that replays on
  `08S01` must either know the operation is idempotent or check the outcome (counting rows,
  reading back the partition, asking the service) before replaying. Non-idempotent writes replayed
  on this state can duplicate data.

Two limits this mapping deliberately does not paper over, both measured against a live service:

- Setting up a Tunnel session can fail without any transport evidence. When the SDK reports
  `ErrorCode=Local Error, ErrorMessage=Failed to create upload session with tunnel endpoint ...`,
  the driver receives a tunnel exception carrying neither an `IOException` nor an HTTP status, so
  the failure is reported with an empty `SQLState` and vendor code 0. Inventing `08S01` there would
  mean matching on message wording, and the underlying loss of the cause belongs to the SDK.
- `prepareStatement(String)` and `setAutoCommit(true)` do not check the connection's closed state
  today, so they neither throw nor produce `08003`; `08003` appears on the entry points that do
  check. Both gaps predate this change and are tracked separately rather than folded into it.

```java
try {
  statement.execute(sql);
} catch (SQLException e) {
  switch (String.valueOf(e.getSQLState())) {
    case "42S02":            // the table is gone: recreate it or point elsewhere
    case "3D000":            // the project is gone: this is not retryable
      reconfigure();
      break;
    case "08001":            // never got a connection, so the statement did not run
      retryWithBackoff();
      break;
    case "08S01":            // lost it mid-flight: did the write take effect? unknown
      // A communication failure says nothing about the outcome. The response to a commit can be
      // lost after the commit succeeded, and `OdpsPreparedStatement.close()` reports exactly that
      // through this state. Replay only an idempotent operation, or verify the outcome first.
      if (idempotent(sql)) {
        retryWithBackoff();
      } else {
        checkThenMaybeReplay(sql, e);
      }
      break;
    default:                 // null, or a condition the driver could not name
      report(e.getMessage(), e.getErrorCode(), e);
  }
}
```

## Example

### JDBC Client Sample Code

```java
import java.sql.SQLException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.DriverManager;

public class OdpsJdbcClient {

  private static String driverName = "com.aliyun.odps.jdbc.OdpsDriver";

  /**
   * @param args
   * @throws SQLException
   */
  public static void main(String[] args) throws SQLException {
    try {
      Class.forName(driverName);
    } catch (ClassNotFoundException e) {
      e.printStackTrace();
      System.exit(1);
    }

    // fill in the information here
    String accessId = "your_access_id";
    String accessKey = "your_access_key";
    Connection
        conn =
        DriverManager.getConnection(
            "jdbc:odps:https://service.odps.aliyun.com/api?project=<your_project_name>", accessId,
            accessKey);
    Statement stmt = conn.createStatement();
    String tableName = "testOdpsDriverTable";
    stmt.execute("drop table if exists " + tableName);
    stmt.execute("create table " + tableName + " (key int, value string)");

    String sql;
    ResultSet rs;

    // insert a record
    sql =
        String.format(
            "insert into table %s select 24 key, 'hours' value from (select count(1) from %s) a",
            tableName, tableName);
    System.out.println("Running: " + sql);
    int count = stmt.executeUpdate(sql);
    System.out.println("updated records: " + count);

    // select * query
    sql = "select * from " + tableName;
    System.out.println("Running: " + sql);
    rs = stmt.executeQuery(sql);
    while (rs.next()) {
      System.out.println(String.valueOf(rs.getInt(1)) + "\t" + rs.getString(2));
    }

    // regular query
    sql = "select count(1) from " + tableName;
    System.out.println("Running: " + sql);
    rs = stmt.executeQuery(sql);
    while (rs.next()) {
      System.out.println(rs.getString(1));
    }

    // do not forget to close
    stmt.close();
    conn.close();
  }
}
```

### Setting SQL task properties

```java
stmt.execute("set biz_id=xxxxxx;");
stmt.execute("set odps.sql.mapper.split.size=512;");
```

### Connection Pooling

`OdpsConnection` holds no server session in the default (offline) mode, so a pool may keep and
re-use connections for as long as it likes. Some JDBC knobs behave differently here than on a
transactional database, and the pool will not paper over that for us:

| Pool setting | What the driver actually does |
|:---|:---|
| `autoCommit` | Always `true`. `setAutoCommit(false)` throws `SQLFeatureNotSupportedException`, so a pool configured for manual commits fails at start up. `commit()` and `rollback()` are unsupported for the same reason. |
| `transactionIsolation` | `TRANSACTION_NONE`, and `setTransactionIsolation(..)` throws. Leave the pool's isolation unset. |
| `isValid(timeout)` | `false` once the connection has been closed, `true` while it is open, `SQLException` for a negative timeout. Nothing is probed -- there is no session to keep alive. This is the answer a pool uses to throw away a connection that something else closed and open a fresh one, so leave validation on. HikariCP re-validates a connection that has been idle longer than its bypass window (500 ms by default) and on every keepalive tick. |
| network timeout, `abort()` | Unsupported (both throw). HikariCP detects that and stops calling them. Retire connections with `maxLifetime`/`keepaliveTime` instead. |
| `readOnly` | Remembered, and sent as `odps.sql.read.only=true` with every query; the service enforces it. The pool resets it when the connection comes back. |
| `catalog` | `getCatalog()` is the MaxCompute *project*. `setCatalog(..)` switches the project of that connection and is **not** undone on return unless the pool has a catalog configured: pin `catalog` on the pool if any borrower calls `setCatalog()`. |
| `schema` | Ignored on a two-tier project (`getSchema()` keeps reporting `null`); honoured with `odpsNamespaceSchema=true` / a three-tier project. |

Close your statements. The connection keeps a handle to every statement it created so that closing
the connection can clean up after a caller that did not, and a closed statement drops its handle
again -- on a connection that a pool keeps for hours, that is the difference between a flat
footprint and one retained object per query ever run on it.

HikariCP 4.0.3 is the last release that runs on JDK 8, which is the bytecode this driver targets;
JDK 8 consumers should not put 5.x on the classpath. The regression that pins the behaviour above
is `src/test/java/com/aliyun/odps/jdbc/pool/`.

## Third-party Integration

It is also recommended to use ODPS by using other third-party BI tools or DB visualizer that
supports JDBC.

For example:

* [SQLWorkbench/J]()
* [Squrriel SQL]()
* [Pentaho]()

## Getting Involved

The project is under construction (and not fully JDBC-compliant).
If you dicover any good features which have not been implemented, please fire me
an [Email](mailto:zhangdingxin.zdx@alibaba-inc.com) or just pull a request.

### Architecture

[![](mindmap-thumb.png)](mindmap.pdf)

### Build and run unitest

1.Build from source locally:

```
git clone ....
cd odps-jdbc
mvn package -DskipTests
```

2.Copy out a configuration file:

```
cp ./src/test/resources/conf.properties.example ./src/test/resources/conf.properties
```

3.Fill in your connection strings:

```
access_id=...
access_key=...
end_point=...
project_name=...
logview_host=...
charset=UTF-8
```

4.Run maven test command (or just test it in IntelliJ IDEA):

```
mvn test
```

### JDK compatibility matrix

The driver is compiled for Java 8 and is consumed inside JVMs chosen by the application.
`scripts/jdk-consumer-matrix.sh` runs the packaged jar through classloading, JDBC contract and
resource-close probes on several JVMs at once and fails when a JVM behaves differently; the
`JDK consumer matrix` workflow does the same for JDK 8, 11, 17 and 21 on every pull request. See
[docs/jdk-consumer-matrix.md](docs/jdk-consumer-matrix.md) for how to run it locally, what the
cells prove, what they do not, and the consumer-facing findings recorded so far.

### Data Type Mapping

Currently, 16 ODPS data types are supported. Please see the following table for supported ODPS data
types and corresponding JDBC interfaces.

|   ODPS Type   |          JDBC Interface          | JDBC Type |
|:-------------:|:--------------------------------:|:---------:|
|    TINYINT    |    java.sql.ResultSet.getByte    |  TINYINT  |
|   SMALLINT    |   java.sql.ResultSet.getShort    | SMALLINT  |
|      INT      |    java.sql.ResultSet.getInt     |  INTEGER  |
|    BIGINT     |    java.sql.ResultSet.getLong    |  BIGINT   |
|     FLOAT     |   java.sql.ResultSet.getFloat    |   FLOAT   |
|    DOUBLE     |   java.sql.ResultSet.getDouble   |  DOUBLE   |
|    DECIMAL    | java.sql.ResultSet.getBigDecimal |  DECIMAL  |
|    VARCHAR    |   java.sql.ResultSet.getString   |  VARCHAR  |
|     CHAR      |   java.sql.ResultSet.getString   |   CHAR    |
|    STRING     |   java.sql.ResultSet.getString   |  VARCHAR  |
|    BOOLEAN    |  java.sql.ResultSet.getBoolean   |  BOOLEAN  |
|     DATE      |    java.sql.ResultSet.getDate    |   DATE    |
|   DATETIME    | java.sql.ResultSet.getTimestamp  | TIMESTAMP |
|   TIMESTAMP   | java.sql.ResultSet.getTimestamp  | TIMESTAMP |
| TIMESTAMP_NTZ | java.sql.ResultSet.getTimestamp  | TIMESTAMP |
|    BINARY     |   java.sql.ResultSet.getBytes    |  BINARY   |
|     ARRAY     |   java.sql.ResultSet.getArray    |   ARRAY   |

When the `getObject()` method is called, what is obtained is the Java type directly corresponding to
each ODPS type without any conversion operation. Please see the following table for he
correspondence between ODPS types and Java types.

|   ODPS Type   |           Java Type           |
|:-------------:|:-----------------------------:|
|    TINYINT    |        java.lang.Byte         |
|   SMALLINT    |        java.lang.Short        |
|      INT      |       java.lang.Integer       |
|    BIGINT     |        java.lang.Long         |
|     FLOAT     |        java.lang.Float        |
|    DOUBLE     |       java.lang.Double        |
|    DECIMAL    |     java.math.BigDecimal      |
|    VARCHAR    | com.aliyun.odps.data.Varchar  |
|     CHAR      |   com.aliyun.odps.data.Char   |
|    STRING     |            byte[]             |
|    BOOLEAN    | java.sql.ResultSet.getBoolean |
|     DATE      |      java.time.LocalDate      |
|   DATETIME    |    java.time.ZonedDateTime    |
|   TIMESTAMP   |       java.time.Instant       |
| TIMESTAMP_NTZ |    java.time.LocalDateTime    |
|    BINARY     |  com.aliyun.odps.data.Binary  |
|     ARRAY     |    java.util.List<Object>     |

`ARRAY` is the one row above that depends on a connection property: it is `java.util.List<Object>`
by default (`legacy_array_get_object=true`) and `java.sql.Array` when the connection sets
`legacy_array_get_object=false`. `ResultSet.getObject(i, java.sql.Array.class)` returns a
`java.sql.Array` either way, because an explicitly requested type wins over the column's declared
mapping.

NOTE: Possible timezone issue

DATETIME in MaxCompute is actually defined as EPOCH in milliseconds, which is UTC, and so is
TIMESTAMP in JDBC. This driver fill the DATETIME value directly into JDBC TIMESTAMP and do no parse
or format action. When application that using JDBC display a DATETIME as a human-readable string
format, it is the application itself did the format using application defined or OS defined
timezone. It is suggested to keep your application/OS timezone setting same to MaxCompute to avoid
inconsistent datetime parse/format.

### Type Conversion

Implicit type conversion happens when accessing a ODPS data type with JDBC interfaces other than the
recommended one. Please see the following table for supported implicit conversions.

| JAVA\ODPS  | TINYINT | SMALLINT | INT | BIGINT | FLOAT | DOUBLE | DECIMAL | CHAR | VARCHAR | STRING | DATE | DATETIME | TIMESTAMP | TIMESTAMP_NTZ | BOOLEAN | BINARY |
|:----------:|:-------:|:--------:|:---:|:------:|:-----:|:------:|:-------:|:----:|:-------:|:------:|:----:|:--------:|:---------:|:-------------:|:-------:|:------:|
|    byte    |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |      |          |           |               |    Y    |   Y    |
|   short    |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |      |          |           |               |    Y    |   Y    |
|    int     |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |      |          |           |               |    Y    |   Y    |
|    long    |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |      |          |           |               |    Y    |   Y    |
|   float    |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |      |          |           |               |    Y    |   Y    |
|   double   |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |      |          |           |               |    Y    |   Y    |
| BigDecimal |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |  Y   |          |           |               |    Y    |   Y    |
|   String   |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |  Y   |    Y     |     Y     |       Y       |    Y    |   Y    |
|  byte\[\]  |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |  Y   |    Y    |   Y    |  Y   |    Y     |     Y     |       Y       |    Y    |   Y    |
|    Date    |         |          |     |        |       |        |         |      |         |   Y    |  Y   |    Y     |     Y     |       Y       |         |   Y    |
|    Time    |         |          |     |        |       |        |         |      |         |   Y    |      |    Y     |     Y     |       Y       |         |   Y    |
| Timestamp  |         |          |     |        |       |        |         |      |         |   Y    |      |    Y     |     Y     |       Y       |         |   Y    |
|  boolean   |    Y    |    Y     |  Y  |   Y    |   Y   |   Y    |    Y    |      |         |   Y    |      |          |           |               |    Y    |        |

## Known Issues

### Thread Leak in v3.9.0 ~ v3.10.4

Versions v3.9.0 through v3.10.4 have a thread leak bug. The internal thread pool used for
multi-threaded result fetching (`InstanceDataIterator`) is not properly shut down in the
following scenarios:

1. **Reusing a `Statement` to execute multiple queries** — the most common case in connection pool
   scenarios. Each new query execution leaks the previous thread pool.
2. **Accessing a `ResultSet` in scrollable mode** — the thread pool is abandoned when converting
   to `OdpsScrollResultSet`.

Each leaked query accumulates `fetchResultThreadNum` threads (default:
`min(fetchResultPreloadSplitNum, availableProcessors * 2)`). In long-running applications, this
causes continuous thread count growth, eventually leading to resource exhaustion.

**Recommendation:** Upgrade to v3.10.5 or later. If upgrading is not immediately possible, ensure
that each `Statement` object is only used once (create a new `Statement` for each query) as a
temporary workaround.

## MaxCompute Service Compatibility and Recommended JDBC version

Since Sprint27, MaxCompute tunnel service supported a feature named instance tunnel that allowing
client read query result set through tunnel endpoint, to release client from creating temporary
table. And this JDBC driver began adopt using instance tunnel since version 2.0.

However, for users using MaxCompute deploy that is earlier than Sprint27 (especially Private Cloud
cases), please stick to the latest version before 2.0.

|       MaxCompute       |  JDBC  |
|:----------------------:|:------:|
|     Public Service     | latest |
| Non PRC Public Service | latest |
|      <= Sprint27       | 1.9.2  |

## License

licensed under the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0.html)

### Reproducible CI and live acceptance

`mvn -B -ntp clean package -Pemulator-ci` runs the offline contract suite. Service
integration tests are tagged `live-service` and remain enabled in the default
`mvn test` run. The cloud CI additionally runs `scripts/jdbc-core-smoke.sh` and
`scripts/jdbc-emulator-smoke.sh` against the **shaded candidate jar** and a pinned
MaxCompute Emulator source revision. It uploads the candidate checksum, emulator
source/image identity, capabilities and test reports.

The emulator uses synthetic credentials and needs no cloud secrets. Its SQLRT
coverage is separate from MaxQA v2 service capacity/fallback. For the latter, set
`MAXCOMPUTE_MAXQA_QUOTA` to a healthy quota; add `-Dmaxqa.required=true` when this is
a required acceptance gate. Missing optional quota configuration is reported as a
skipped test, never a successful no-op. Three-tier tests discover the project's
schema capability before running.

Before publication, `core-tests.yml` requires a successful authenticated
`jdbc-packaged-live-core` status on the exact release commit, reported by the
release operator after running the packaged candidate against MaxCompute. Default
cloud CI and pull requests do not request cloud credentials. Emulator success and
live SQL acceptance are independent gates.
