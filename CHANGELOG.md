# Changelog

## [Unreleased]

## [3.10.21] - 2026-12-07

- Upgrade the Java SDK to `0.62.1-public`. Call context is sent as `odps-call-context` on MaxCompute REST and Tunnel data requests. Receivers using the old header should read the new name.

## [3.10.20] - 2026-12-03

- Add per-connection User-Agent suffix, call context, and trace headers through JDBC URL parameters or connection properties.
- Upgrade the Java SDK to `0.62.0-public` for request metadata support.
- Include the SLF4J API, but no logging provider, in the standalone GitHub release JAR. Maven Central continues to resolve the API transitively.

## [3.10.19] - 2026-11-27

### Security

- Update bundled Jackson to 2.21.9, Netty to 4.1.138.Final, Zstandard JNI to 1.6.0-1, LZ4 to 1.12.1, Guava to 33.8.0-jre, and Snappy to 1.1.10.12.
- Replace test-scope Logback with the Java 8-compatible SLF4J JUL provider.

### Fixes

- Apply the configured Tunnel connect and read timeouts to table uploads and transactional Upsert sessions.
- Report JDBC SQLState and MaxCompute vendor error codes when the underlying failure identifies them.
- Close prepared statements after upload commit failures and prevent connection cleanup from attempting the same commit again.
- Resolve the SLF4J API transitively for Maven consumers using transactional Upsert and Arrow. Manual classpaths need to include the API for those operations.

## [3.10.18] - 2026-10-29

- Apply the connection Tunnel endpoint to every client created from the connection, including transactional table Upsert sessions. Keep Upsert transport on the Tunnel endpoint's HTTP/HTTPS protocol and release its resources after commit.
- Ignore blank Tunnel endpoint properties so they cannot mask a URL endpoint. Reject invalid endpoint URLs and configurations that would silently discard an explicit endpoint because `odps_config` is exclusive. Log the effective connection endpoint at startup.

## [3.10.17] - 2026-10-29

- Honor `tunnelEndpoint` when downloading offline query results in parallel, including queries with `autoSelectLimit` enabled. An explicitly configured endpoint now bypasses automatic Tunnel routing for synchronous and asynchronous statements and prepared statements.
- Reuse an existing asynchronous result download instead of creating another session on repeated `getResultSet()` calls or discarding a result already prepared by `executeQuery()`.

## [3.10.16] - 2026-10-20

- Add `enableTypedResult` / `enable_typed_result` to control schema-based MaxQA direct CSV results. The default remains true; false returns string values and STRING metadata on that path. Tunnel results are unchanged, including automatic Tunnel fallback for truncated direct results. Untyped direct CSV returns the null marker as text. Invalid boolean values fail connection configuration.

## 3.10.15 - 2026-10-19

### Fixes

- Update bundled Jackson to 2.21.7, LZ4 to 1.11.4 and Zstandard to 1.5.7-17; keep Netty pinned to 4.1.137.Final before shading.
- Return `SQLException` consistently when a connection cannot be established, preserving the original cause and MaxQA routing diagnostics.
- Correct statement, prepared-statement and result resource cleanup, cancellation and closed-object contracts. Validate prepared parameter bindings before uploading rows.
- Correct catalog/schema identity, column precision/scale and metadata filtering, including three-tier schema resolution.
- Honor the configured Tunnel endpoint for ordinary table uploads.
- Prevent stack exhaustion in the PreparedStatement string-literal check and wide batch/partition syntax checks; preserve existing acceptance decisions.

### Compatibility and validation

- Java 8 remains the minimum runtime; the SDK stays at `0.58.1-public`. The default ARRAY mapping remains `legacy_array_get_object=true`; applications can opt into `java.sql.Array` with `legacy_array_get_object=false`.
- Run cloud CI against a fixed MaxCompute Emulator revision, covering packaged-driver SQL, typed parameters, Tunnel transfers, complex types and all fifteen namespace/scroll contracts. Require the JDK 8/11/17/21 consumer matrix and exact-commit live core SQL acceptance before publication.
- Make the live MaxQA v2 quota explicit through `MAXCOMPUTE_MAXQA_QUOTA`; `-Dmaxqa.required=true` rejects missing quota configuration. Emulator acceptance does not establish cloud IAM, distributed scheduling or MaxQA v2 service capacity.
- Add packaged-driver performance regression checks for long SQL, concurrent submissions and a 256 MiB heap, including detection of accidental full ANTLR parsing on the default path.

## 3.10.14 - 2026-09-22

- Add opt-in JDBC ARRAY mapping with `legacy_array_get_object=false`; preserve the default raw List behavior.
- Honor explicit `java.sql.Array` and `List` requests in typed `getObject()` accessors.
- Preserve MaxQA routing failure details when fallback SQL execution fails.
- See [release notes](RELEASE_NOTES_3.10.14.md) for configuration and compatibility.

## 3.10.13 - 2026-09-08

- Update shaded Netty to 4.1.137.Final and LZ4 to 1.11.2.
- Align Kotlin runtime modules to 1.8.21; update test-only Logback to 1.3.16.
- Add offline dependency compatibility tests and a scoped CVE applicability report.
- Packaging: rebuild relocated dependencies inside the JDBC JAR; applications cannot replace these copies through ordinary Maven exclusions.
- Keep protobuf 3.25.5. This release does not claim that all dependency CVEs are unexploitable; remaining legacy/test constraints are documented in docs/security/dependency-cve-assessment-2026-09-08.md.


## [3.10.10] - 2026-07-01
### Dependency Updates
- **SDK Upgrade**: Upgraded `odps-sdk-core` from `0.57.3-public` to `0.58.1-public`
  - Includes shared Jackson (`2.21.4`) and Netty (`4.1.135.Final`) security upgrades
  - Adds support for `VECTOR<FLOAT,N>` angle-bracket type syntax returned by runtime
- **Netty BOM Upgrade**: Upgraded `io.netty:netty-bom` from `4.1.133.Final` to `4.1.135.Final` to align with SDK and address known Netty CVEs

---

## [3.10.5] - 2026-04-08
### Bug Fixes
- **Fix thread leak in OdpsStatement when reusing Statement or creating ScrollResultSet**
  Fixed a critical thread leak where `InstanceDataIterator`'s internal `ExecutorService` was not
  properly shut down, causing threads to accumulate indefinitely.

  **Root Cause:** When a `Statement` was reused to execute another query (`beforeExecute()`), or
  when the result set was converted to `OdpsScrollResultSet` (`getResultSet()`), the previous
  `odpsResultSet` was set to `null` without calling `close()`, leaving its thread pool running forever.

  **Impact:** Each leaked query accumulated `threadNum` threads (default: `min(preloadSplitNum,
  availableProcessors * 2)`). In long-running applications or connection pool scenarios where
  `Statement` objects are reused, this caused continuous growth in thread count, eventually leading
  to resource exhaustion.

  **Affected versions:** v3.9.0 ~ v3.10.4. Users of these versions are **strongly recommended** to
  upgrade. The issue is triggered when:
  1. A `Statement` object is reused to execute multiple queries (most common in connection pool scenarios)
  2. A `ResultSet` is accessed in scrollable mode (`OdpsScrollResultSet`)

  **Fix:** Extracted `closeOdpsResultSet()` method to ensure the underlying `InstanceDataIterator`
  is always properly closed (and its thread pool shut down) before the reference is released.

---

## [3.10.3] - 2026-03-25
### Bug Fixes
- **Data Iterator Concurrency & Resource Management**
  Fixed concurrency safety issues and resource release problems in `InstanceDataIterator`:
  - Added `AtomicBoolean` to control close state and prevent concurrent access
  - Integrated `OdpsLogger` for error and warning logging
  - Removed `synchronized` keyword from `submitNextSplit` method to improve concurrent performance
  - Implemented graceful thread pool shutdown and queue cleanup in `close` method
  - Fixed resource leak issues in `ResultSet` constructor
  - Ensured proper `ResultSet` closure after `Statement` execution

---

## [3.10.2] - 2025-11-12
### Bug Fixes
- **Catalog and Schema Query Logic**
  Fixed directory and schema query logic to correctly handle namespace mode and three-tier model scenarios in `OdpsDatabaseMetaData`.
- **Catalog and Schema Get/Set Methods**
  Corrected the retrieval and setting methods for Catalog and Schema operations in `OdpsConnection` and related classes.
- **Connection Namespace Mode Property Key**
  Updated the property key for namespace mode configuration from incorrect value to proper connection settings.

---

## [3.10.1] - 2025-09-01
### Improvements
- **Dependency Shading Optimization**
  Excluded `netty-arrow` from shading exclusion list to prevent Arrow-Netty compatibility issues.

---

## [3.10.0] - 2025-08-21
### New Features
- **ARRAY Type Support**
  Full support for MaxCompute ARRAY type with new `OdpsArray` class implementing `java.sql.Array` interface:
  - Implemented `getBaseTypeName()`, `getBaseType()`, `getArray()` methods
  - Support for array data transformation and type conversion
  - Compatible with JDBC standard array operations
  
- **MaxQA v2 Integration**
  Integrated MaxQA v2 connection support with comprehensive improvements:
  - Added `MaxQAConnInfo` class for dedicated MaxQA connection information handling
  - Removed dynamic quota switching via SET clause in favor of explicit connection configuration
  - Optimized WLM quota fetching mechanism to avoid unnecessary project property access
  - Updated SDK version to `0.57.x` for MaxQA v2 compatibility

### Changes
- **Dependency Relocation**
  Comprehensive dependency relocation to prevent classpath conflicts:
  - All third-party dependencies shaded under `com.aliyun.odps.jdbc.shaded.*` namespace
  - Includes ANTLR, Netty, Jackson, Guava, Commons, Arrow, Protobuf, and other libraries
  - Excluded SLF4J from shading to maintain logging compatibility
  
- **Testing Framework Migration**
  Migrated from JUnit 4 to JUnit 5:
  - Updated test annotations and assertions to modern JUnit Jupiter API
  - Improved test organization and preparation code with timezone settings
  
- **SDK Version Update**
  Upgraded `odps-sdk` to version `0.57.0-public`

---

## [3.9.4] - 2025-07-31
### New Features
- **OffsetDateTime Support**
  `PreparedStatement` now supports `OffsetDateTime` type when setting `Timestamp` parameters.
- **Logview Configuration Fix**
  Fixed issue where `logviewHost` setting was not being applied correctly.

---

## [3.9.3] - 2025-06-04
### New Features
- **Enhanced Interactive Mode**
  The `interactMode` parameter has been converted from Boolean to Enum type with optional values: `Offline`, `MCQA`, and `MaxQA`, providing more granular control over execution modes.

### Bug Fixes
- **Settings Parser Semicolon Handling**
  Fixed SettingsParser to always terminate with a semicolon for proper SQL statement parsing.

---

## [3.9.2] - 2025-05-08
### New Features
- **SQL Validation Skip Parameter**
  Added new parameter `skipCheckIfSelect` to bypass SELECT statement validation when needed.

### Bug Fixes
- **SQL Hints with Timezone**
  Fixed issue where SQL hints were incorrectly set when specifying timezone configurations.
- **Tunnel Error Workaround**
  Implemented workaround for Tunnel errors when using `InstanceDataIterator`.

---

## [3.9.1] - 2025-04-22
### New Features
- **WLM Quota Configuration**
  Added support for setting `odps.task.wlm.quota` parameter for workload management quota configuration.
- **Multi-thread Download Support**
  Enabled multi-threaded download capability for improved data retrieval performance.

---

## [3.9.0] - 2024-12-02
### New Features
- **Timezone-Aware Time Types**
  Enhanced time type handling to support specified timezones. Improved getter methods for better compatibility across different timezone configurations.
- **ZonedDateTime Conversion**
  Properly handled `ZonedDateTime` to `Timestamp` conversion for accurate temporal data representation.
- **Default Timezone and Null Value Parsing**
  Added support for default timezone values and improved null value parsing in JDBC operations.

### Bug Fixes
- **Three-Tier Model Settings Configuration**
  Fixed settings configuration for three-tier model (project.schema.table) scenarios in `OdpsConnection`.

---

## [3.8.5] - 2025-03-18
### Improvements
- **Dependency Update**
  Upgraded `odps-sdk` to version `0.51.11-public`. The new SDK version refactors the `MCQA 2.0 ResultDescriptor` entity to ensure compatibility with MCQA 2.0. Users of MCQA 2.0 are **strongly recommended** to upgrade to this version. For details, refer to the [SDK Changelog](https://github.com/aliyun/aliyun-odps-java-sdk/releases/tag/v0.51.11-public).
---

## [3.8.3] - 2025-02-11
### Enhancements
- **SQL Settings Extraction**
  Replaced regular expressions with a state machine for SQL settings parsing, improving accuracy and resolving issues where JDBC-side SQL rewriting caused execution failures.
- **Dependency Update**
  Upgraded `odps-sdk` to version `0.51.6-public`.
---

## [3.8.2] - 2025-01-15
### Features
- **Execution Mode**
  Added `getExecuteMode` method in `OdpsStatement` to retrieve the current execution mode (`INTERACTIVE`, `INTERACTIVE_V2`, or `OFFLINE`).
- **Dependency Update**
  Upgraded `odps-sdk` to version `0.51.5-public`.
---

## [3.8.1] - 2024-11-27
### Features
- **Logview** Added support for Logview V2, details see [November 14, 2024 (UTC+8): Notice on the security upgrade for MaxCompute LogView](https://www.alibabacloud.com/help/en/maxcompute/product-overview/2024-service-notices). specifies the version through the url param `logviewVersion`.
  method.

----
## [3.8.0] - 2024-10-09
**Welcome to the MCQA 2.0 Era!**
### New Features
- Support for submitting MCQA 2.0 jobs. Enable MCQA 2.0 mode by setting `quotaName` to interactive quota and turning on `interactiveMode=true`.
- New parameter `useInstanceTunnel`, which specifies whether to use Tunnel to retrieve data. The default value is true, consistent with previous behavior.
  If `instanceTunnel` is turned off, the system will use RESTful API to retrieve data under this mode:
    - Execution speed will be faster.
    - Only 10,000 results can be returned; if this limit is exceeded, the data will be truncated.
    - Return values are of String type, suitable only for display-type jobs.
- New executable class `JdbcRunner`, which allows executing JDBC tasks via a connection string and SQL file. The usage is as follows:
```bash
 java -cp odps-jdbc-version-jar-with-dependencies.jar com.aliyun.odps.jdbc.JdbcRunner <jdbc_url> <sql_file>
```
- Added some debug settings that modify the current `Connection` configuration (effectively re-acquiring the Connection to replace the current one).
    - `set tunnelEndpoint = xxx;` modifies the tunnelEndpoint parameter of the current Connection.
    - `set useTunnel = true/false;` modifies the useInstanceTunnel parameter of the current Connection.
    - `set interactiveMode = true/false;` modifies the interactiveMode parameter of the current Connection.
### Changes
- Removed handling of `#` comment in the `removeComment` method: it no longer removes comments after the `#`. This change resolves many issues where valid SQL statements were incorrect due to the removal of `#`.
- Updated odps-sdk version to [0.50.0-public](https://github.com/aliyun/aliyun-odps-java-sdk/blob/release/0.50.x/CHANGELOG.md#0500-public---2024-10-09).

## [3.7.0] - 2024-08-29
**Compatibility with Metabase!**  
[Learn how to connect MaxCompute to Metabase](https://help.aliyun.com/zh/maxcompute/user-guide/connect-metabase-to-maxcompute)
### Important Changes
- **Optimized the `DatabaseMetadata.getColumns` Logic**: Enhanced compatibility for three-tier and two-tier model users as follows:
    - **Three-tier model (project.schema.table)**:
        - Ignores the passed `catalog`, using the project name from the JDBC connection, along with the `schemaPattern` and `tableNamePattern` parameters to compose the table reference.
    - **Two-tier model (project.table)**:
        - Ignores the `schemaPattern`, treating the `catalog` as the project name, and combines it with the `tableNamePattern` parameter to form the table reference.
  ```text
  Three-tier model: catalog.schemaPattern.tableNamePattern -> project.schemaPattern.tableNamePattern
  Two-tier model: schemaPattern.tableNamePattern -> catalog.tableNamePattern
  ```
### Changes
- **Enhanced SQLException Messages**: The exception message now includes the correct ErrorMessage.
- **Updated odps-sdk Version**: Updated to [0.48.8-public](https://github.com/aliyun/aliyun-odps-java-sdk/blob/release/0.50.x/CHANGELOG.md#0488-public---2024-08-12).

## [3.6.0] - 2024-08-07
**Say No to SQLFeatureNotSupportedException!**
### New Features
- **LocalDate Support**: `PrepareStatement.setObject` now supports LocalDate type for MaxCompute DATE type.
- **SQL Injection Check**: New parameter `skipSqlInjectCheck` allows skipping the SQL injection check, applicable when setting String type fields.
- **TIMESTAMP_NTZ Support**: `DatabaseMetadata` now also supports MaxCompute `TIMESTAMP_NTZ` type fields.
- **Extended `PrepareStatement` Methods**:
    - Implemented `setObject(int, Object, int)`, `setObject(int, Object, int, int)`, `setObject(int, Object, SQLType)`, and `setObject(int, Object, SQLType, int)` methods, which will no longer throw exceptions but will return results from `setObject(int, Object)`, ignoring additional fields.
- **Extended `ResultSet` Methods**:
    - Added `getObject(int, Map)` and `getObject(String, Map)` methods, which no longer throw exceptions but ignore the `map` and call `ResultSet.getObject(int)` to return results.
    - Added `getObject(int, Class<T>)` and `getObject(String, Class<T>)` methods, which first call `ResultSet.getObject(int)` before trying to convert the result to the specified type.
- **Optimized `Statement` Method**: The `createStatement(int, int, int)` method now no longer throws exceptions but ignores `resultSetHoldability`, returning the result of `Statement.createStatement(int, int)`.
### Changes
- **Enhanced `DatabaseMetadata.getColumns`**: The interface now returns `IS_AUTOINCREMENT` and `IS_GENERATEDCOLUMN` fields to comply with JDBC specifications.
- **Updated odps-sdk Version**: Updated to [0.48.7-public](https://github.com/aliyun/aliyun-odps-java-sdk/blob/release/0.50.x/CHANGELOG.md#0487-public---2024-08-07).
    - The new version applies key-path-end optimizations, improving efficiency during offline job execution, especially in complex queries.

## [3.5.8] - 2024-07-22
### New Features
- **Delta Table Write Support**: `PrepareStatement` now supports write operations on Delta Tables.
- **Skip SQL Rewrite**: New parameter `skipSqlRewrite`, with a default value of `true`, allows skipping SQL statement rewriting during comment removal. Enabling this parameter may cause settings submitted with the SQL to become ineffective.
### Changes
- **Optimized Comment Removal Logic**: The logic has been optimized to avoid throwing exceptions when processing very long queries. It fixes the issue of potentially removing SQL hints during comment removal.
- **SDK Update**: The odps-sdk has been updated to [0.48.6-public](https://github.com/aliyun/aliyun-odps-java-sdk/blob/release/0.50.x/CHANGELOG.md#0486-public---2024-07-17).
    - The new version reduces network overhead, slightly improving efficiency during offline job execution.

## [3.5.7] - 2024-04-29
### New Features
- **New Parameter `tunnelDownloadUseSingleReader`**: The default value is `false`. When this parameter is enabled, each ResultSet will use only a single Reader for data downloading. This change is suitable for scenarios that require reading large amounts of data at once, optimizing performance. The previous behavior was to open a new Reader each time `hasNext` is called, to prevent connection drops.

## [3.5.6] - 2023-10-27
### New Features
- Support for `insert into tablename (co1, co2) values(?, ?)` syntax.
- `DatabaseMetadata.getColumns` now adapts to situations using the three-tier model.
