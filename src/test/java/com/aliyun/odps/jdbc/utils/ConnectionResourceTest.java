/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 *
 */

package com.aliyun.odps.jdbc.utils;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import com.aliyun.odps.OdpsOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class ConnectionResourceTest {

  String odpsConfigFile =
      getClass().getClassLoader().getResource("odps_config.ini").getPath();

  @Test
  public void requestMetadataDecodesUrlValuesAsUtf8() {
    OdpsOptions options = Mockito.mock(OdpsOptions.class);
    ConnectionResource resource = new ConnectionResource(
        "jdbc:odps:http://example.com/api?project=test&mcUserAgentSuffix=my-app%2F1"
        + "&mcCallContext=%7B%22label%22%3A%22%E6%B5%8B%E8%AF%95%22%7D"
        + "&traceparent=00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        + "&tracestate=vendor%3Dvalue", null);

    resource.applyRequestMetadata(options);

    Mockito.verify(options).setUserAgentSuffix("my-app/1");
    Mockito.verify(options).setCallContextJson("{\"label\":\"\u6d4b\u8bd5\"}");
    Mockito.verify(options).setTraceContext(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "vendor=value");
  }

  @Test
  public void requestMetadataPropertiesOverrideUrlAndSelectTraceAsAGroup() {
    Properties properties = new Properties();
    properties.setProperty("mc_user_agent_suffix", "properties/1");
    properties.setProperty("mc_call_context", "");
    properties.setProperty("tracestate", "vendor=properties");
    OdpsOptions options = Mockito.mock(OdpsOptions.class);
    ConnectionResource resource = new ConnectionResource(
        "jdbc:odps:http://example.com/api?project=test&mcUserAgentSuffix=url"
        + "&mcCallContext=%7B%7D"
        + "&traceparent=00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        + "&tracestate=vendor%3Durl", properties);

    resource.applyRequestMetadata(options);

    Mockito.verify(options).setUserAgentSuffix("properties/1");
    Mockito.verify(options).setCallContextJson("");
    Mockito.verify(options).setTraceContext(null, "vendor=properties");
  }

  @Test
  public void omittedRequestMetadataClearsSdkDefaults() {
    OdpsOptions options = Mockito.mock(OdpsOptions.class);
    ConnectionResource resource = new ConnectionResource(
        "jdbc:odps:http://example.com/api?project=test", null);

    resource.applyRequestMetadata(options);

    Mockito.verify(options).setUserAgentSuffix(null);
    Mockito.verify(options).setCallContextJson(null);
    Mockito.verify(options).setTraceContext(null, null);
  }

  @Test
  public void connectionURLMinimumTest() {

    ConnectionResource cr = new ConnectionResource("jdbc:odps:haha?project=xixi", null);
    Assertions.assertEquals("haha", cr.getEndpoint());
    Assertions.assertEquals("xixi", cr.getProject());
    Assertions.assertEquals(null, cr.getAccessId());
    Assertions.assertEquals(null, cr.getAccessKey());
    Assertions.assertEquals(null, cr.getLogview());
    Assertions.assertEquals("UTF-8", cr.getCharset());
    Assertions.assertEquals("-1", cr.getConnectTimeout());
    Assertions.assertEquals("-1", cr.getReadTimeout());
  }

  @Test
  public void tunnelEndpointWithoutAutoSelectLimitPreservesOrdinaryQueryDefaults() {
    ConnectionResource resource = new ConnectionResource(
        "jdbc:odps:https://service.example.invalid/api?project=fixture"
        + "&settings={\"odps.sql.mapper.split.size\":\"64\"}"
        + "&tunnelEndpoint=https://tunnel.example.invalid", null);
    Assertions.assertEquals("https://tunnel.example.invalid", resource.getTunnelEndpoint());
    Assertions.assertEquals("64", resource.getSettings().get("odps.sql.mapper.split.size"));
    Assertions.assertEquals(Long.valueOf(-1), resource.getAutoSelectLimit());
    Assertions.assertTrue(resource.isEnableLimit());
    Assertions.assertEquals(com.aliyun.odps.sqa.ExecuteMode.OFFLINE, resource.isInteractiveMode());
  }

  @Test
  public void inheritedTunnelEndpointPropertyAndBlankAliasesRespectPrecedence() {
    Properties defaults = new Properties();
    defaults.setProperty("tunnel_endpoint", "  https://inherited.example.invalid  ");
    Properties properties = new Properties(defaults);
    String url = "jdbc:odps:https://service.example.invalid/api?project=fixture"
        + "&tunnelEndpoint=https://url.example.invalid";
    Assertions.assertEquals("https://inherited.example.invalid",
        new ConnectionResource(url, properties).getTunnelEndpoint());
    properties.setProperty("tunnel_endpoint", " ");
    properties.setProperty("tunnelEndpoint", "https://alias.example.invalid");
    Assertions.assertEquals("https://alias.example.invalid",
        new ConnectionResource(url, properties).getTunnelEndpoint());
    properties.setProperty("tunnelEndpoint", " ");
    Assertions.assertEquals("https://url.example.invalid",
        new ConnectionResource(url, properties).getTunnelEndpoint());
  }

  @Test
  public void connectionURLFullTest() {

    ConnectionResource
        cr =
        new ConnectionResource("jdbc:odps:haha?project=xixi&accessId=idid&accessKey=keykey&"
                               + "logview=loglog&charset=setset&lifecycle=5&loglevel=FATAL&readTimeout=20&connectTimeout=30", null);
    Assertions.assertEquals("haha", cr.getEndpoint());
    Assertions.assertEquals("xixi", cr.getProject());
    Assertions.assertEquals("idid", cr.getAccessId());
    Assertions.assertEquals("keykey", cr.getAccessKey());
    Assertions.assertEquals("loglog", cr.getLogview());
    Assertions.assertEquals("setset", cr.getCharset());
    Assertions.assertEquals("20", cr.getReadTimeout());
    Assertions.assertEquals("30", cr.getConnectTimeout());
  }

  @Test
  public void connectionInfoFullTest() {

    Properties info = new Properties();
    info.put("access_id", "idid");
    info.put("access_key", "keykey");
    info.put("logview_host", "loglog");
    info.put("charset", "setset");
    info.put("lifecycle", "5");
    info.put("log_level", "FATAL");
    info.put("settings", "{\"enable_limit\":\"True\"}");
    info.put("read_timeout", "20");

    ConnectionResource cr = new ConnectionResource("jdbc:odps:haha?project=xixi", info);

    Assertions.assertEquals("haha", cr.getEndpoint());
    Assertions.assertEquals("xixi", cr.getProject());
    Assertions.assertEquals("idid", cr.getAccessId());
    Assertions.assertEquals("keykey", cr.getAccessKey());
    Assertions.assertEquals("loglog", cr.getLogview());
    Assertions.assertEquals("setset", cr.getCharset());
    Assertions.assertEquals("20", cr.getReadTimeout());
  }

  @Test
  public void connectionInfoOverrideTest() {

    Properties info = new Properties();
    info.put("access_id", "id");
    info.put("access_key", "key");
    info.put("logview_host", "log");
    info.put("charset", "set");
    info.put("lifecycle", "100");
    info.put("log_level", "FATAL");
    info.put("connect_timeout", "300");

    ConnectionResource
        cr =
        new ConnectionResource("jdbc:odps:haha?project=xixi&accessId=idid&accessKey=keykey&"
                               + "logview=loglog&charset=setset&lifecycle=5&loglevel=INFO&readTimeout=20&connectTimeout=30", info);
    Assertions.assertEquals("haha", cr.getEndpoint());
    Assertions.assertEquals("xixi", cr.getProject());
    Assertions.assertEquals("id", cr.getAccessId());
    Assertions.assertEquals("key", cr.getAccessKey());
    Assertions.assertEquals("log", cr.getLogview());
    Assertions.assertEquals("set", cr.getCharset());
    Assertions.assertEquals("20", cr.getReadTimeout());
    Assertions.assertEquals("300", cr.getConnectTimeout());
  }

  @Test
  public void connectionURLWithOdpsConfig() {
    String url1 =
        "jdbc:odps:http://1.1.1.1:8100/api?project=p1&loglevel=debug&accessId=123&accessKey=234%3D"
        + "&tunnel_endpoint=http%3A%2F%2F1.1.1.1%3A8066&logConfFile=/Users/emerson/logback.xml"
        + "&odps_config=" + odpsConfigFile;

    ConnectionResource resource = new ConnectionResource(url1, null);
    Assertions.assertEquals("http://1.1.1.1:8100/api", resource.getEndpoint());
    Assertions.assertEquals("p2", resource.getProject());
    Assertions.assertEquals("345", resource.getAccessId());
    Assertions.assertEquals("456=", resource.getAccessKey());
    Assertions.assertEquals("UTF-8", resource.getCharset());
    Assertions.assertEquals("logback1.xml", resource.getLogConfFile());
    Assertions.assertEquals(null, resource.getLogview());
    Assertions.assertEquals("http://1.1.1.1:8066", resource.getTunnelEndpoint());

    Assertions.assertEquals(com.aliyun.odps.sqa.ExecuteMode.OFFLINE, resource.isInteractiveMode());
    Assertions.assertEquals("sn", resource.getInteractiveServiceName());
    Assertions.assertEquals("default1", resource.getMajorVersion());
    Map<String, Map<String, List<String>>> tables = resource.getTables();
    Assertions.assertEquals(2, tables.size());
    Assertions.assertTrue(tables.containsKey("project1"));
    Assertions.assertEquals(1, tables.get("project1").size());
    Assertions.assertTrue(tables.get("project1").get(null).contains("table1"));
    Assertions.assertTrue(tables.get("project1").get(null).contains("table2"));
    Assertions.assertTrue(tables.containsKey("project2"));
    Assertions.assertEquals(1, tables.get("project2").size());
    Assertions.assertTrue(tables.get("project2").get(null).contains("table1"));
    Assertions.assertTrue(tables.get("project2").get(null).contains("table2"));
    Assertions.assertTrue(tables.get("project2").get(null).contains("table3"));
    Assertions.assertEquals("21", resource.getReadTimeout());
  }

  @Test
  public void testLogConfigFile() throws IOException {
    String logConfigFile = getClass().getClassLoader().getResource("logback.xml").getPath();
    String url2 =
        "jdbc:odps:http://1.1.1.1:8100/api?project=p1&loglevel=debug&accessId=123" +
        "&accessKey=234%3D&logview_host=http://abc.com:8080" +
        "&tunnelEndpoint=http://1.1.1.1:8066&interactiveMode=true" +
        "&interactiveServiceName=sn&interactiveTimeout=11" +
        "&tableList=project1.table1,project1.table2,project2.table1,project2.table2,project2.table3"
        +
        "&majorVersion=default1&logConfFile="
        + logConfigFile;
    ConnectionResource resource = new ConnectionResource(url2, null);
    Assertions.assertEquals(com.aliyun.odps.sqa.ExecuteMode.INTERACTIVE, resource.isInteractiveMode());
    Assertions.assertEquals("http://1.1.1.1:8100/api", resource.getEndpoint());
    Assertions.assertEquals("p1", resource.getProject());
    Assertions.assertEquals("123", resource.getAccessId());
    Assertions.assertEquals("234=", resource.getAccessKey());
    Assertions.assertEquals(logConfigFile, resource.getLogConfFile());
    Assertions.assertEquals("UTF-8", resource.getCharset());
    Assertions.assertEquals(logConfigFile, resource.getLogConfFile());
    Assertions.assertEquals("http://abc.com:8080", resource.getLogview());
    Assertions.assertEquals("http://1.1.1.1:8066", resource.getTunnelEndpoint());
    // Map<String, List<String>> tables = resource.getTables();
    // Assert.assertEquals(2, tables.size());
    // Assert.assertTrue(tables.containsKey("project1"));
    // Assert.assertEquals(2, tables.get("project1").size());
    // Assert.assertTrue(tables.get("project1").contains("table1"));
    // Assert.assertTrue(tables.get("project1").contains("table2"));
    // Assert.assertTrue(tables.containsKey("project2"));
    // Assert.assertEquals(3, tables.get("project2").size());
    // Assert.assertTrue(tables.get("project2").contains("table1"));
    // Assert.assertTrue(tables.get("project2").contains("table2"));
    // Assert.assertTrue(tables.get("project2").contains("table3"));
    Properties info = new Properties();
    info.load(new FileInputStream(odpsConfigFile));
    resource = new ConnectionResource(url2, info);
    Assertions.assertEquals("http://1.1.1.1:8100/api", resource.getEndpoint());
    Assertions.assertEquals("p2", resource.getProject());
    Assertions.assertEquals("345", resource.getAccessId());
    Assertions.assertEquals("456=", resource.getAccessKey());
    Assertions.assertEquals("UTF-8", resource.getCharset());
    Assertions.assertEquals("logback1.xml", resource.getLogConfFile());
    Assertions.assertEquals("http://abc.com:8080", resource.getLogview());
    Assertions.assertEquals("http://1.1.1.1:8066", resource.getTunnelEndpoint());
    Assertions.assertEquals("sn", resource.getInteractiveServiceName());
    Assertions.assertEquals("default1", resource.getMajorVersion());
    // tables = resource.getTables();
    // Assert.assertEquals(2, tables.size());
    // Assert.assertTrue(tables.containsKey("project1"));
    // Assert.assertEquals(2, tables.get("project1").size());
    // Assert.assertTrue(tables.get("project1").contains("table1"));
    // Assert.assertTrue(tables.get("project1").contains("table2"));
    // Assert.assertTrue(tables.containsKey("project2"));
    // Assert.assertEquals(3, tables.get("project2").size());
    // Assert.assertTrue(tables.get("project2").contains("table1"));
    // Assert.assertTrue(tables.get("project2").contains("table2"));
    // Assert.assertTrue(tables.get("project2").contains("table3"));
  }

  @Test
  public void testTables() throws IOException {
    String url1 =
        "jdbc:odps:http://1.1.1.1:8100/api?project=p1&accessId=123&accessKey=234%3D"
        + "&logConfFile=/Users/emerson/logback.xml";
    String url2 = url1 + "&tableList=project1.table1,project1.table2,project2.table1,project2.table2,project2.table3";
    ConnectionResource resource = new ConnectionResource(url2, null);
    Map<String, Map<String, List<String>>> tables = resource.getTables();
    Assertions.assertTrue(tables.get("project1").get(null).contains("table1"));
    Assertions.assertEquals(2, tables.get("project1").get(null).size());

    String url3 = url1 + "&tableList=p1.s1.t1,p1.s1.t2,p2.s2.t1,p2.s2.t2,p2.s2.t3"
                  + "&odpsNamespaceSchema=true&schema=s1";
    resource = new ConnectionResource(url3, null);
    tables = resource.getTables();
    Assertions.assertTrue(tables.get("p1").get("s1").contains("t2"));
    Assertions.assertEquals(3, tables.get("p2").get("s2").size());

  }

  @Test
  public void testAcceptURL() {
    // Test valid URLs
    Assertions.assertTrue(ConnectionResource.acceptURL("jdbc:odps:http://example.com"));
    Assertions.assertTrue(ConnectionResource.acceptURL("jdbc:odps:https://example.com/api"));

    // Test invalid URLs
    Assertions.assertFalse(ConnectionResource.acceptURL("jdbc:mysql://example.com"));
    Assertions.assertFalse(ConnectionResource.acceptURL("http://example.com"));
    Assertions.assertFalse(ConnectionResource.acceptURL(null));
  }

  @Test
  public void testTimezoneAndAsyncSettings() {
    String url = "jdbc:odps:http://example.com?project=test&timezone=UTC&async=true";
    ConnectionResource resource = new ConnectionResource(url, null);

    Assertions.assertEquals("UTC", resource.getTimeZone());
    Assertions.assertTrue(resource.isAsync());
  }

  @Test
  public void testLogviewVersion() {
    String url = "jdbc:odps:http://example.com?project=test&logviewVersion=2";
    ConnectionResource resource = new ConnectionResource(url, null);

    Assertions.assertEquals(2, resource.getLogviewVersion());
  }

  /**
   * `tunnelConnectTimeout` / `tunnelReadTimeout` are documented as counts of SECONDS (README,
   * "Tunnel and Network Settings"), and the driver forwards whatever the user wrote straight into
   * the SDK tunnel configuration: OdpsConnection parses these exact strings with Integer.parseInt
   * and SQLExecutorImpl / OdpsStatement write them only when the value is >= 0.
   *
   * <p>The unit itself is measured, not asserted here: against a TEST-NET blackhole
   * (192.0.2.1) connect 1 / 3 / 6 returned in 1.09 / 3.09 / 6.09 s, against a silent loopback
   * listener read 1 / 2 / 4 returned in 1.09 / 2.09 / 4.09 s (JDK 8, SDK 0.58.1-public, one attempt),
   * and with both options left at -1 the tunnel configuration still reads 180 s / 300 s -- the SDK
   * defaults, not "no timeout".
   *
   * <p>What this pins is the value space between the URL / properties and that parse step: no
   * rescaling, the -1 sentinel survives, and 0 stays 0. A "unit fix" that multiplied or divided
   * here would fail this test instead of silently changing every application's timeouts.
   */
  @Test
  public void testTunnelTimeoutOptionsAreNotRescaled() {
    String urlWithTunnelTimeouts =
        "jdbc:odps:http://example.com/api?project=test&tunnelConnectTimeout=7&tunnelReadTimeout=30";

    ConnectionResource fromUrl = new ConnectionResource(urlWithTunnelTimeouts, null);
    Assertions.assertEquals("7", fromUrl.getTunnelConnectTimeout());
    Assertions.assertEquals("30", fromUrl.getTunnelReadTimeout());

    // Unset: the documented default -1, which the driver keeps out of the SDK configuration so
    // the SDK defaults (connect 180 s, read 300 s) apply.
    ConnectionResource unset = new ConnectionResource("jdbc:odps:http://example.com/api?project=test", null);
    Assertions.assertEquals("-1", unset.getTunnelConnectTimeout());
    Assertions.assertEquals("-1", unset.getTunnelReadTimeout());

    // 0 is a legal value and reaches the SDK as 0 -- it means "no SDK-imposed bound", not "-1".
    ConnectionResource zero =
        new ConnectionResource("jdbc:odps:http://example.com/api?project=test"
                               + "&tunnelConnectTimeout=0&tunnelReadTimeout=0", null);
    Assertions.assertEquals("0", zero.getTunnelConnectTimeout());
    Assertions.assertEquals("0", zero.getTunnelReadTimeout());

    // Property form carries the same numbers, and wins over the URL the way the other options do.
    Properties info = new Properties();
    info.put("tunnel_connect_timeout", "3");
    info.put("tunnel_read_timeout", "12");
    ConnectionResource fromInfo = new ConnectionResource(urlWithTunnelTimeouts, info);
    Assertions.assertEquals("3", fromInfo.getTunnelConnectTimeout());
    Assertions.assertEquals("12", fromInfo.getTunnelReadTimeout());
  }

  @Test
  public void testInvalidTableFormat() {
    String url = "jdbc:odps:http://example.com?project=test&tableList=invalidformat";

    Assertions.assertThrows(IllegalArgumentException.class, () -> {
      new ConnectionResource(url, null);
    });
  }
}
