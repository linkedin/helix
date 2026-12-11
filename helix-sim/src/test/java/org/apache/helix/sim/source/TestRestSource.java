package org.apache.helix.sim.source;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import com.sun.net.httpserver.HttpServer;
import org.apache.helix.model.ExternalView;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Manifest;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.sim.util.Json;
import org.testng.Assert;
import org.testng.annotations.Test;

/** Serves a generated cluster through the helix-rest read endpoints and copies it back. */
public class TestRestSource {

  /** @return path (with "?query" when it has one) to the JSON body helix-rest would serve */
  private static Map<String, Object> routes(ClusterState source) {
    String cluster = source.getClusterName();
    Map<String, Object> routes = new LinkedHashMap<>();
    String root = "/admin/v2/clusters/" + cluster;
    routes.put(root + "/configs", source.get(ClusterState.clusterConfigPath(cluster)));
    Map<String, Object> models = new LinkedHashMap<>();
    models.put("id", cluster);
    models.put("stateModelDefinitions", new ArrayList<>(source.getStateModelDefs().keySet()));
    routes.put(root + "/statemodeldefs", models);
    source.getStateModelDefs().forEach((name, model) -> routes.put(root + "/statemodeldefs/" + name, model.getRecord()));
    Map<String, Object> instances = new LinkedHashMap<>();
    instances.put("id", cluster);
    instances.put("instances", new ArrayList<>(source.getInstanceConfigs().keySet()));
    instances.put("online", new ArrayList<>(source.getLiveInstances().keySet()));
    routes.put(root + "/instances", instances);
    source.getInstanceConfigs().forEach((name, config) -> {
      routes.put(root + "/instances/" + name + "/configs", config.getRecord());
      routes.put(root + "/instances/" + name + "/history", source.get(ClusterState.historyPath(name)));
    });
    Map<String, Object> resources = new LinkedHashMap<>();
    resources.put("id", cluster);
    resources.put("idealStates", new ArrayList<>(source.getIdealStates().keySet()));
    resources.put("externalViews", new ArrayList<>(source.getIdealStates().keySet()));
    routes.put(root + "/resources", resources);
    Map<String, Map<String, Map<String, String>>> served = source.getServedLayout();
    source.getIdealStates().forEach((name, idealState) -> {
      routes.put(root + "/resources/" + name + "/idealState", idealState.getRecord());
      routes.put(root + "/resources/" + name + "/configs", source.get(ClusterState.resourceConfigPath(name)));
      ExternalView view = new ExternalView(name);
      served.get(name).forEach(view::setStateMap);
      routes.put(root + "/resources/" + name + "/externalView", view.getRecord());
    });
    Map<String, String> controller = new LinkedHashMap<>();
    controller.put("controller", "controller-1");
    controller.put("HELIX_VERSION", "9.9.9");
    routes.put(root + "/controller", controller);
    return routes;
  }

  private static Map<String, String> stat(int version, int children) {
    Map<String, String> stat = new LinkedHashMap<>();
    stat.put("version", String.valueOf(version));
    stat.put("numChildren", String.valueOf(children));
    return stat;
  }

  /**
   * Serves the routes; a route's value can also be a function of the request count, for answers that
   * change while the copy runs. Copies the cluster and returns the copy; records each request with its
   * X-Test header.
   */
  @SuppressWarnings("unchecked")
  private static ClusterState copy(String cluster, Map<String, Object> routes, List<String> requests)
      throws Exception {
    AtomicInteger count = new AtomicInteger();
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      String path = java.net.URLDecoder.decode(exchange.getRequestURI().getRawPath(), "UTF-8");
      String query = exchange.getRequestURI().getRawQuery();
      synchronized (requests) {
        requests.add(path + " " + exchange.getRequestHeaders().getFirst("X-Test"));
      }
      Object body = routes.get(query == null ? path : path + "?" + query);
      if (body instanceof Function) {
        body = ((Function<Integer, Object>) body).apply(count.incrementAndGet());
      }
      byte[] bytes = body == null ? "{}".getBytes(StandardCharsets.UTF_8)
          : Json.compact(body).getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(body == null ? 404 : 200, bytes.length);
      try (OutputStream out = exchange.getResponseBody()) {
        out.write(bytes);
      }
    });
    server.start();
    try {
      Map<String, String> headers = new LinkedHashMap<>();
      headers.put("X-Test", "yes");
      String base = "http://127.0.0.1:" + server.getAddress().getPort() + "/admin/v2";
      return new RestSource(base, headers, 4, null).copy(cluster, false);
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testCopy() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_REST", 9, 2, 12, true));
    List<String> requests = new ArrayList<>();
    ClusterState copy = copy(source.getClusterName(), routes(source), requests);
    Assert.assertEquals(copy.getIdealStates(), source.getIdealStates());
    Assert.assertEquals(copy.getInstanceConfigs().keySet(), source.getInstanceConfigs().keySet());
    Assert.assertEquals(copy.getLiveInstances().keySet(), source.getLiveInstances().keySet());
    Assert.assertEquals(copy.getServedLayout(), source.getServedLayout());
    Assert.assertNull(copy.getBaseline());
    Manifest manifest = copy.getManifest();
    Assert.assertEquals(manifest.controllerHelixVersion, "9.9.9");
    Assert.assertTrue(manifest.fidelity.contains(Manifest.NO_ASSIGNMENT_METADATA));
    // Without the maintenance or ZooKeeper endpoints the copy cannot tell, and says so.
    Assert.assertTrue(manifest.fidelity.contains(Manifest.MAINTENANCE_UNKNOWN), manifest.fidelity.toString());
    Assert.assertTrue(manifest.fidelity.contains(Manifest.PENDING_MESSAGES_UNKNOWN), manifest.fidelity.toString());
    Assert.assertTrue(manifest.fidelity.contains(Manifest.CHANGE_CHECK_UNAVAILABLE), manifest.fidelity.toString());
    Assert.assertNull(copy.get(StateOps.MAINTENANCE_PATH));
    synchronized (requests) {
      Assert.assertTrue(requests.stream().allMatch(r -> r.endsWith(" yes")), requests.toString());
    }
  }

  @Test
  public void testMaintenanceMessagesAndChangesDuringTheCopy() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_REST_LIVE", 9, 2, 12, true));
    String cluster = source.getClusterName();
    Map<String, Object> routes = routes(source);
    String root = "/admin/v2/clusters/" + cluster;
    routes.put(root + "/maintenance", Collections.singletonMap("maintenance", true));
    Map<String, String> signal = new LinkedHashMap<>();
    signal.put("REASON", "host upgrade");
    signal.put("TRIGGERED_BY", "USER");
    signal.put("clusterName", cluster);
    routes.put(root + "/controller/maintenanceSignal", signal);
    String zk = "/admin/v2/zookeeper/" + cluster;
    routes.put(zk + "/CONFIGS/CLUSTER/" + cluster + "?command=getStat", stat(4, 0));
    List<String> instances = new ArrayList<>(source.getInstanceConfigs().keySet());
    instances.forEach(i -> routes.put(zk + "/INSTANCES/" + i + "/MESSAGES?command=getStat",
        stat(0, i.equals(instances.get(0)) ? 3 : 0)));
    List<String> resources = new ArrayList<>(source.getIdealStates().keySet());
    resources.forEach(r -> routes.put(zk + "/EXTERNALVIEW/" + r + "?command=getStat", stat(7, 0)));
    // One view moves on between the copy reading it and the end of the copy.
    AtomicInteger reads = new AtomicInteger();
    routes.put(zk + "/EXTERNALVIEW/" + resources.get(0) + "?command=getStat",
        (Function<Integer, Object>) n -> stat(7 + reads.getAndIncrement(), 0));

    ClusterState copy = copy(cluster, routes, new ArrayList<>());
    Manifest manifest = copy.getManifest();
    Assert.assertEquals(copy.get(StateOps.MAINTENANCE_PATH).getSimpleField("REASON"), "host upgrade");
    Assert.assertNull(copy.get(StateOps.MAINTENANCE_PATH).getSimpleField("clusterName"));
    Assert.assertTrue(manifest.fidelity.contains(Manifest.PENDING_MESSAGES), manifest.fidelity.toString());
    Assert.assertTrue(manifest.fidelity.contains(Manifest.CHANGED_DURING_COPY), manifest.fidelity.toString());
    Assert.assertFalse(manifest.fidelity.contains(Manifest.MAINTENANCE_UNKNOWN), manifest.fidelity.toString());
    String notes = String.join(" | ", manifest.notes);
    Assert.assertTrue(notes.contains("3 message(s) were pending on 1 instance(s)"), notes);
    Assert.assertTrue(notes.contains("1 of " + resources.size() + " external views"), notes);
    Assert.assertTrue(notes.contains("In maintenance mode at capture (host upgrade)"), notes);
  }

  @Test
  public void testEveryConfigReadAndRestartsAreChecked() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_REST_CHECK", 9, 2, 12, true));
    String cluster = source.getClusterName();
    Map<String, Object> routes = routes(source);
    String root = "/admin/v2/clusters/" + cluster;
    String zk = "/admin/v2/zookeeper/" + cluster;
    // The cluster config changes after the copy read it: its version is read before the config itself.
    java.util.concurrent.atomic.AtomicBoolean configServed = new java.util.concurrent.atomic.AtomicBoolean();
    Object config = routes.get(root + "/configs");
    routes.put(root + "/configs", (Function<Integer, Object>) n -> {
      configServed.set(true);
      return config;
    });
    routes.put(zk + "/CONFIGS/CLUSTER/" + cluster + "?command=getStat",
        (Function<Integer, Object>) n -> stat(configServed.get() ? 5 : 4, 0));
    List<String> instances = new ArrayList<>(source.getInstanceConfigs().keySet());
    List<String> resources = new ArrayList<>(source.getIdealStates().keySet());
    instances.forEach(i -> routes.put(zk + "/CONFIGS/PARTICIPANT/" + i + "?command=getStat", stat(3, 0)));
    resources.forEach(r -> {
      routes.put(zk + "/IDEALSTATES/" + r + "?command=getStat", stat(3, 0));
      routes.put(zk + "/CONFIGS/RESOURCE/" + r + "?command=getStat", stat(3, 0));
      routes.put(zk + "/EXTERNALVIEW/" + r + "?command=getStat", stat(3, 0));
    });
    AtomicInteger instanceReads = new AtomicInteger();
    routes.put(zk + "/CONFIGS/PARTICIPANT/" + instances.get(0) + "?command=getStat",
        (Function<Integer, Object>) n -> stat(3 + instanceReads.getAndIncrement(), 0));
    AtomicInteger idealStateReads = new AtomicInteger();
    routes.put(zk + "/IDEALSTATES/" + resources.get(1) + "?command=getStat",
        (Function<Integer, Object>) n -> stat(3 + idealStateReads.getAndIncrement(), 0));
    // A participant restarts during the copy: the same live instances, a new session (two child changes).
    AtomicInteger liveReads = new AtomicInteger();
    routes.put(zk + "/LIVEINSTANCES?command=getStat", (Function<Integer, Object>) n -> {
      Map<String, String> stat = stat(0, instances.size());
      stat.put("cversion", String.valueOf(liveReads.getAndIncrement() == 0 ? 10 : 12));
      return stat;
    });

    Manifest manifest = copy(cluster, routes, new ArrayList<>()).getManifest();
    Assert.assertTrue(manifest.fidelity.contains(Manifest.CHANGED_DURING_COPY), manifest.fidelity.toString());
    Assert.assertFalse(manifest.fidelity.contains(Manifest.CHANGE_CHECK_UNAVAILABLE), manifest.fidelity.toString());
    String notes = String.join(" | ", manifest.notes);
    Assert.assertTrue(notes.contains("Changed while the copy ran: the cluster config, 1 of " + instances.size()
        + " instance configs, 1 of " + resources.size() + " ideal states, the live instances (joined, left or "
        + "restarted)."), notes);
  }
}
