package org.apache.helix.sim.engine.local;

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

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Layouts;
import org.apache.helix.sim.engine.EngineSettings;
import org.apache.helix.sim.engine.RoundResult;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.source.SpecSource;
import org.testng.Assert;
import org.testng.annotations.Test;

/** Runs a small cluster on embedded ZooKeeper with the real controller and participants. */
public class TestLocalClusterEngine {

  /** One hour of delay becomes ten seconds: long enough to settle inside it, short enough to wait out. */
  private static EngineSettings settings() throws Exception {
    EngineSettings settings = new EngineSettings();
    settings.settleQuietMillis = 1500;
    settings.roundTimeoutMillis = 120_000;
    settings.timeCompression = 360;
    return settings;
  }

  private static void assertServed(ClusterState state, String missing) {
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    Assert.assertEquals(served.size(), 2, served.keySet().toString());
    for (Map<String, Map<String, String>> partitions : served.values()) {
      Assert.assertEquals(partitions.size(), 8);
      for (Map<String, String> replicas : partitions.values()) {
        Assert.assertEquals(replicas.values().stream().filter("MASTER"::equals).count(), 1, replicas.toString());
        if (missing != null) {
          Assert.assertFalse(replicas.containsKey(missing));
        }
      }
    }
  }

  @Test
  public void testRoundsOnARealController() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_LOCAL", 6, 2, 8, true));
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(state, settings());
      assertServed(engine.state(), null);
      Assert.assertEquals(engine.participants().size(), 6);

      // A killed instance is replaced only after the (compressed) one-hour delay window.
      StateOps.kill(engine.state(), "node_0");
      RoundResult killed = engine.runRound(1);
      Assert.assertTrue(killed.settled, killed.notes.toString());
      // The start's own global pass is not counted in round 1, which only loses an instance.
      Assert.assertEquals((long) killed.passes.get("global"), 0L, killed.passes.toString());
      Assert.assertTrue(killed.failures.isEmpty(), killed.failures.toString());
      Assert.assertEquals(engine.participants().size(), 5);
      Assert.assertTrue(engine.state().getBestPossible().values().stream()
          .flatMap(p -> p.values().stream()).anyMatch(r -> r.containsKey("node_0")));
      engine.advanceClock(2 * 3600_000L);
      RoundResult after = engine.runRound(2);
      Assert.assertTrue(after.settled, after.notes.toString());
      Assert.assertFalse(engine.state().getBestPossible().values().stream()
          .flatMap(p -> p.values().stream()).anyMatch(r -> r.containsKey("node_0")));
      assertServed(engine.state(), "node_0");

      // An added instance gets its INSTANCES subtree, so its participant can join.
      org.apache.helix.sim.scenario.EventSpec add = new org.apache.helix.sim.scenario.EventSpec();
      add.kind = "addNode";
      add.args = TestClusters.map("count", 1, "like", "node_1");
      org.apache.helix.sim.scenario.Events.apply(add, new org.apache.helix.sim.scenario.Events.Context(engine, 1, "CU"));
      RoundResult added = engine.runRound(3);
      Assert.assertTrue(added.settled, added.notes.toString());
      Assert.assertEquals(engine.participants().size(), 6);
      Assert.assertNotNull(engine.state().get(ClusterState.liveInstancePath("added_000")));
    }
  }

  @Test
  public void testRebaseKeepsTheCapturedShareOfTheDelayWindow() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_REBASE", 3, 1, 3, true));
    long now = System.currentTimeMillis();
    long captured = now - 48 * 3600_000L;
    state.getManifest().capturedAtMillis = captured;
    String path = ClusterState.instanceConfigPath("node_0");
    for (long compression : new long[]{1, 2}) {
      ClusterState copy = state.copy();
      copy.get(path).setSimpleField("HELIX_ENABLED_TIMESTAMP", String.valueOf(captured - 600_000L));
      // A maintenance that ends after the capture keeps (compressed) the time it had left.
      copy.get(path).setSimpleField("INSTANCE_OPERATION_MAINTENANCE_UNTIL_MS", String.valueOf(captured + 600_000L));
      LocalCluster.rebaseTimestamps(copy, compression);
      long rebased = Long.parseLong(copy.get(path).getSimpleField("HELIX_ENABLED_TIMESTAMP"));
      long expected = System.currentTimeMillis() - 600_000L / compression;
      Assert.assertTrue(Math.abs(rebased - expected) < 5_000, "compression " + compression + ": " + (expected - rebased));
      long until = Long.parseLong(copy.get(path).getSimpleField("INSTANCE_OPERATION_MAINTENANCE_UNTIL_MS"));
      long expectedUntil = System.currentTimeMillis() + 600_000L / compression;
      Assert.assertTrue(Math.abs(until - expectedUntil) < 5_000,
          "compression " + compression + ": " + (expectedUntil - until));
    }
  }

  @Test
  public void testMaintenanceEnteredByTheControllerCanBeEnded() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_MAINT", 6, 1, 6, false));
    java.nio.file.Path work;
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(state, settings());
      work = engine.tempWork();
      Assert.assertTrue(Files.isDirectory(work), String.valueOf(work));
      org.apache.helix.model.MaintenanceSignal signal = new org.apache.helix.model.MaintenanceSignal("maintenance");
      signal.setReason("written by the controller");
      engine.cluster().write(StateOps.MAINTENANCE_PATH, signal.getRecord());
      engine.runRound(1);
      Assert.assertNotNull(engine.state().get(StateOps.MAINTENANCE_PATH));
      engine.state().remove(StateOps.MAINTENANCE_PATH);
      engine.runRound(2);
      Assert.assertNull(engine.cluster().read(StateOps.MAINTENANCE_PATH));
    }
    // The ZooKeeper data holds the cluster's configs: nothing stays behind in the temp directory.
    Assert.assertFalse(Files.exists(work), work + " was left behind");
  }

  @Test
  public void testAStartFailureCountsInRoundOne() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_START_FAILS", 6, 1, 6, false));
    // Far too little capacity: WAGED fails at the start, and nothing in round 1 makes the controller retry.
    org.apache.helix.model.ClusterConfig config = state.getClusterConfig();
    Map<String, Integer> tiny = new java.util.HashMap<>(config.getDefaultInstanceCapacityMap());
    tiny.replaceAll((key, value) -> 1);
    config.setDefaultInstanceCapacityMap(tiny);
    state.setClusterConfig(config);
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(state, settings());
      RoundResult round = engine.runRound(1);
      Assert.assertFalse(round.failures.isEmpty(), round.notes.toString());
      Assert.assertTrue(round.failureCategories.contains("CAPACITY_DEFICIT"), round.failures.toString());
      Assert.assertTrue(engine.runRound(2).failures.isEmpty(), "counted once");
    }
  }

  @Test
  public void testAStartFailureFixedInRoundOneIsNotCounted() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_START_FIXED", 6, 1, 6, false));
    org.apache.helix.model.ClusterConfig config = state.getClusterConfig();
    Map<String, Integer> capacity = new java.util.HashMap<>(config.getDefaultInstanceCapacityMap());
    Map<String, Integer> tiny = new java.util.HashMap<>(capacity);
    tiny.replaceAll((key, value) -> 1);
    config.setDefaultInstanceCapacityMap(tiny);
    state.setClusterConfig(config);
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(state, settings());
      // A round 1 event gives the capacity back: the controller's pass then succeeds, as in the dry run.
      org.apache.helix.model.ClusterConfig restored = engine.state().getClusterConfig();
      restored.setDefaultInstanceCapacityMap(capacity);
      engine.state().setClusterConfig(restored);
      RoundResult round = engine.runRound(1);
      Assert.assertTrue(round.failures.isEmpty(), round.failures.toString());
      Assert.assertTrue(round.notes.stream().anyMatch(n -> n.contains("followed by a clean pass")), round.notes.toString());
      // The controller logs when its baseline and partial passes start and end, which the rounds wait on.
      String log = new String(Files.readAllBytes(engine.cluster().controllerLog()), java.nio.charset.StandardCharsets.UTF_8);
      Assert.assertTrue(log.contains("Start calculating the new baseline."), "baseline pass markers are logged");
      Assert.assertTrue(log.contains("Start calculating the new best possible assignment."),
          "partial pass markers are logged");
      Assert.assertEquals(LocalClusterEngine.passesInFlight(log), 0);
    }
  }

  @Test
  public void testAgreesWithDryRunOnPlacement() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_AGREE", 6, 2, 8, false));
    Map<String, Map<String, Map<String, String>>> local;
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(source.copy(), settings());
      local = engine.state().getBestPossible();
    }
    EngineSettings restart = new EngineSettings();
    restart.firstRound = EngineSettings.FirstRound.RESTART;
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(source.copy(), restart);
      engine.runRound(1);
      Assert.assertEquals(local, engine.state().getBestPossible());
    }
  }

  /** Runs dry-run rounds until one moves nothing: the dry run's round is one controller pipeline. */
  private static Map<String, Map<String, Map<String, String>>> settle(DryRunEngine engine) throws Exception {
    for (int round = 0; round < 20; round++) {
      Map<String, Map<String, Map<String, String>>> before = Layouts.copy(engine.state().getServedLayout());
      engine.runRound(round);
      if (before.equals(engine.state().getServedLayout())) {
        return before;
      }
    }
    throw new AssertionError("the dry run did not settle");
  }

  @Test
  public void testAgreesWithDryRunForOtherRebalancers() throws Exception {
    // A kill, the delay window running out, and a revive: the real controller settles each step in one
    // round; the dry run gets to the same layouts pipeline by pipeline.
    ClusterState source = SpecSource.build(TestClusters.rebalancerSpec("TEST_AGREE_REBALANCERS", 6, true,
        TestClusters.map("name", "crush", "partitions", 8, "replicas", 3, "rebalancer", "delayed-auto",
            "strategy", "crush-ed"),
        TestClusters.map("name", "semi", "partitions", 6, "replicas", 3, "rebalancer", "semi-auto"),
        TestClusters.map("name", "custom", "partitions", 6, "replicas", 2, "stateModel", "OnlineOffline",
            "rebalancer", "customized")));
    List<Map<String, Map<String, Map<String, String>>>> local = new ArrayList<>();
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(source.copy(), settings());
      local.add(Layouts.copy(engine.state().getServedLayout()));
      StateOps.kill(engine.state(), "node_0");
      Assert.assertTrue(engine.runRound(1).settled);
      engine.advanceClock(2 * 3600_000L);
      Assert.assertTrue(engine.runRound(2).settled);
      local.add(Layouts.copy(engine.state().getServedLayout()));
      StateOps.revive(engine.state(), "node_0", 1);
      Assert.assertTrue(engine.runRound(3).settled);
      local.add(Layouts.copy(engine.state().getServedLayout()));
    }
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(source.copy(), new EngineSettings());
      Assert.assertEquals(settle(engine), local.get(0));
      StateOps.kill(engine.state(), "node_0");
      settle(engine);
      engine.advanceClock(2 * 3600_000L);
      Assert.assertEquals(settle(engine), local.get(1));
      StateOps.revive(engine.state(), "node_0", 1);
      Assert.assertEquals(settle(engine), local.get(2));
    }
  }

  @Test
  public void testCustomStateModelFactoryNames() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_FACTORIES", 3, false,
        TestClusters.map("name", "leader", "partitions", 1, "replicas", 3, "stateModel", "LeaderStandby",
            "rebalancer", "delayed-auto")));
    org.apache.helix.model.IdealState leader = state.getIdealStates().get("leader");
    leader.setStateModelFactoryName("PARTICIPANT_LEADER_Test");
    state.put(ClusterState.idealStatePath("leader"), leader.getRecord());
    try (LocalClusterEngine engine = new LocalClusterEngine()) {
      engine.start(state, settings());
      Map<String, Map<String, String>> served = engine.state().getServedLayout().get("leader");
      Assert.assertNotNull(served, engine.state().getServedLayout().toString());
      Assert.assertTrue(served.get("leader_0").containsValue("LEADER"), served.toString());

      // A resource added during the run with another factory name comes up too.
      org.apache.helix.model.IdealState other = new org.apache.helix.model.IdealState(
          new org.apache.helix.zookeeper.datamodel.ZNRecord(leader.getRecord(), "other"));
      other.setStateModelFactoryName("PARTICIPANT_LEADER_Other");
      other.getRecord().getMapFields().clear();
      other.getRecord().getListFields().clear();
      other.setPreferenceList("other_0", new ArrayList<>());
      engine.state().put(ClusterState.idealStatePath("other"), other.getRecord());
      RoundResult round = engine.runRound(1);
      Assert.assertTrue(round.settled, round.notes.toString());
      Assert.assertTrue(engine.state().getServedLayout().get("other").get("other_0").containsValue("LEADER"));
    }
  }

  @Test
  public void testControllerErrorsAreCountedPerLogRecord() {
    String log = String.join("\n",
        "10:00:01 ERROR WagedRebalancer - Failed to calculate the new assignment.",
        "org.apache.helix.HelixRebalanceException: Failed to calculate for the new best possible.",
        "\tat org.apache.helix.controller.rebalancer.waged.WagedRebalancer.computeBestPossibleStates(WagedRebalancer.java:1)",
        "Caused by: org.apache.helix.HelixRebalanceException: CAPACITY_DEFICIT",
        "\tat org.apache.helix.Foo.bar(Foo.java:2)",
        "10:00:02 WARN  WagedRebalanceUtil - Instance tag isolation skipped 2 resource(s) during the GLOBAL_BASELINE"
            + " rebalance of cluster C.",
        // A retry the controller recovered from is not a failure.
        "10:00:03 WARN  GlobalRebalanceRunner - Baseline calculation with 2 retried resources failed, calculating"
            + " without them.",
        "org.apache.helix.HelixRebalanceException: Failed to calculate for the new baseline.",
        "\tat org.apache.helix.controller.rebalancer.util.WagedRebalanceUtil.calculateAssignment(WagedRebalanceUtil.java:1)",
        "10:00:04 ERROR ZkClient - unrelated");
    List<String> errors = LocalClusterEngine.controllerErrors(log);
    Assert.assertEquals(errors.size(), 2, errors.toString());
    Assert.assertTrue(errors.get(0).startsWith("10:00:01 ERROR WagedRebalancer"), errors.toString());
    Assert.assertTrue(errors.get(1).startsWith("ISOLATION_SKIPPED: "), errors.toString());
  }

  @Test
  public void testPassesInFlight() {
    String started = "10:00:01 INFO  GlobalRebalanceRunner - Start calculating the new baseline.\n";
    String completed = "10:00:09 INFO  GlobalRebalanceRunner - Global baseline calculation completed and has been "
        + "persisted into metadata store.\n";
    String failed = "10:00:09 ERROR GlobalRebalanceRunner - Failed to calculate baseline assignment for cluster C! "
        + "category=CAPACITY_DEFICIT\n";
    Assert.assertEquals(LocalClusterEngine.passesInFlight(""), 0);
    Assert.assertEquals(LocalClusterEngine.passesInFlight(started), 1);
    Assert.assertEquals(LocalClusterEngine.passesInFlight(started + completed), 0);
    Assert.assertEquals(LocalClusterEngine.passesInFlight(started + failed + started), 1);
    // Partial passes run in the background too.
    String partial = "10:00:10 INFO  PartialRebalanceRunner - Start calculating the new best possible assignment.\n";
    String finished = "10:00:11 INFO  PartialRebalanceRunner - Finish calculating the new best possible assignment.\n";
    String partialFailed = "10:00:11 ERROR PartialRebalanceRunner - Failed to calculate best possible assignment for "
        + "cluster C! category=CAPACITY_DEFICIT\n";
    Assert.assertEquals(LocalClusterEngine.passesInFlight(partial), 1);
    Assert.assertEquals(LocalClusterEngine.passesInFlight(partial + finished), 0);
    Assert.assertEquals(LocalClusterEngine.passesInFlight(partial + partialFailed), 0);
    // A baseline that started before this part of the log ends in it without hiding a partial pass running.
    Assert.assertEquals(LocalClusterEngine.passesInFlight(completed + partial), 1);
  }

  @Test
  public void testStartDrift() {
    Map<String, Map<String, Map<String, String>>> copied = new java.util.TreeMap<>();
    TestClusters.place(copied, "db", "db_0", "n0", "MASTER");
    TestClusters.place(copied, "db", "db_1", "n1", "MASTER");
    Map<String, Map<String, Map<String, String>>> started = Layouts.copy(copied);
    Assert.assertNull(LocalClusterEngine.startDrift(copied, started, java.util.Collections.singleton("db")));
    started.get("db").get("db_1").clear();
    TestClusters.place(started, "db", "db_1", "n2", "MASTER");
    String note = LocalClusterEngine.startDrift(copied, started, java.util.Collections.singleton("db"));
    Assert.assertTrue(note.startsWith("the local start differs from the copy for 1 of 2 partitions (db)"), note);
  }

  @Test(timeOut = 60_000)
  public void testCloseDoesNotWaitForAHangingParticipant() throws Exception {
    java.util.concurrent.CountDownLatch never = new java.util.concurrent.CountDownLatch(1);
    org.apache.helix.HelixManager hanging = (org.apache.helix.HelixManager) java.lang.reflect.Proxy.newProxyInstance(
        getClass().getClassLoader(), new Class<?>[] {org.apache.helix.HelixManager.class}, (proxy, method, args) -> {
          if (method.getName().equals("disconnect")) {
            never.await();
          }
          return null;
        });
    java.nio.file.Path work = Files.createTempDirectory("helix-sim-close");
    try {
      LocalCluster cluster = new LocalCluster(work, 0);
      java.lang.reflect.Field field = LocalCluster.class.getDeclaredField("_participants");
      field.setAccessible(true);
      @SuppressWarnings("unchecked")
      Map<String, org.apache.helix.HelixManager> participants =
          (Map<String, org.apache.helix.HelixManager>) field.get(cluster);
      participants.put("hanging", hanging);
      long start = System.currentTimeMillis();
      Assert.assertEquals(cluster.stopParticipants(1), 1);
      Assert.assertTrue(System.currentTimeMillis() - start < 10_000);
      Assert.assertTrue(cluster.participants().isEmpty());
      cluster.close();
    } finally {
      LocalCluster.deleteRecursively(work);
    }
  }
}
