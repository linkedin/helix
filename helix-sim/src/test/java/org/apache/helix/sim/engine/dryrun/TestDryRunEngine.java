package org.apache.helix.sim.engine.dryrun;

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

import java.util.List;
import java.util.Map;

import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.MaintenanceSignal;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Layouts;
import org.apache.helix.sim.engine.EngineSettings;
import org.apache.helix.sim.engine.RoundResult;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.sim.source.SpecSource;
import org.apache.helix.sim.stats.StatsCollector;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestDryRunEngine {

  private static ClusterState cluster(boolean delay) throws Exception {
    return SpecSource.build(TestClusters.spec("TEST_DRY", 12, 2, 24, delay));
  }

  @Test
  public void testColdStartPlacesEveryReplica() throws Exception {
    ClusterState state = cluster(false);
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    Assert.assertEquals(served.size(), 2);
    for (Map<String, Map<String, String>> partitions : served.values()) {
      Assert.assertEquals(partitions.size(), 24);
      for (Map<String, String> replicas : partitions.values()) {
        Assert.assertEquals(replicas.size(), 3, replicas.toString());
        Assert.assertEquals(replicas.values().stream().filter("MASTER"::equals).count(), 1);
      }
    }
    Assert.assertNotNull(state.getBaseline());
    Assert.assertNotNull(state.getBestPossible());
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, Object> stats = collector.stats(served, null, state.getBaseline(), collector.nodes(served));
    Assert.assertEquals(stats.get("violations.capacity"), 0);
    Assert.assertEquals(stats.get("missingTopState"), 0);
    Assert.assertEquals(stats.get("underReplicated"), 0);
  }

  @Test
  public void testSteadyStateRoundMovesNothing() throws Exception {
    ClusterState state = cluster(false);
    Map<String, Map<String, Map<String, String>>> before = Layouts.copy(state.getServedLayout());
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      RoundResult result = engine.runRound(1);
      Assert.assertTrue(result.failures.isEmpty(), result.failures.toString());
      Assert.assertEquals((long) result.passes.get("global"), 0L);
      Assert.assertEquals(engine.state().getServedLayout(), before);
    }
  }

  @Test
  public void testKilledNodeIsReplacedWithoutDelay() throws Exception {
    ClusterState state = cluster(false);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      Assert.assertTrue(StateOps.kill(engine.state(), "node_00"));
      engine.runRound(1);
      Map<String, Map<String, Map<String, String>>> served = engine.state().getServedLayout();
      for (Map<String, Map<String, String>> partitions : served.values()) {
        for (Map<String, String> replicas : partitions.values()) {
          Assert.assertFalse(replicas.containsKey("node_00"));
          Assert.assertEquals(replicas.values().stream().filter("MASTER"::equals).count(), 1);
          Assert.assertEquals(replicas.size(), 3);
        }
      }
    }
  }

  @Test
  public void testDelayWindowKeepsReplicasUntilClockAdvances() throws Exception {
    ClusterState state = cluster(true);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      StateOps.kill(engine.state(), "node_00");
      engine.runRound(1);
      // Inside the delay window the best possible keeps node_00; its replicas are not served.
      Assert.assertTrue(engine.state().getBestPossible().values().stream()
          .flatMap(p -> p.values().stream()).anyMatch(r -> r.containsKey("node_00")));
      engine.advanceClock(2 * 3600_000L);
      engine.runRound(2);
      Assert.assertFalse(engine.state().getBestPossible().values().stream()
          .flatMap(p -> p.values().stream()).anyMatch(r -> r.containsKey("node_00")));
    }
  }

  @Test
  public void testForcedPassesAndWeights() throws Exception {
    ClusterState state = cluster(false);
    EngineSettings settings = new EngineSettings();
    settings.pass = EngineSettings.Pass.COLD;
    settings.constraintWeights.put("TopStateMaxCapacityUsageInstanceConstraint", 12f);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, settings);
      RoundResult result = engine.runRound(1);
      Assert.assertTrue(result.failures.isEmpty(), result.failures.toString());
      Assert.assertEquals((long) result.passes.get("cold"), 1L);
      Assert.assertEquals(engine.state().getBaseline(), engine.state().getBestPossible());
      // The pass scored with the given base weight (EVENNESS 1 leaves it as is).
      Assert.assertEquals(softConstraintWeight(engine, "TopStateMaxCapacityUsageInstanceConstraint"), 12f);
    }
  }

  @SuppressWarnings("unchecked")
  private static float softConstraintWeight(DryRunEngine engine, String constraint) throws Exception {
    Object algorithm = engine.algorithm().delegate();
    java.lang.reflect.Field field = algorithm.getClass().getDeclaredField("_softConstraints");
    field.setAccessible(true);
    for (Map.Entry<Object, Float> entry : ((Map<Object, Float>) field.get(algorithm)).entrySet()) {
      if (entry.getKey().getClass().getSimpleName().equals(constraint)) {
        return entry.getValue();
      }
    }
    throw new AssertionError("No soft constraint " + constraint);
  }

  @Test
  public void testOtherResourcesWithUnknownStateModelsAreTolerated() throws Exception {
    // As the controller does: only WAGED resources must be complete; others are skipped while broken.
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_UNKNOWN_MODEL", 6, false,
        TestClusters.map("name", "semi", "partitions", 4, "replicas", 3, "rebalancer", "semi-auto"),
        TestClusters.map("name", "crush", "partitions", 4, "replicas", 3, "rebalancer", "delayed-auto")));
    IdealState semi = state.getIdealStates().get("semi");
    semi.setStateModelDefRef("NoSuchModel");
    state.put(ClusterState.idealStatePath("semi"), semi.getRecord());
    Assert.assertTrue(org.apache.helix.sim.cluster.ClusterNormalizer.validate(state).isEmpty(),
        org.apache.helix.sim.cluster.ClusterNormalizer.validate(state).toString());
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      engine.runRound(1);
      Assert.assertEquals(engine.state().getServedLayout().get("crush").size(), 4);
    }
  }

  @Test
  public void testDeterministic() throws Exception {
    ClusterState first = cluster(false);
    ClusterState second = cluster(false);
    Assert.assertEquals(first.getServedLayout(), second.getServedLayout());
    Assert.assertEquals(first.getBaseline(), second.getBaseline());
  }

  /** Runs rounds until one moves nothing; fails after {@code max} rounds. */
  private static void settle(DryRunEngine engine, int max) throws Exception {
    for (int round = 0; round < max; round++) {
      Map<String, Map<String, Map<String, String>>> before = Layouts.copy(engine.state().getServedLayout());
      engine.runRound(round);
      if (before.equals(engine.state().getServedLayout())) {
        return;
      }
    }
    Assert.fail("did not settle in " + max + " rounds");
  }

  private static long replicasOn(ClusterState state, String resource, String instance) {
    return state.getServedLayout().getOrDefault(resource, java.util.Collections.emptyMap()).values().stream()
        .filter(r -> r.containsKey(instance)).count();
  }

  @Test
  public void testDelayWindowPerRebalancer() throws Exception {
    // DelayedAuto with a minimum of 2 active replicas waits out the delay window before it re-homes a
    // down instance's replicas; SemiAuto never re-homes them (its preference lists are fixed).
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_DELAY", 6, true,
        TestClusters.map("name", "delayed", "partitions", 6, "replicas", 3, "rebalancer", "delayed-auto",
            "strategy", "crush-ed", "minActiveReplicas", 2),
        TestClusters.map("name", "semi", "partitions", 6, "replicas", 3, "rebalancer", "semi-auto")));
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      settle(engine, 10);
      long delayedBefore = replicasOn(engine.state(), "delayed", "node_0");
      Assert.assertTrue(delayedBefore > 0);
      StateOps.kill(engine.state(), "node_0");
      settle(engine, 10);
      long delayedReplicas = engine.state().getServedLayout().get("delayed").values().stream()
          .mapToLong(Map::size).sum();
      Assert.assertEquals(delayedReplicas, 18 - delayedBefore, "inside the window nothing is re-homed");
      engine.advanceClock(2 * 3600_000L);
      settle(engine, 10);
      for (Map<String, String> replicas : engine.state().getServedLayout().get("delayed").values()) {
        Assert.assertEquals(replicas.size(), 3, replicas.toString());
      }
      List<String> preference = engine.state().getIdealStates().get("semi").getPreferenceList("semi_0");
      Assert.assertEquals(preference.size(), 3);
      Assert.assertEquals(replicasOn(engine.state(), "semi", "node_0"), 0);
      long semiReplicas = engine.state().getServedLayout().get("semi").values().stream()
          .mapToLong(Map::size).sum();
      Assert.assertTrue(semiReplicas < 18, "SemiAuto keeps its preference lists");
    }
  }

  @Test
  public void testForcedPassKeepsOtherResources() throws Exception {
    Map<String, Object> spec = TestClusters.spec("TEST_MIXED", 12, 2, 24, false);
    @SuppressWarnings("unchecked")
    List<Object> resources = new java.util.ArrayList<>((List<Object>) spec.get("resources"));
    resources.add(TestClusters.map("name", "semi", "partitions", 6, "replicas", 3, "rebalancer", "semi-auto"));
    spec.put("resources", resources);
    ClusterState state = SpecSource.build(spec);
    Map<String, Map<String, String>> semi = Layouts.copy(state.getServedLayout()).get("semi");
    Assert.assertEquals(semi.size(), 6);
    EngineSettings settings = new EngineSettings();
    settings.pass = EngineSettings.Pass.COLD;
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, settings);
      RoundResult result = engine.runRound(1);
      Assert.assertTrue(result.failures.isEmpty(), result.failures.toString());
      Assert.assertEquals(engine.state().getServedLayout().get("semi"), semi);
      Assert.assertFalse(engine.state().getBaseline().containsKey("semi"));
    }
  }

  @Test
  public void testUncomputedResourceKeepsItsReplicas() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_UNCOMPUTED", 6, false,
        TestClusters.map("name", "user", "partitions", 6, "replicas", 3, "rebalancer", "user-defined",
            "class", org.apache.helix.controller.rebalancer.DelayedAutoRebalancer.class.getName())));
    Map<String, Map<String, Map<String, String>>> before = Layouts.copy(state.getServedLayout());
    IdealState idealState = state.getIdealStates().get("user");
    idealState.setRebalancerClassName("org.example.MissingRebalancer");
    state.put(ClusterState.idealStatePath("user"), idealState.getRecord());
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      RoundResult result = engine.runRound(1);
      Assert.assertEquals(engine.state().getServedLayout(), before);
      Assert.assertTrue(result.notes.contains("not computed by the controller, replicas kept: user"),
          result.notes.toString());
      Assert.assertEquals(result.failureCategories, java.util.Collections.singletonList("RESOURCE_NOT_COMPUTED"));
    }
  }

  @Test
  public void testUncomputedResourceWithoutReplicasIsAFailure() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_UNCOMPUTED_NEW", 6, false,
        TestClusters.map("name", "user", "partitions", 6, "replicas", 3, "rebalancer", "user-defined",
            "class", "org.example.MissingRebalancer")));
    Assert.assertTrue(state.getServedLayout().isEmpty());
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      RoundResult result = engine.runRound(1);
      Assert.assertEquals(result.failures.size(), 1, result.failures.toString());
      Assert.assertTrue(result.failures.get(0).startsWith("RESOURCE_NOT_COMPUTED"), result.failures.toString());
    }
  }

  @Test
  public void testClockStandsStillWhileComputing() throws Exception {
    ClusterState state = cluster(true);
    ClusterConfig config = state.getClusterConfig();
    config.setRebalanceDelayTime(1000L);
    state.setClusterConfig(config);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      long start = engine.now();
      StateOps.kill(engine.state(), "node_00");
      engine.runRound(1);
      // Longer than the one-second window in wall time, but no virtual time passes.
      Thread.sleep(1500);
      engine.runRound(2);
      Assert.assertEquals(engine.now(), start);
      Assert.assertTrue(engine.state().getBestPossible().values().stream()
          .flatMap(p -> p.values().stream()).anyMatch(r -> r.containsKey("node_00")),
          "node_00 is still within its delay window");
      engine.advanceClock(2000L);
      engine.runRound(3);
      Assert.assertEquals(engine.now(), start + 2000L);
      Assert.assertFalse(engine.state().getBestPossible().values().stream()
          .flatMap(p -> p.values().stream()).anyMatch(r -> r.containsKey("node_00")));
    }
  }

  @Test
  public void testMaintenanceAutoExit() throws Exception {
    ClusterState state = cluster(false);
    ClusterConfig config = state.getClusterConfig();
    config.setMaxOfflineInstancesAllowed(1);
    config.setNumOfflineInstancesForAutoExit(0);
    state.setClusterConfig(config);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      StateOps.kill(engine.state(), "node_00");
      StateOps.kill(engine.state(), "node_01");
      Assert.assertTrue(engine.runRound(1).maintenance, "two down, one allowed: enters maintenance");
      StateOps.revive(engine.state(), "node_00", 1);
      Assert.assertTrue(engine.runRound(2).maintenance, "one still down, exit threshold 0");
      StateOps.revive(engine.state(), "node_01", 1);
      RoundResult result = engine.runRound(3);
      Assert.assertFalse(result.maintenance);
      Assert.assertTrue(result.notes.stream().anyMatch(n -> n.startsWith("controller left maintenance mode")),
          result.notes.toString());
    }
  }

  @Test
  public void testSetOperationSources() throws Exception {
    ClusterState state = cluster(false);
    StateOps.setOperation(state, "node_00", InstanceConstants.InstanceOperation.DISABLE,
        InstanceConstants.InstanceOperationSource.ADMIN);
    // A plain ENABLE does not override another source's DISABLE, as in Helix.
    StateOps.setOperation(state, "node_00", InstanceConstants.InstanceOperation.ENABLE);
    Assert.assertFalse(state.getInstanceConfig("node_00").getInstanceEnabled());
    StateOps.setOperation(state, "node_00", InstanceConstants.InstanceOperation.ENABLE,
        InstanceConstants.InstanceOperationSource.ADMIN);
    Assert.assertTrue(state.getInstanceConfig("node_00").getInstanceEnabled());
  }

  @Test
  public void testMaxPartitionsPerInstanceMaintenance() throws Exception {
    // WAGED treats the limit as a hard constraint; other rebalancers do not, so production stops them with
    // maintenance mode. 24 DelayedAuto replicas on 6 instances: 4 each, and 6 each once two are gone.
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_MAX_PARTITIONS", 6, false,
        TestClusters.map("name", "auto", "partitions", 12, "replicas", 2, "rebalancer", "delayed-auto")));
    ClusterConfig config = state.getClusterConfig();
    config.setMaxPartitionsPerInstance(4);
    state.setClusterConfig(config);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      List<String> instances = engine.state().getInstanceNames();
      StateOps.kill(engine.state(), instances.get(0));
      StateOps.kill(engine.state(), instances.get(1));
      Map<String, Map<String, Map<String, String>>> before = engine.state().getServedLayout();
      RoundResult round = engine.runRound(1);
      Assert.assertTrue(round.maintenance, round.notes.toString());
      Assert.assertEquals(new MaintenanceSignal(engine.state().get(StateOps.MAINTENANCE_PATH)).getAutoTriggerReason(),
          MaintenanceSignal.AutoTriggerReason.MAX_PARTITION_PER_INSTANCE_EXCEEDED);
      // The controller stops before sending a message: nothing moves, no instance goes over the limit.
      Assert.assertEquals(engine.state().getServedLayout(), before);
      // Once the instances are back, the controller leaves maintenance mode by itself and the replicas return.
      StateOps.revive(engine.state(), instances.get(0), 2);
      StateOps.revive(engine.state(), instances.get(1), 2);
      Assert.assertFalse(engine.runRound(2).maintenance);
      engine.runRound(3);
      Map<String, Integer> hosted = new java.util.TreeMap<>();
      engine.state().getServedLayout().values().forEach(partitions -> partitions.values().forEach(
          replicas -> replicas.keySet().forEach(instance -> hosted.merge(instance, 1, Integer::sum))));
      Assert.assertEquals(hosted.size(), 6, hosted.toString());
      Assert.assertTrue(hosted.values().stream().allMatch(count -> count <= 4), hosted.toString());
      Assert.assertFalse(StateOps.isMaintenance(engine.state()));
    }
  }

  @Test
  public void testForcedPassMapsStatesAsProduction() throws Exception {
    // Within the delay window a disabled instance stays active for WAGED, which keeps it in the assignment;
    // the state mapping production applies afterwards gives it no top state.
    ClusterState state = cluster(true);
    EngineSettings settings = new EngineSettings();
    settings.pass = EngineSettings.Pass.PARTIAL;
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, settings);
      String disabled = "node_00";
      Assert.assertTrue(engine.state().getServedLayout().values().stream().flatMap(p -> p.values().stream())
          .anyMatch(r -> "MASTER".equals(r.get(disabled))));
      StateOps.setOperation(engine.state(), disabled, org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE);
      RoundResult result = engine.runRound(1);
      Assert.assertTrue(result.failures.isEmpty(), result.failures.toString());
      Assert.assertTrue(engine.state().getBestPossible().values().stream().flatMap(p -> p.values().stream())
          .anyMatch(r -> "MASTER".equals(r.get(disabled))), "WAGED keeps the disabled instance in the window");
      Assert.assertFalse(engine.state().getServedLayout().values().stream().flatMap(p -> p.values().stream())
          .anyMatch(r -> "MASTER".equals(r.get(disabled))), "served with no top state on the disabled instance");
    }
  }

  @Test
  public void testForcedPassKeepsResourcesIsolationSkipped() throws Exception {
    ClusterState state = isolationCluster();
    EngineSettings settings = new EngineSettings();
    settings.pass = EngineSettings.Pass.GLOBAL;
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, settings);
      Map<String, Map<String, String>> before = engine.state().getBaseline().get("dbA");
      makeDbAHeavy(engine);
      RoundResult result = engine.runRound(1);
      Assert.assertTrue(result.failureCategories.contains("ISOLATION_SKIPPED"), result.failures.toString());
      // The skipped resource keeps its previous assignment in the saved baseline, as in production.
      Assert.assertEquals(engine.state().getBaseline().get("dbA"), before);
    }
  }

  private static ClusterState isolationCluster() throws Exception {
    Map<String, Object> spec = TestClusters.spec("TEST_ISOLATION", 6, 1, 6, false);
    spec.put("instances", java.util.Arrays.asList(
        TestClusters.map("count", 3, "prefix", "a", "zones", 3, "tags", java.util.Collections.singletonList("A")),
        TestClusters.map("count", 3, "prefix", "b", "zones", 3, "tags", java.util.Collections.singletonList("B"))));
    Map<String, Object> weights = TestClusters.map("CU", 100, "DISK", 100, "PARTCOUNT", 1);
    spec.put("resources", java.util.Arrays.asList(
        TestClusters.map("name", "dbA", "partitions", 6, "replicas", 3, "tag", "A", "weights", weights),
        TestClusters.map("name", "dbB", "partitions", 6, "replicas", 3, "tag", "B", "weights", weights)));
    ClusterState state = SpecSource.build(spec);
    ClusterConfig config = state.getClusterConfig();
    config.setWagedInstanceTagIsolationEnabled(true);
    state.setClusterConfig(config);
    return state;
  }

  /** dbA needs 18 x 2000 CU on 3 instances of 10000: over capacity, so isolation skips it. */
  private static void makeDbAHeavy(DryRunEngine engine) {
    ResourceConfig dbA = new ResourceConfig(engine.state().get(ClusterState.resourceConfigPath("dbA")));
    Map<String, Map<String, Integer>> heavy = new java.util.TreeMap<>();
    Map<String, Integer> weight = new java.util.TreeMap<>();
    weight.put("CU", 2000);
    weight.put("DISK", 100);
    weight.put("PARTCOUNT", 1);
    heavy.put(ResourceConfig.DEFAULT_PARTITION_KEY, weight);
    try {
      dbA.setPartitionCapacityMap(heavy);
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
    engine.state().put(ClusterState.resourceConfigPath("dbA"), dbA.getRecord());
  }

  @Test
  public void testInstanceTagIsolationSkipsAreFailures() throws Exception {
    Map<String, Object> spec = TestClusters.spec("TEST_ISOLATION", 6, 1, 6, false);
    spec.put("instances", java.util.Arrays.asList(
        TestClusters.map("count", 3, "prefix", "a", "zones", 3, "tags", java.util.Collections.singletonList("A")),
        TestClusters.map("count", 3, "prefix", "b", "zones", 3, "tags", java.util.Collections.singletonList("B"))));
    Map<String, Object> weights = TestClusters.map("CU", 100, "DISK", 100, "PARTCOUNT", 1);
    spec.put("resources", java.util.Arrays.asList(
        TestClusters.map("name", "dbA", "partitions", 6, "replicas", 3, "tag", "A", "weights", weights),
        TestClusters.map("name", "dbB", "partitions", 6, "replicas", 3, "tag", "B", "weights", weights)));
    ClusterState state = SpecSource.build(spec);
    ClusterConfig config = state.getClusterConfig();
    config.setWagedInstanceTagIsolationEnabled(true);
    state.setClusterConfig(config);
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      // dbA now needs 18 x 2000 CU on 3 instances of 10000: over capacity, so isolation skips it.
      ResourceConfig dbA = new ResourceConfig(engine.state().get(ClusterState.resourceConfigPath("dbA")));
      Map<String, Map<String, Integer>> heavy = new java.util.TreeMap<>();
      Map<String, Integer> weight = new java.util.TreeMap<>();
      weight.put("CU", 2000);
      weight.put("DISK", 100);
      weight.put("PARTCOUNT", 1);
      heavy.put(ResourceConfig.DEFAULT_PARTITION_KEY, weight);
      dbA.setPartitionCapacityMap(heavy);
      engine.state().put(ClusterState.resourceConfigPath("dbA"), dbA.getRecord());
      RoundResult result = engine.runRound(1);
      Assert.assertTrue(result.failureCategories.contains("ISOLATION_SKIPPED"), result.failures.toString());
      Assert.assertTrue(result.failures.stream().anyMatch(f -> f.contains("dbA") && !f.contains("dbB")),
          result.failures.toString());
    }
  }
}
