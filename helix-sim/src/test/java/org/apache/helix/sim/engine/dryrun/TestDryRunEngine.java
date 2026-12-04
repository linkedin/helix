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

import org.apache.helix.model.IdealState;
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
    }
  }
}
