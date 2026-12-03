package org.apache.helix.sim.run;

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

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.scenario.ClusterConfigOverrides;
import org.apache.helix.sim.scenario.EventSpec;
import org.apache.helix.sim.scenario.Events;
import org.apache.helix.sim.scenario.Scenario;
import org.apache.helix.sim.scenario.ScenarioLoader;
import org.apache.helix.sim.source.SpecSource;
import org.testng.Assert;
import org.testng.annotations.Test;
import org.yaml.snakeyaml.Yaml;

public class TestScenarioRun {
  private static final String SCENARIO = String.join("\n",
      "name: kill-and-recover",
      "focusKey: CU",
      "variants:",
      "  prod: {}",
      "  ts-x4:",
      "    constraintWeights: {TopState: 12}",
      "events:",
      "  - at: 1",
      "    kill: hottest-top:2",
      "  - at: 2",
      "    advanceClock: 2h",
      "  - at: 3",
      "    revive: previously-killed",
      "exit:",
      "  until: \"missingTopState == 0 and underReplicated == 0\"",
      "  stableFor: 1",
      "  maxRounds: 8",
      "  timeout: 5m",
      "report:",
      "  perNode: [start, end]");

  @Test
  public void testRunnerWithEventsAndVariants() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_RUN", 12, 2, 24, true));
    Map<String, Object> map = new Yaml().load(SCENARIO);
    Scenario scenario = ScenarioLoader.fromMap(map);
    Path out = Files.createTempDirectory("helix-sim-run");
    ByteArrayOutputStream console = new ByteArrayOutputStream();
    Runner runner = new Runner(scenario, new RunOutput(out), new PrintStream(console, true, "UTF-8"),
        DryRunEngine::new, "CU");
    List<Runner.VariantResult> results = runner.run(state, 2);
    Assert.assertEquals(results.size(), 2);
    for (Runner.VariantResult result : results) {
      // Revived at round 3, so the earliest pass is round 3 (minRounds defaults to the last event).
      Assert.assertEquals(result.verdict.status, Verdict.Status.PASS, result.verdict.toString());
      Assert.assertTrue(result.verdict.round >= 3, result.verdict.toString());
    }
    String log = new String(console.toByteArray(), StandardCharsets.UTF_8);
    Assert.assertTrue(log.contains("kill node_"), log);
    Assert.assertTrue(Files.exists(out.resolve(RunOutput.ROUNDS)));
    Assert.assertTrue(Files.exists(out.resolve(RunOutput.nodesFile("prod", 0))));
  }

  @Test
  public void testTopStateSettingsFromClusterConfig() throws Exception {
    // TOP_STATE_EVENNESS 4 multiplies the TopState base weight (3) by 4: the same algorithm as a base
    // weight of 12, so both variants must give the same run, and one that differs from the default.
    String text = String.join("\n",
        "name: top-state-settings",
        "focusKey: CU",
        "settings: {firstRound: restart}",
        "variants:",
        "  prod: {}",
        "  weight-12:",
        "    constraintWeights: {TopState: 12}",
        "  evenness-4:",
        "    clusterConfig: {rebalancePreference: {TOP_STATE_EVENNESS: 4}}",
        "exit:",
        "  stableFor: 1",
        "  maxRounds: 6");
    Map<String, Object> spec = TestClusters.spec("TEST_TSE", 12, 2, 24, false);
    spec.put("initialPlacement", "random");
    ClusterState state = SpecSource.build(spec);
    Runner runner = new Runner(ScenarioLoader.fromMap(new Yaml().load(text)),
        new RunOutput(Files.createTempDirectory("helix-sim-tse")),
        new PrintStream(new ByteArrayOutputStream(), true, "UTF-8"), DryRunEngine::new, "CU");
    Map<String, Map<String, Object>> end = new LinkedHashMap<>();
    for (Runner.VariantResult result : runner.run(state, 1)) {
      Assert.assertEquals(result.verdict.status, Verdict.Status.PASS, result.name + " " + result.verdict);
      Map<String, Object> stats = new TreeMap<>(result.end);
      stats.keySet().removeIf(key -> key.startsWith("time."));
      end.put(result.name, stats);
    }
    Assert.assertEquals(end.get("evenness-4"), end.get("weight-12"));
    Assert.assertFalse(end.get("evenness-4").equals(end.get("prod")), "TOP_STATE_EVENNESS had no effect");

    ClusterConfigOverrides.apply(state, TestClusters.map("topStateScoringKeys", TestClusters.list("CU"),
        "topStateScoringAlpha", 10));
    Assert.assertEquals(state.getClusterConfig().getTopStateScoringKeys(), TestClusters.list("CU"));
    Assert.assertEquals(state.getClusterConfig().getTopStateScoringAlpha(), 10.0);
    ClusterConfigOverrides.apply(state, TestClusters.map("topStateScoringKeys", null,
        "topStateScoringAlpha", null));
    Assert.assertNull(state.getClusterConfig().getTopStateScoringKeys());
    Assert.assertEquals(state.getClusterConfig().getTopStateScoringAlpha(), -1.0);
  }

  @Test
  public void testSelectorMapsAndAddedPartitions() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_EVENTS", 8, false,
        TestClusters.map("name", "semi", "partitions", 4, "replicas", 3, "rebalancer", "semi-auto"),
        TestClusters.map("name", "custom", "partitions", 4, "replicas", 2, "stateModel", "OnlineOffline",
            "rebalancer", "customized")));
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new org.apache.helix.sim.engine.EngineSettings());
      Events.Context ctx = new Events.Context(engine, 1, null);
      // A map with only a zone or a pattern picks those instances, not all of them.
      List<String> zone = Events.select(TestClusters.map("zone", "z01"), ctx, i -> true);
      Assert.assertFalse(zone.isEmpty());
      Assert.assertTrue(zone.size() < 8, zone.toString());
      for (String instance : zone) {
        Assert.assertEquals(engine.state().getInstanceConfig(instance).getDomainAsMap().get("zone"), "z01");
      }
      Assert.assertEquals(Events.select(TestClusters.map("pattern", "node_[01]"), ctx, i -> true),
          java.util.Arrays.asList("node_0", "node_1"));
      try {
        Events.select(TestClusters.map("count", 2), ctx, i -> true);
        Assert.fail("a count without a pick selected instances");
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage().contains("needs a pick"), expected.getMessage());
      }

      // New partitions of operator-placed resources get preference lists and state maps.
      for (String resource : new String[]{"semi", "custom"}) {
        EventSpec grow = new EventSpec();
        grow.kind = "partitions";
        grow.args = TestClusters.map("resource", resource, "count", 6);
        Events.apply(grow, ctx);
      }
      engine.runRound(1);
      Map<String, Map<String, Map<String, String>>> served = engine.state().getServedLayout();
      Assert.assertEquals(served.get("semi").size(), 6, served.get("semi").toString());
      Assert.assertEquals(served.get("custom").size(), 6, served.get("custom").toString());
      Assert.assertEquals(served.get("semi").get("semi_5").values().stream().filter("MASTER"::equals).count(), 1L);
      Assert.assertEquals(served.get("semi").get("semi_5").size(), 3);
      Assert.assertEquals(served.get("custom").get("custom_5").size(), 2);
    }
  }

  @Test
  public void testEventsAfterMaxRoundsAreRejected() throws Exception {
    Scenario scenario = ScenarioLoader.fromMap(new Yaml().load(String.join("\n",
        "name: late-event",
        "variants: {prod: {}}",
        "events: [{at: 9, advanceClock: 1h}]",
        "exit: {maxRounds: 8}")));
    Runner runner = new Runner(scenario, new RunOutput(Files.createTempDirectory("helix-sim-late")),
        new PrintStream(new ByteArrayOutputStream(), true, "UTF-8"), DryRunEngine::new, "CU");
    try {
      runner.run(SpecSource.build(TestClusters.spec("TEST_LATE", 6, 1, 6, false)), 1);
      Assert.fail("an event after maxRounds was accepted");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("the event at round 9"), expected.getMessage());
    }
  }
}
