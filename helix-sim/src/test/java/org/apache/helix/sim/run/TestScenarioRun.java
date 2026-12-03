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
import org.apache.helix.sim.cli.SimCli;
import org.apache.helix.sim.cluster.ClusterFolder;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.report.RunData;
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
  public void testCliEndToEnd() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-cli");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(TestClusters.spec("TEST_CLI", 9, 2, 12, true)), clusterDir);
    Path scenarioFile = work.resolve("scenario.yaml");
    Files.write(scenarioFile, SCENARIO.getBytes(StandardCharsets.UTF_8));
    Path runDir = work.resolve("run");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int code = new SimCli(new PrintStream(out, true, "UTF-8"), System.err).execute(new String[]{
        "run", clusterDir.toString(), "--scenario", scenarioFile.toString(), "-o", runDir.toString()});
    String text = new String(out.toByteArray(), StandardCharsets.UTF_8);
    Assert.assertEquals(code, 0, text);
    Assert.assertTrue(Files.exists(runDir.resolve("report.md")), text);
    String html = new String(Files.readAllBytes(runDir.resolve("report.html")), StandardCharsets.UTF_8);
    Assert.assertTrue(html.contains("<svg"), "HTML report should contain charts");
    Assert.assertFalse(html.contains("<script"), "HTML report must not run scripts");
    Assert.assertFalse(html.matches("(?s).*(src|href)=\"https?://.*"), "HTML report must not load anything");
    String md = new String(Files.readAllBytes(runDir.resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.contains("## Verdict"));
    Assert.assertTrue(md.contains("## Rounds: prod"));
    RunData data = new RunData(runDir);
    Assert.assertEquals(data.variants().size(), 2);
    Assert.assertEquals(data.focusKey(), "CU");

    // Re-render from raw data.
    Files.delete(runDir.resolve("report.md"));
    Assert.assertEquals(new SimCli(new PrintStream(out, true, "UTF-8"), System.err).execute(
        new String[]{"report", runDir.toString(), "--format", "md"}), 0);
    Assert.assertTrue(Files.exists(runDir.resolve("report.md")));
  }

  @Test
  public void testFailingConditionGivesExitCodeOne() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-fail");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(TestClusters.spec("TEST_FAIL", 6, 1, 8, false)), clusterDir);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int code = new SimCli(new PrintStream(out, true, "UTF-8"), System.err).execute(new String[]{
        "run", clusterDir.toString(), "--scenario", "preset:replay", "--until", "skew.top.CU < 0.5",
        "--max-rounds", "2", "-o", work.resolve("run").toString(), "--no-report"});
    Assert.assertEquals(code, 1, new String(out.toByteArray(), StandardCharsets.UTF_8));
  }

  @Test
  public void testPresetsLoad() throws Exception {
    for (String preset : ScenarioLoader.PRESETS) {
      Scenario scenario = ScenarioLoader.load("preset:" + preset);
      Assert.assertFalse(scenario.variants.isEmpty(), preset);
    }
  }

  @Test
  public void testWagedOnlyPresetsNeedWagedResources() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-no-waged");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(TestClusters.rebalancerSpec("TEST_NO_WAGED", 6, false,
        TestClusters.map("name", "semi", "partitions", 6, "replicas", 3, "rebalancer", "semi-auto"))), clusterDir);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int code = new SimCli(new PrintStream(out, true, "UTF-8"), new PrintStream(err, true, "UTF-8"))
        .execute(new String[]{"run", clusterDir.toString(), "--scenario", "preset:rca", "-o",
            work.resolve("rca").toString(), "--no-report"});
    Assert.assertEquals(code, 2);
    Assert.assertTrue(new String(err.toByteArray(), StandardCharsets.UTF_8)
        .contains("Scenario 'rca' needs WAGED resources"));
    code = new SimCli(new PrintStream(out, true, "UTF-8"), System.err).execute(new String[]{
        "run", clusterDir.toString(), "--scenario", "preset:replay", "-o", work.resolve("replay").toString()});
    Assert.assertEquals(code, 0, new String(out.toByteArray(), StandardCharsets.UTF_8));
    String md = new String(Files.readAllBytes(work.resolve("replay").resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.contains("no capacity keys: stats are replica and leader counts"), md);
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
