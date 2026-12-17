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
import org.apache.helix.sim.scenario.RemovalOrder;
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
    Assert.assertTrue(md.contains("## Key numbers") || md.contains("## Compared"), md);
    Assert.assertTrue(md.contains("### Pass or fail per alternative"), md);
    Assert.assertTrue(md.contains("### Round by round: prod"), md);
    Assert.assertTrue(Files.exists(runDir.resolve(RunOutput.SUMMARY_JSON)), text);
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
  public void testCliWritesTheRunWhenTheScenarioConfigFails() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-cli-bad-config");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(TestClusters.spec("TEST_CLI_BAD_CONFIG", 6, 1, 6, false)), clusterDir);
    Path scenarioFile = work.resolve("scenario.yaml");
    Files.write(scenarioFile, String.join("\n", "name: bad-config",
        "clusterConfig: {defaultInstanceCapacity: {CU: -5}}", "variants: {prod: {}}",
        "exit: {maxRounds: 2}").getBytes(StandardCharsets.UTF_8));
    Path runDir = work.resolve("run");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int code = new SimCli(new PrintStream(out, true, "UTF-8"), System.err).execute(new String[]{
        "run", clusterDir.toString(), "--scenario", scenarioFile.toString(), "-o", runDir.toString()});
    String text = new String(out.toByteArray(), StandardCharsets.UTF_8);
    Assert.assertEquals(code, 2, text);
    Assert.assertTrue(Files.exists(runDir.resolve("run.json")), text);
    Assert.assertTrue(Files.exists(runDir.resolve("report.md")), text);
  }

  @Test
  public void testCliKeepsTheEarlierRunWhenTheScenarioIsWrong() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-cli-keep");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(TestClusters.spec("TEST_CLI_KEEP", 6, 1, 6, false)), clusterDir);
    Path good = work.resolve("good.yaml");
    Files.write(good, String.join("\n", "name: good", "variants: {prod: {}}", "exit: {maxRounds: 1}")
        .getBytes(StandardCharsets.UTF_8));
    Path runDir = work.resolve("run");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    SimCli cli = new SimCli(new PrintStream(out, true, "UTF-8"), System.err);
    Assert.assertEquals(cli.execute(new String[]{"run", clusterDir.toString(), "--scenario", good.toString(),
        "-o", runDir.toString()}), 0, out.toString("UTF-8"));
    byte[] before = Files.readAllBytes(runDir.resolve("run.json"));
    Assert.assertEquals(cli.execute(new String[]{"run", clusterDir.toString(), "--scenario", good.toString(),
        "-o", runDir.toString(), "--fail-if", "violations.capcity > 0"}), 2, out.toString("UTF-8"));
    Assert.assertEquals(Files.readAllBytes(runDir.resolve("run.json")), before, "the earlier run is untouched");
  }

  @Test
  public void testCliRejectsTyposBeforeRunning() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-cli-typos");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(TestClusters.spec("TEST_CLI_TYPOS", 6, 1, 6, false)), clusterDir);
    String[][] cases = {
        {"Unknown option --failIf for run", "run", clusterDir.toString(), "--scenario", "preset:replay", "--failIf", "x"},
        {"--mode must be dry-run or local", "run", clusterDir.toString(), "--scenario", "preset:replay", "--mode", "lcoal"},
        {"Unknown report format 'pdf'", "run", clusterDir.toString(), "--scenario", "preset:replay", "--format", "pdf"},
        {"Unknown option --spec for setup --from rest", "setup", "--from", "rest", "--spec", "x.yaml"},
        {"Unknown report format 'pdf'", "report", work.toString(), "--format", "pdf"}};
    for (String[] c : cases) {
      Path runDir = work.resolve("run");
      String[] args = new String[c.length - 1 + 2];
      System.arraycopy(c, 1, args, 0, c.length - 1);
      args[c.length - 1] = "-o";
      args[c.length] = runDir.toString();
      if (!c[1].equals("run")) {
        args = java.util.Arrays.copyOfRange(c, 1, c.length);
      }
      ByteArrayOutputStream err = new ByteArrayOutputStream();
      int code = new SimCli(new PrintStream(new ByteArrayOutputStream(), true, "UTF-8"),
          new PrintStream(err, true, "UTF-8")).execute(args);
      String text = new String(err.toByteArray(), StandardCharsets.UTF_8);
      Assert.assertEquals(code, 2, String.join(" ", args) + ": " + text);
      Assert.assertTrue(text.contains(c[0]), text);
      Assert.assertFalse(Files.exists(runDir), "nothing ran for " + String.join(" ", args));
    }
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
      // With a zone or a pattern, count takes that many of the matching instances, in name order.
      Assert.assertEquals(Events.select(TestClusters.map("pick", "zone", "zone", "z01", "count", 1), ctx, i -> true),
          java.util.Collections.singletonList(zone.stream().sorted(RemovalOrder.ZONE_ORDER).findFirst().get()));
      Assert.assertEquals(Events.select(TestClusters.map("pattern", "node_[0-3]", "count", 2), ctx, i -> true),
          java.util.Arrays.asList("node_0", "node_1"));
      // zone and pattern narrow the instances a pick chooses from.
      List<String> hottestInZone = Events.select(TestClusters.map("pick", "hottest-top", "count", 2, "zone", "z01"),
          ctx, i -> true);
      Assert.assertEquals(hottestInZone.size(), 2, hottestInZone.toString());
      Assert.assertTrue(zone.containsAll(hottestInZone), hottestInZone + " not in " + zone);
      Assert.assertEquals(Events.select(TestClusters.map("pick", "all", "pattern", "node_[01]"), ctx, i -> true),
          java.util.Arrays.asList("node_0", "node_1"));
      for (Map<String, Object> bad : java.util.Arrays.asList(TestClusters.map("pick", "zone"),
          TestClusters.map("pick", "re"), TestClusters.map("pick", "all", "zones", "z01"))) {
        try {
          Events.select(bad, ctx, i -> true);
          Assert.fail("accepted " + bad);
        } catch (IllegalArgumentException expected) {
          // expected
        }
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

  @Test
  public void testConditionStatNames() throws Exception {
    // A misspelled stat is rejected before anything runs.
    try {
      runOne(String.join("\n", "name: typo", "variants: {prod: {}}",
          "exit: {failIf: \"violations.capcity > 0\", maxRounds: 2}"), DryRunEngine::new);
      Assert.fail("a misspelled stat was accepted");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().startsWith("exit.failIf reads violations.capcity"),
          expected.getMessage());
    }
    Runner.VariantResult right = runOne(String.join("\n", "name: right", "variants: {prod: {}}",
        "exit: {failIf: \"violations.capacity > 0\", maxRounds: 2}"), DryRunEngine::new);
    Assert.assertEquals(right.verdict.status, Verdict.Status.PASS);
    // A known stat the cluster does not report (drift.baseline needs WAGED resources) keeps the verdict.
    Scenario scenario = ScenarioLoader.fromMap(new Yaml().load(String.join("\n", "name: optional-stat",
        "variants: {prod: {}}", "exit: {until: \"missingTopState == 0\", failIf: \"drift.baseline > 0.5\", "
            + "maxRounds: 2}")));
    ByteArrayOutputStream console = new ByteArrayOutputStream();
    Runner runner = new Runner(scenario, new RunOutput(Files.createTempDirectory("helix-sim-optional-stat")),
        new PrintStream(console, true, "UTF-8"), DryRunEngine::new, "CU");
    ClusterState semiAuto = SpecSource.build(TestClusters.rebalancerSpec("TEST_NO_WAGED", 4, false,
        TestClusters.map("name", "semi", "partitions", 4, "replicas", 2, "rebalancer", "semi-auto")));
    Runner.VariantResult result = runner.run(semiAuto, 1).get(0);
    Assert.assertEquals(result.verdict.status, Verdict.Status.PASS, result.verdict.toString());
    Assert.assertTrue(console.toString("UTF-8").contains("warning: no round reported drift.baseline"),
        console.toString("UTF-8"));
  }

  @Test
  public void testCheckKnowsAddedKeysAndFileNames() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_CHECK", 6, 1, 6, false));
    // A variant adds the capacity key NET: a condition on it is valid; one on a key nothing adds is not.
    Scenario added = ScenarioLoader.fromMap(new Yaml().load(String.join("\n", "name: net",
        "variants: {net: {clusterConfig: {instanceCapacityKeys: [CU, DISK, PARTCOUNT, NET]}}}",
        "exit: {failIf: \"maxUtil.all.NET > 99\", maxRounds: 2}")));
    Runner.check(added, state, "CU");
    added.exit.failIf = Condition.parse("maxUtil.all.NETWORK > 99");
    try {
      Runner.check(added, state, "CU");
      Assert.fail("a key nothing adds was accepted");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().startsWith("exit.failIf reads maxUtil.all.NETWORK"),
          expected.getMessage());
    }
    // ts:x4 and ts_x4 would write the same node CSV files.
    Scenario clash = ScenarioLoader.fromMap(new Yaml().load(String.join("\n", "name: clash",
        "variants: {\"ts:x4\": {}, ts_x4: {}}", "exit: {maxRounds: 2}")));
    try {
      Runner.check(clash, state, "CU");
      Assert.fail("variants writing the same files were accepted");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().contains("would write the same files"), expected.getMessage());
    }
  }

  @Test
  public void testRunOutputLeavesOtherFoldersAlone() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-not-a-run");
    Files.write(dir.resolve("report.md"), "mine".getBytes(StandardCharsets.UTF_8));
    try {
      new RunOutput(dir);
      Assert.fail("a folder that is not a run was overwritten");
    } catch (java.io.IOException expected) {
      Assert.assertTrue(expected.getMessage().contains("not a helix-sim run folder"), expected.getMessage());
    }
    Assert.assertEquals(new String(Files.readAllBytes(dir.resolve("report.md")), StandardCharsets.UTF_8), "mine");
    // A folder with nothing a run writes is fine.
    Path other = Files.createTempDirectory("helix-sim-other-files");
    Files.write(other.resolve("notes.txt"), "mine".getBytes(StandardCharsets.UTF_8));
    new RunOutput(other);
    Assert.assertTrue(Files.exists(other.resolve("notes.txt")));
  }

  @Test
  public void testScenariosThatCannotPassAreRejected() throws Exception {
    // stableFor 2 counts from the last event's round (8), so a pass needs round 9.
    for (String exit : new String[] {"{until: \"missingTopState == 0\", stableFor: 2, maxRounds: 8}",
        "{stableFor: 2, maxRounds: 8}"}) {
      Scenario scenario = ScenarioLoader.fromMap(new Yaml().load(String.join("\n",
          "name: cannot-pass",
          "variants: {prod: {}}",
          "events: [{at: 8, advanceClock: 1h}]",
          "exit: " + exit)));
      Runner runner = new Runner(scenario, new RunOutput(Files.createTempDirectory("helix-sim-cannot-pass")),
          new PrintStream(new ByteArrayOutputStream(), true, "UTF-8"), DryRunEngine::new, "CU");
      try {
        runner.run(SpecSource.build(TestClusters.spec("TEST_CANNOT_PASS", 6, 1, 6, false)), 1);
        Assert.fail("a scenario that cannot pass was accepted: " + exit);
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage().contains("needs maxRounds 9"), expected.getMessage());
      }
    }
  }

  private static Runner.VariantResult runOne(String scenarioText, java.util.function.Supplier<org.apache.helix.sim.engine.Engine> engines)
      throws Exception {
    Scenario scenario = ScenarioLoader.fromMap(new Yaml().load(scenarioText));
    Runner runner = new Runner(scenario, new RunOutput(Files.createTempDirectory("helix-sim-one")),
        new PrintStream(new ByteArrayOutputStream(), true, "UTF-8"), engines, "CU");
    return runner.run(SpecSource.build(TestClusters.spec("TEST_ONE", 6, 1, 6, false)), 1).get(0);
  }

  @Test
  public void testUnsettledRoundFailsBeforeExitChecks() throws Exception {
    String text = String.join("\n", "name: unsettled", "variants: {prod: {}}",
        "exit: {until: \"missingTopState == 0\", maxRounds: 3}");
    Assert.assertEquals(runOne(text, DryRunEngine::new).verdict.status, Verdict.Status.PASS);
    Runner.VariantResult result = runOne(text, () -> new DryRunEngine() {
      @Override
      public org.apache.helix.sim.engine.RoundResult runRound(int round) throws Exception {
        org.apache.helix.sim.engine.RoundResult roundResult = super.runRound(round);
        roundResult.settled = false;
        return roundResult;
      }
    });
    Assert.assertEquals(result.verdict.status, Verdict.Status.FAIL);
    Assert.assertTrue(result.verdict.reason.contains("did not settle"), result.verdict.reason);
  }

  @Test
  public void testRunOutputRemovesAnEarlierRunsFiles() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-reuse");
    for (String name : new String[]{"nodes_old_7.csv", "run.json", "report.md", "rounds.jsonl", "notes.txt",
        "summary.json", "left_on_evacuating_old.csv"}) {
      Files.write(dir.resolve(name), "old".getBytes(StandardCharsets.UTF_8));
    }
    new RunOutput(dir);
    try (java.util.stream.Stream<Path> files = Files.list(dir)) {
      Assert.assertEquals(files.map(p -> p.getFileName().toString()).sorted().collect(java.util.stream.Collectors.toList()),
          java.util.Arrays.asList("notes.txt", "rounds.jsonl"));
    }
    Assert.assertEquals(Files.size(dir.resolve("rounds.jsonl")), 0L);
  }

  @Test
  public void testEventsExpandFocusKeyAndSetOperationsFromAdmin() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_EVENT_FOCUS", 6, 1, 6, false));
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new org.apache.helix.sim.engine.EngineSettings());
      Events.Context ctx = new Events.Context(engine, 1, "CU");
      EventSpec config = new EventSpec();
      config.kind = "clusterConfig";
      config.args = TestClusters.map("preferredScoringKeys", java.util.Collections.singletonList("${focusKey}"));
      Events.apply(config, ctx);
      Assert.assertEquals(engine.state().getClusterConfig().getPreferredScoringKeys(),
          java.util.Collections.singletonList("CU"));
      org.apache.helix.sim.engine.StateOps.setOperation(engine.state(), "node_0",
          org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE,
          org.apache.helix.constants.InstanceConstants.InstanceOperationSource.ADMIN);
      EventSpec enable = new EventSpec();
      enable.kind = "setOperation";
      enable.args = TestClusters.map("operation", "ENABLE", "nodes", "node_0");
      Events.apply(enable, ctx);
      Assert.assertTrue(engine.state().getInstanceConfig("node_0").getInstanceEnabled());
    }
  }
}
