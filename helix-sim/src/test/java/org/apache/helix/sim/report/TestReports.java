package org.apache.helix.sim.report;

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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.run.RunOutput;
import org.apache.helix.sim.run.Runner;
import org.apache.helix.sim.scenario.Scenario;
import org.apache.helix.sim.scenario.ScenarioLoader;
import org.apache.helix.sim.source.SpecSource;
import org.apache.helix.sim.util.Json;
import org.testng.Assert;
import org.testng.annotations.Test;
import org.yaml.snakeyaml.Yaml;

/** Renders reports from the raw output of a run, as the command line writes it. */
public class TestReports {

  private static Path run() throws Exception {
    return run("variants: {prod: {}, ts-x4: {constraintWeights: {TopState: 12}}}", "report: {perNode: [start, end]}");
  }

  private static Path run(String variantsYaml, String report) throws Exception {
    Scenario scenario = ScenarioLoader.fromMap(new Yaml().load(String.join("\n",
        "name: kill-one",
        "focusKey: CU",
        variantsYaml,
        "events: [{at: 1, kill: hottest-top:1}]",
        "exit: {stableFor: 1, maxRounds: 4}",
        report)));
    ClusterState state = SpecSource.build(TestClusters.spec("TEST_REPORT", 9, 2, 12, false));
    Path dir = Files.createTempDirectory("helix-sim-report");
    RunOutput output = new RunOutput(dir);
    List<Runner.VariantResult> results = new Runner(scenario, output,
        new PrintStream(new ByteArrayOutputStream(), true, "UTF-8"), DryRunEngine::new, "CU").run(state, 1);
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("toolHelixVersion", "test");
    summary.put("cluster", Json.MAPPER.convertValue(state.getManifest(), new TypeReference<Map<String, Object>>() {
    }));
    Map<String, Object> scenarioSummary = new LinkedHashMap<>();
    scenarioSummary.put("name", scenario.name);
    scenarioSummary.put("mode", scenario.mode);
    scenarioSummary.put("events", Arrays.asList("kill hottest-top:1 (round 1)"));
    scenarioSummary.put("exit", scenario.exit.describe());
    if (scenario.report.capacityLimit != null) {
      scenarioSummary.put("report", Collections.singletonMap("capacityLimit", scenario.report.capacityLimit));
    }
    summary.put("scenario", scenarioSummary);
    summary.put("focusKey", "CU");
    summary.put("capacityKeys", state.getClusterConfig().getInstanceCapacityKeys());
    List<Map<String, Object>> variants = new ArrayList<>();
    for (Runner.VariantResult result : results) {
      Map<String, Object> variant = new LinkedHashMap<>();
      variant.put("name", result.name);
      variant.put("status", result.verdict.status.name());
      variant.put("round", result.verdict.round);
      variant.put("reason", result.verdict.reason);
      variant.put("rounds", result.rounds);
      variant.put("settings", result.settings);
      variant.put("start", result.start);
      variant.put("end", result.end);
      variants.add(variant);
    }
    summary.put("variants", variants);
    output.summary(summary);
    return dir;
  }

  @Test
  public void testMarkdownAndHtml() throws Exception {
    Path dir = run();
    List<Path> written = Reports.render(dir, Arrays.asList("md", "html"));
    Assert.assertEquals(written.size(), 2, written.toString());
    String md = new String(Files.readAllBytes(dir.resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.startsWith("# Helix simulation: kill-one"), md);
    // The summary comes first, the details after it.
    Assert.assertTrue(md.indexOf("## Compared") < md.indexOf("## Details"), md);
    Assert.assertTrue(md.contains("### Pass or fail per alternative"), md);
    Assert.assertTrue(md.contains("| prod | PASS |"), md);
    Assert.assertTrue(md.contains("### Round by round: ts-x4"), md);
    Assert.assertTrue(md.contains("kill hottest-top:1 (round 1)"), md);
    // The busiest-nodes tables show the end: 8 instances serve after the kill (9 at the start).
    String[] hottest = md.split("Busiest serving nodes at the end", -1);
    Assert.assertEquals(hottest.length, 3, md);
    for (int i = 1; i < hottest.length; i++) {
      long rows = Arrays.stream(hottest[i].split("\n\n", 3)[1].split("\n")).filter(l -> l.startsWith("| node")).count();
      Assert.assertEquals(rows, 8L, hottest[i]);
    }
    String html = new String(Files.readAllBytes(dir.resolve("report.html")), StandardCharsets.UTF_8);
    Assert.assertTrue(html.contains("<svg"), "HTML report should contain charts");
    Assert.assertTrue(html.indexOf("class=\"answer") < html.indexOf("<details>"), "details follow the summary");
    Assert.assertFalse(html.contains("<script"), "HTML report must not run scripts");
    Assert.assertFalse(html.matches("(?s).*(src|href)=\"https?://.*"), "HTML report must not load anything");

    // Rendering again from the same raw data gives the same report.
    Reports.render(dir, Arrays.asList("md"));
    Assert.assertEquals(new String(Files.readAllBytes(dir.resolve("report.md")), StandardCharsets.UTF_8), md);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testNotesMaintenanceAndRunLevelStart() throws Exception {
    Path dir = run();
    Map<String, Object> summary = Json.MAPPER.readValue(dir.resolve(RunOutput.RUN_JSON).toFile(),
        new TypeReference<Map<String, Object>>() {
        });
    ((Map<String, Object>) summary.get("cluster")).put("notes",
        Arrays.asList("In maintenance mode at capture (upgrade): the controller moves nothing until it leaves"));
    Map<String, Object> start = new LinkedHashMap<>((Map<String, Object>) ((List<Map<String, Object>>)
        summary.get("variants")).get(0).get("start"));
    start.put("capacity.CU", 4242);
    summary.put("start", start);
    Json.write(dir.resolve(RunOutput.RUN_JSON), summary);
    for (int round : new int[]{5, 6, 8}) {
      Map<String, Object> record = new LinkedHashMap<>();
      record.put("variant", "prod");
      record.put("round", round);
      record.put("notes", Arrays.asList("controller entered maintenance mode"));
      record.put("stats", Collections.singletonMap("maintenance", 1));
      Files.write(dir.resolve(RunOutput.ROUNDS), (Json.compact(record) + "\n").getBytes(StandardCharsets.UTF_8),
          java.nio.file.StandardOpenOption.APPEND);
    }

    Reports.render(dir, Arrays.asList("md"));
    String md = new String(Files.readAllBytes(dir.resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.contains("Notes from the copy:"), md);
    Assert.assertTrue(md.contains("In maintenance mode at capture (upgrade)"), md);
    Assert.assertTrue(md.contains("prod: in maintenance mode in rounds 5-6, 8"), md);
    // The summary says so too, as one of its caveats.
    Assert.assertTrue(md.split("## Details", -1)[0].contains("maintenance mode in rounds 5-6, 8 (prod)"), md);
    Assert.assertTrue(md.contains("prod, round 5: controller entered maintenance mode (3 times)"), md);
    // The start table shows the run's own start stats, not the first variant's.
    String startSection = md.split("### Cluster at the start", -1)[1].split("\n### ", -1)[0];
    Assert.assertTrue(startSection.contains("| CU | 4242 |"), startSection);
  }
  private static final TypeReference<Map<String, Object>> MAP = new TypeReference<Map<String, Object>>() {
  };

  @SuppressWarnings("unchecked")
  private static Map<String, Map<String, Object>> keyNumbers(Map<String, Object> summary) {
    Map<String, Map<String, Object>> tiles = new LinkedHashMap<>();
    for (Map<String, Object> tile : (List<Map<String, Object>>) summary.get("keyNumbers")) {
      tiles.put(tile.get("label").toString().replaceAll(" \\(limit .*\\)$", ""), tile);
    }
    return tiles;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> stats(Map<String, Object> tile) {
    return (Map<String, Object>) tile.get("stats");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testEventsSummaryMatchesTheRounds() throws Exception {
    Path dir = run("variants: {prod: {}}", "report: {perNode: [start, end]}");
    Reports.render(dir, Arrays.asList("md", "html"));
    Map<String, Object> summary = Json.MAPPER.readValue(dir.resolve(RunOutput.SUMMARY_JSON).toFile(), MAP);
    Assert.assertEquals(summary.get("type"), "events");
    Assert.assertEquals(summary.get("badge"), "Passed");

    // The key numbers, recomputed here from rounds.jsonl.
    RunData data = new RunData(dir);
    long worstMissing = 0;
    long leaders = 0;
    long replicas = 0;
    double peak = 0;
    for (Map<String, Object> round : data.rounds.get("prod")) {
      Map<String, Object> stats = data.map(round.get("stats"));
      worstMissing = Math.max(worstMissing, ((Number) stats.get("missingTopState")).longValue());
      if (((Number) round.get("round")).intValue() > 0) {
        leaders += ((Number) stats.get("moves.topState")).longValue();
        replicas = ((Number) stats.get("moves.cumulative")).longValue();
      }
      for (String key : data.capacityKeys()) {
        peak = Math.max(peak, ((Number) stats.get("maxUtil.all." + key)).doubleValue());
      }
    }
    Map<String, Map<String, Object>> tiles = keyNumbers(summary);
    Assert.assertEquals(tiles.keySet(), new java.util.LinkedHashSet<>(Arrays.asList(
        "Partitions without a leader (top state)", "Partitions short of replicas", "Data moved",
        "Leader balance (top state), CU", "Busiest node", "Settled")));
    Assert.assertEquals(((Number) stats(tiles.get("Partitions without a leader (top state)"))
        .get("missingTopState.worst")).longValue(), worstMissing);
    Assert.assertEquals(((Number) stats(tiles.get("Data moved")).get("replicasMoved")).longValue(), replicas);
    Assert.assertEquals(((Number) stats(tiles.get("Data moved")).get("leadersMoved")).longValue(), leaders);
    Assert.assertTrue(leaders > 0, "the killed node held leaders: " + summary);
    double reported = stats(tiles.get("Busiest node")).entrySet().stream()
        .filter(e -> e.getKey().endsWith(".peak")).mapToDouble(e -> ((Number) e.getValue()).doubleValue())
        .findFirst().orElse(-1);
    Assert.assertEquals(reported, peak, 1e-9);
    // Events in the scenario's words, not the instances they expanded to.
    String md = new String(Files.readAllBytes(dir.resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.contains("| 1 | kill hottest-top:1 | " + Plain.num(data.map(data.rounds.get("prod").get(1)
        .get("stats")).get("moves.replicas")) + " |"), md);
    // Without a limit the busiest node is reported as it is, not judged.
    Assert.assertEquals(tiles.get("Busiest node").get("status"), "info");
    List<String> answer = (List<String>) summary.get("answer");
    Assert.assertEquals(answer.get(0), worstMissing == 0 ? "No partition lost its leader (top state)."
        : answer.get(0), answer.toString());
    Assert.assertTrue(answer.get(1).startsWith("Helix moved " + Plain.num(replicas) + " replicas and "
        + Plain.num(leaders) + " leaders"), answer.toString());

    // A limit from the command line marks it; one below the peak is crossed.
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Assert.assertEquals(new org.apache.helix.sim.cli.SimCli(new PrintStream(out, true, "UTF-8"), System.err)
        .execute(new String[]{"report", dir.toString(), "--capacity-limit", "1%"}), 0, out.toString("UTF-8"));
    summary = Json.MAPPER.readValue(dir.resolve(RunOutput.SUMMARY_JSON).toFile(), MAP);
    Assert.assertEquals(((Number) summary.get("capacityLimitPct")).doubleValue(), 1.0);
    Assert.assertEquals(keyNumbers(summary).get("Busiest node").get("status"), "bad");
    Assert.assertEquals(summary.get("status"), "bad");
    Assert.assertTrue(summary.get("answer").toString().contains("above your 1% limit"), summary.toString());
    // And one in the scenario, when the command line gives none.
    Path limited = run("variants: {prod: {}}", "report: {capacityLimit: 1000}");
    Reports.render(limited, Arrays.asList("md"));
    summary = Json.MAPPER.readValue(limited.resolve(RunOutput.SUMMARY_JSON).toFile(), MAP);
    Assert.assertEquals(keyNumbers(summary).get("Busiest node").get("status"), "ok");
    Assert.assertTrue(new String(Files.readAllBytes(limited.resolve("report.md")), StandardCharsets.UTF_8)
        .contains("Busiest node (limit 1,000%)"));
  }

  /** Raw results of a comparison: per variant the leader balance at the start and end, and what moved. */
  private static Path compareRun(double[][] variants) throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-report-compare");
    List<Map<String, Object>> list = new ArrayList<>();
    for (int i = 0; i < variants.length; i++) {
      Map<String, Object> end = new LinkedHashMap<>();
      end.put("skew.top.CU", variants[i][1]);
      end.put("moves.replicas", (long) variants[i][2]);
      end.put("moves.topState", (long) variants[i][3]);
      Map<String, Object> variant = new LinkedHashMap<>();
      variant.put("name", "v" + i);
      variant.put("status", "PASS");
      variant.put("round", 3);
      variant.put("reason", "stable (nothing moved) for 2 rounds");
      variant.put("settings", Collections.singletonMap("clusterConfig", Arrays.asList("change" + i)));
      variant.put("start", Collections.singletonMap("skew.top.CU", variants[i][0]));
      variant.put("end", end);
      list.add(variant);
    }
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("cluster", Collections.singletonMap("cluster", "TEST_COMPARE"));
    Map<String, Object> scenario = new LinkedHashMap<>();
    scenario.put("name", "compare");
    scenario.put("mode", "dry-run");
    summary.put("scenario", scenario);
    summary.put("focusKey", "CU");
    summary.put("capacityKeys", Arrays.asList("CU"));
    summary.put("variants", list);
    Json.write(dir.resolve(RunOutput.RUN_JSON), summary);
    Reports.render(dir, Arrays.asList("md"));
    return dir;
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCompareSummaryHighlightsTheMostEvenLeaderLoad() throws Exception {
    // v1 evens leader load the most; v2 moves the least of the others; v0 changes nothing.
    Path dir = compareRun(new double[][]{{1.4, 1.4, 0, 0}, {1.4, 1.1, 30, 20}, {1.4, 1.3, 0, 9}});
    Map<String, Object> summary = Json.MAPPER.readValue(dir.resolve(RunOutput.SUMMARY_JSON).toFile(), MAP);
    Assert.assertEquals(summary.get("type"), "compare");
    Assert.assertEquals(summary.get("badge"), "3 of 3 passed");
    Map<String, Object> compared = (Map<String, Object>) summary.get("compared");
    Assert.assertEquals(((Number) compared.get("highlightedRow")).intValue(), 1);
    Assert.assertEquals(summary.get("answer"), Arrays.asList(
        "Most even leader (top state) load at the end: v1 (1.40 → 1.10 on CU), moving 30 replicas and 20 leaders.",
        "Least movement among the others that change anything: v2 (0 replicas, 9 leaders; leader balance 1.40 → "
            + "1.30).",
        "No change from the start: v0."));
    // When none is more even than at the start, nothing is highlighted as the best.
    dir = compareRun(new double[][]{{1.4, 1.4, 0, 0}, {1.4, 1.6, 30, 20}});
    summary = Json.MAPPER.readValue(dir.resolve(RunOutput.SUMMARY_JSON).toFile(), MAP);
    Assert.assertEquals(((Number) ((Map<String, Object>) summary.get("compared")).get("highlightedRow")).intValue(), -1);
    Assert.assertEquals(((List<String>) summary.get("answer")).get(0), "None of them makes leader (top state) load "
        + "more even than at the start (1.40 on CU, where 1.0 is even).");
  }

  /** A scale-down whose first failing removal is held up by a replica in ERROR, as raw results. */
  @Test
  @SuppressWarnings("unchecked")
  public void testScaleDownSummaryAndReplicasLeftOnEvacuatingNodes() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-report-search");
    List<Map<String, Object>> left = new ArrayList<>();
    for (int i = 0; i < 40; i++) {
      Map<String, Object> replica = new LinkedHashMap<>();
      replica.put("resource", "db0");
      replica.put("partition", "db0_" + i);
      replica.put("instance", i < 30 ? "node_1" : "node_2");
      replica.put("state", i == 0 ? "ERROR" : "SLAVE");
      if (i == 1) {
        replica.put("peerError", "node_7");
      }
      left.add(replica);
    }
    String reason = "2 replica(s) cannot leave the evacuating instances, which is a drain blocker, not a capacity "
        + "limit: db0_0 on node_1 (ERROR), db0_1 on node_1 (SLAVE; ERROR on node_7)";
    Map<String, Object> failure = new LinkedHashMap<>();
    failure.put("k", 2);
    failure.put("reason", reason);
    failure.put("leftOnEvacuating", left);
    failure.put("drainBlockers", 2);
    Map<String, Object> search = new LinkedHashMap<>();
    search.put("strategy", "mz-balanced");
    search.put("tolerateZoneLoss", "none");
    search.put("tolerateZoneOutage", "none");
    search.put("servingInstances", 6);
    search.put("maxRemovable", 1);
    search.put("removed", Arrays.asList("node_1"));
    search.put("removedPerZone", Collections.singletonMap("z1", 1));
    Map<String, Object> zones = new LinkedHashMap<>();
    zones.put("z0", 2);
    zones.put("z1", 2);
    zones.put("z2", 2);
    search.put("servingPerZoneBefore", zones);
    search.put("firstInfeasible", failure);
    Map<String, Object> none = new LinkedHashMap<>();
    none.put("k", 0);
    none.put("feasible", true);
    search.put("probes", Arrays.asList(none, new LinkedHashMap<>(failure)));
    ((Map<String, Object>) ((List<Object>) search.get("probes")).get(1)).put("feasible", false);
    Map<String, Object> variant = new LinkedHashMap<>();
    variant.put("name", "mz-balanced");
    variant.put("status", "PASS");
    variant.put("round", 2);
    variant.put("reason", "Can remove 1 of 6 serving instances");
    variant.put("settings", new LinkedHashMap<>());
    variant.put("start", Collections.singletonMap("skew.top.CU", 1.2));
    variant.put("end", Collections.singletonMap("skew.top.CU", 1.1));
    variant.put("search", search);
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("cluster", Collections.singletonMap("cluster", "TEST_SEARCH"));
    Map<String, Object> scenario = new LinkedHashMap<>();
    scenario.put("name", "scale-down");
    scenario.put("description", "How many nodes can we remove? Checks placement only.");
    scenario.put("mode", "dry-run");
    scenario.put("search", Collections.singletonMap("removeAs", "evacuate"));
    summary.put("scenario", scenario);
    summary.put("focusKey", "CU");
    summary.put("capacityKeys", Arrays.asList("CU"));
    summary.put("variants", Arrays.asList(variant));
    Json.write(dir.resolve(RunOutput.RUN_JSON), summary);
    // Probe records: separate attempts, not a timeline, so the summary reads balance from start and end only.
    StringBuilder probes = new StringBuilder();
    for (int k = 0; k <= 2; k += 2) {
      Map<String, Object> record = new LinkedHashMap<>();
      record.put("variant", "mz-balanced");
      record.put("round", k / 2 + 1);
      record.put("stats", Collections.singletonMap("skew.top.CU", k == 0 ? 1.2 : 1.5));
      probes.append(Json.compact(record)).append('\n');
    }
    Files.write(dir.resolve(RunOutput.ROUNDS), probes.toString().getBytes(StandardCharsets.UTF_8));

    Reports.render(dir, Arrays.asList("md", "html"));
    String md = new String(Files.readAllBytes(dir.resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.startsWith("# How many nodes can we remove?\n"), md);
    Map<String, Object> json = Json.MAPPER.readValue(dir.resolve(RunOutput.SUMMARY_JSON).toFile(), MAP);
    Assert.assertEquals(json.get("badge"), "Answer: 1 node");
    List<String> answer = (List<String>) json.get("answer");
    Assert.assertEquals(answer.get(0), "You can remove 1 of 6 nodes (z1: 1) and WAGED still places every replica.");
    Assert.assertEquals(answer.get(2), "Removing 2 fails: 2 replicas in ERROR cannot leave the nodes being removed; "
        + "reset or drop them first.");
    Assert.assertEquals(keyNumbers(json).get("What stops one more").get("value"), "replicas in ERROR");
    Assert.assertEquals(keyNumbers(json).get("Leader balance (top state), CU").get("value"), "1.20 → 1.10");
    // One row per node in the report; every replica in the CSV, with both drain blockers marked.
    String file = RunOutput.leftOnEvacuatingFile("mz-balanced");
    Assert.assertTrue(md.contains("| node_1 | 30 | 2 | ERROR 1, SLAVE 29 |"), md);
    Assert.assertTrue(md.contains("| node_2 | 10 | 0 | SLAVE 10 |"), md);
    Assert.assertFalse(md.contains("| db0 | db0_5 |"), "non-blocking replicas are only in the CSV");
    Assert.assertTrue(md.contains("| db0 | db0_1 | node_1 | SLAVE | node_7 |"), md);
    List<String> csv = Files.readAllLines(dir.resolve(file), StandardCharsets.UTF_8);
    Assert.assertEquals(csv.size(), 41);
    Assert.assertEquals(csv.stream().filter(line -> line.endsWith(",yes")).count(), 2L);
    Assert.assertTrue(((List<String>) json.get("files")).contains(file), json.toString());
    // The raw WAGED-side reason stays in the details.
    Assert.assertTrue(md.contains("### Why one more fails, in Helix terms"), md);
    Assert.assertTrue(md.contains(reason.substring(0, 60)), md);
  }

  @Test
  public void testFailureReasonsInPlainWords() {
    // Reasons as the search reports them, from runs on a generated and a copied cluster.
    Plain.Cause outage = Plain.cause("places every replica, but does not ride out an outage of zone z00 (5 instances) "
        + "within the delay window: FAILED_TO_CALCULATE/NO_CANDIDATE_NODE: Unable to find any available candidate "
        + "node for partition db0_49 (resource: db0, cluster: SIM_SMALL); Failure summary: {Node has insufficient "
        + "capacity=4, A fault zone cannot contain more than 1 replica of same partition=10}; blocked by FAULT_ZONE + "
        + "NODE_CAPACITY");
    Assert.assertEquals(outage.where, "with zone z00 down (5 nodes, back within the delay window)");
    Assert.assertEquals(outage.brief, "zone spread and capacity");
    Plain.Cause loss = Plain.cause("places every replica, but not after also losing zone 2 (2 instances): "
        + "FAILED_TO_CALCULATE/CAPACITY_DEFICIT: The cluster 'ESPRESSO_MT1' does not have enough CU capacity for all "
        + "partitions. Total capacity: 287216, Required: 300864, Deficit: 13648");
    Assert.assertEquals(loss.where, "after also losing zone 2 (2 nodes)");
    Assert.assertEquals(loss.plain, "not enough CU: the nodes left have 287,216 and the replicas need 300,864");
    Plain.Cause asIs = Plain.cause("Even before any instance is removed, the cluster cannot lose zone z1 (3 "
        + "instances): only 2 fault zone(s) left for 3 replicas: WAGED places at most one replica of a partition per "
        + "zone, so it places fewer replicas without a rebalance failure; unplaced replicas +96");
    Assert.assertEquals(asIs.where, "after also losing zone z1 (3 nodes)");
    Assert.assertEquals(asIs.brief, "too few zones left");
  }
}
