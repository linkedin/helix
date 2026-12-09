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
    Scenario scenario = ScenarioLoader.fromMap(new Yaml().load(String.join("\n",
        "name: kill-one",
        "focusKey: CU",
        "variants: {prod: {}, ts-x4: {constraintWeights: {TopState: 12}}}",
        "events: [{at: 1, kill: hottest-top:1}]",
        "exit: {stableFor: 1, maxRounds: 4}",
        "report: {perNode: [start, end]}")));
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
    Assert.assertTrue(md.contains("## Verdict"), md);
    Assert.assertTrue(md.contains("| prod | PASS |"), md);
    Assert.assertTrue(md.contains("## Rounds: ts-x4"), md);
    Assert.assertTrue(md.contains("kill hottest-top:1 (round 1)"), md);
    // The hottest-instances tables show the end: 8 instances serve after the kill (9 at the start).
    String[] hottest = md.split("Hottest serving instances at the end", -1);
    Assert.assertEquals(hottest.length, 3, md);
    for (int i = 1; i < hottest.length; i++) {
      long rows = Arrays.stream(hottest[i].split("\n\n", 3)[1].split("\n")).filter(l -> l.startsWith("| node")).count();
      Assert.assertEquals(rows, 8L, hottest[i]);
    }
    String html = new String(Files.readAllBytes(dir.resolve("report.html")), StandardCharsets.UTF_8);
    Assert.assertTrue(html.contains("<svg"), "HTML report should contain charts");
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
    Assert.assertTrue(md.contains("prod, round 5: controller entered maintenance mode (3 times)"), md);
    // The start table shows the run's own start stats, not the first variant's.
    String startSection = md.split("## Cluster at start", -1)[1].split("\n## ", -1)[0];
    Assert.assertTrue(startSection.contains("| CU | 4242 |"), startSection);
  }
}
