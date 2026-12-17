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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.apache.helix.model.InstanceConfig;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cli.SimCli;
import org.apache.helix.sim.cluster.ClusterFolder;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.report.RunData;
import org.apache.helix.sim.scenario.RemovalOrder;
import org.apache.helix.sim.scenario.Scenario;
import org.apache.helix.sim.scenario.ScenarioLoader;
import org.apache.helix.sim.source.SpecSource;
import org.apache.helix.sim.stats.NodeStats;
import org.apache.helix.sim.stats.StatsCollector;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.testng.Assert;
import org.testng.annotations.Test;
import org.yaml.snakeyaml.Yaml;

/**
 * Scale-down search on a cluster whose limits are known: 12 instances of 1000 CU in 3 zones, and 280
 * partitions of 3 replicas at 10 CU each. Fault-zone placement puts one replica of every partition in
 * every zone, so each zone needs 2800 CU (3 instances) and the cluster needs 8400 CU (9 instances).
 * Removing one instance per zone is the most that fits; emptying one zone first stops at one.
 */
public class TestScaleDownSearch {
  private static Map<String, Object> spec(String name) {
    return spec(name, 12, 3);
  }

  private static Map<String, Object> spec(String name, int nodes, int zones) {
    Map<String, Object> cluster = new LinkedHashMap<>();
    cluster.put("name", name);
    cluster.put("capacityKeys", Collections.singletonList("CU"));
    cluster.put("instanceCapacity", TestClusters.map("CU", 1000));
    cluster.put("defaultPartitionWeight", TestClusters.map("CU", 10));
    Map<String, Object> resource = TestClusters.map("count", 4, "prefix", "db", "partitions", 70, "replicas", 3,
        "stateModel", "MasterSlave", "weights", TestClusters.map("CU", 10));
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("cluster", cluster);
    spec.put("instances", Collections.singletonList(TestClusters.map("count", nodes, "prefix", "node", "zones", zones)));
    spec.put("resources", Collections.singletonList(resource));
    spec.put("seed", 5);
    return spec;
  }

  private static Scenario scenario(String yaml) {
    Map<String, Object> map = new Yaml().load(yaml);
    return ScenarioLoader.fromMap(map);
  }

  private static Map<String, Runner.VariantResult> run(ClusterState state, Scenario scenario, Path out)
      throws Exception {
    ByteArrayOutputStream console = new ByteArrayOutputStream();
    Runner runner = new Runner(scenario, new RunOutput(out), new PrintStream(console, true, "UTF-8"),
        DryRunEngine::new, "CU");
    Map<String, Runner.VariantResult> results = new LinkedHashMap<>();
    for (Runner.VariantResult result : runner.run(state, 3)) {
      results.put(result.name, result);
    }
    return results;
  }

  @Test
  public void testRemovalOrders() throws Exception {
    ClusterState state = SpecSource.build(spec("TEST_ORDER"));
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, NodeStats> nodes = collector.nodes(state.getServedLayout());
    List<String> all = new ArrayList<>(nodes.keySet());
    Random random = new Random(1);

    List<String> balanced = RemovalOrder.order(RemovalOrder.Strategy.MZ_BALANCED, all, nodes, "CU", random);
    Assert.assertEquals(new HashSet<>(balanced), new HashSet<>(all));
    for (int k = 3; k <= all.size(); k += 3) {
      Map<String, Integer> perZone = RemovalOrder.countByZone(balanced.subList(0, k), nodes);
      Assert.assertEquals(perZone, TestClusters.map("z00", k / 3, "z01", k / 3, "z02", k / 3), "after " + k);
    }

    List<String> single = RemovalOrder.order(RemovalOrder.Strategy.MZ_SINGLE, all, nodes, "CU", random);
    Assert.assertEquals(RemovalOrder.countByZone(single.subList(0, 4), nodes).size(), 1, single.toString());

    // The tightest order empties one zone before touching the next.
    List<String> tightest = RemovalOrder.order(RemovalOrder.Strategy.MZ_TIGHTEST, all, nodes, "CU", random);
    Assert.assertEquals(new HashSet<>(tightest), new HashSet<>(all));
    for (int k = 4; k <= all.size(); k += 4) {
      Assert.assertEquals(RemovalOrder.countByZone(tightest.subList(k - 4, k), nodes).size(), 1, tightest.toString());
    }

    List<String> least = RemovalOrder.order(RemovalOrder.Strategy.LEAST_LOADED, all, nodes, "CU", random);
    for (int i = 1; i < least.size(); i++) {
      Assert.assertTrue(nodes.get(least.get(i - 1)).allUtil("CU") <= nodes.get(least.get(i)).allUtil("CU"));
    }
    List<String> most = RemovalOrder.order(RemovalOrder.Strategy.MOST_LOADED, all, nodes, "CU", random);
    for (int i = 1; i < most.size(); i++) {
      Assert.assertTrue(nodes.get(most.get(i - 1)).allUtil("CU") >= nodes.get(most.get(i)).allUtil("CU"));
    }
    List<String> zones = new ArrayList<>(Arrays.asList("10", "2", "0", "1", "z10", "z2", "z01", "z1"));
    zones.sort(RemovalOrder.ZONE_ORDER);
    Assert.assertEquals(zones, Arrays.asList("0", "1", "2", "10", "z01", "z1", "z2", "z10"));
    Assert.assertEquals(RemovalOrder.Strategy.parse("mz-balanced"), RemovalOrder.Strategy.MZ_BALANCED);
    Assert.assertEquals(RemovalOrder.Strategy.MZ_SINGLE.label(), "mz-single");
  }

  @Test
  public void testFlattenOrderShrinksTheLargestZonesFirst() throws Exception {
    // Zones of 8, 4, 4, 4, 4 and 4 instances of 1,000 CU, 17,400 CU of replicas, loads spread evenly.
    // Surviving the loss of the largest zone needs 18 instances outside it. Flattening takes 4 from the
    // 8-instance zone first, then one from each zone: 6 removed leaves 22, the largest zone 4. Keeping
    // zones even spreads removals over all zones, so the 8-instance zone stays the largest and fewer go.
    ClusterState state = SpecSource.build(flattenSpec());
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, NodeStats> nodes = collector.nodes(state.getServedLayout());
    List<String> flatten = RemovalOrder.order(RemovalOrder.Strategy.MZ_FLATTEN, new ArrayList<>(nodes.keySet()),
        nodes, "CU", new Random(1));
    Assert.assertEquals(RemovalOrder.countByZone(flatten.subList(0, 4), nodes), TestClusters.map("z00", 4),
        "the 8-instance zone shrinks to the size of the others first: " + flatten);
    Map<String, Integer> next = RemovalOrder.countByZone(flatten.subList(4, 10), nodes);
    Assert.assertEquals(next.size(), 6, "then one from every zone: " + next);
    Assert.assertEquals(RemovalOrder.Strategy.parse("mz-flatten").label(), "mz-flatten");

    Scenario scenario = scenario(String.join("\n",
        "name: flatten",
        "search:",
        "  removeNodes: {strategy: mz-balanced, as: delete}",
        "  tolerateZoneLoss: largest",
        "variants:",
        "  balanced: {}",
        "  tightest: {searchStrategy: mz-tightest}",
        "  flatten: {searchStrategy: mz-flatten}"));
    Map<String, Runner.VariantResult> results = run(state, scenario, Files.createTempDirectory("helix-sim-flat"));
    Runner.VariantResult flat = results.get("flatten");
    Assert.assertEquals(flat.search.get("strategy"), "mz-flatten");
    Assert.assertEquals(flat.search.get("maxRemovable"), 6, flat.search.toString());
    Assert.assertEquals(((Map<?, ?>) flat.search.get("removedPerZone")).get("z00"), 4, flat.search.toString());
    for (String other : Arrays.asList("balanced", "tightest")) {
      int removable = (Integer) results.get(other).search.get("maxRemovable");
      Assert.assertTrue(removable < 6, other + " keeps a larger zone: " + results.get(other).search);
    }
  }

  private static Map<String, Object> flattenSpec() {
    Map<String, Object> cluster = new LinkedHashMap<>();
    cluster.put("name", "TEST_FLATTEN");
    cluster.put("capacityKeys", Collections.singletonList("CU"));
    cluster.put("instanceCapacity", TestClusters.map("CU", 1000));
    cluster.put("defaultPartitionWeight", TestClusters.map("CU", 10));
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("cluster", cluster);
    spec.put("instances", Arrays.asList(TestClusters.map("count", 24, "prefix", "node", "zones", 6),
        TestClusters.map("count", 4, "prefix", "more", "zones", 1)));
    spec.put("resources", Collections.singletonList(TestClusters.map("count", 5, "prefix", "db", "partitions", 116,
        "replicas", 3, "stateModel", "MasterSlave", "weights", TestClusters.map("CU", 10))));
    spec.put("seed", 5);
    return spec;
  }

  @Test
  public void testBinarySearchKeepsZonesEven() throws Exception {
    ClusterState state = SpecSource.build(spec("TEST_SCALE"));
    Scenario scenario = scenario(String.join("\n",
        "name: scale",
        "search:",
        "  removeNodes: {strategy: mz-balanced, method: binary}",
        "variants:",
        "  balanced: {}",
        "  single:",
        "    searchStrategy: mz-single",
        "  least:",
        "    searchStrategy: least-loaded"));
    Path out = Files.createTempDirectory("helix-sim-scale");
    Map<String, Runner.VariantResult> results = run(state, scenario, out);

    Runner.VariantResult balanced = results.get("balanced");
    Assert.assertEquals(balanced.verdict.status, Verdict.Status.PASS, balanced.verdict.toString());
    Assert.assertEquals(balanced.search.get("servingInstances"), 12);
    Assert.assertEquals(balanced.search.get("maxRemovable"), 3, balanced.search.toString());
    Assert.assertEquals(balanced.search.get("removedPerZone"), TestClusters.map("z00", 1, "z01", 1, "z02", 1));
    Assert.assertEquals(balanced.search.get("removedFromEveryZone"), 1);
    @SuppressWarnings("unchecked")
    Map<String, Object> balancedFailure = (Map<String, Object>) balanced.search.get("firstInfeasible");
    Assert.assertEquals(balancedFailure.get("k"), 4, balanced.search.toString());
    Assert.assertTrue(balanced.verdict.reason.contains("Can remove 3 of 12"), balanced.verdict.reason);
    Assert.assertEquals(balanced.end.get("underReplicated"), 0);

    Runner.VariantResult single = results.get("single");
    Assert.assertEquals(single.verdict.status, Verdict.Status.PASS, single.verdict.toString());
    Assert.assertEquals(single.search.get("maxRemovable"), 1, single.search.toString());
    @SuppressWarnings("unchecked")
    Map<String, Object> singleFailure = (Map<String, Object>) single.search.get("firstInfeasible");
    Assert.assertEquals(singleFailure.get("k"), 2, single.search.toString());
    // The emptied zone is out of capacity and every other zone already holds a replica.
    @SuppressWarnings("unchecked")
    Map<String, Long> blocking = (Map<String, Long>) singleFailure.get("blocking");
    Assert.assertTrue(blocking.containsKey("FAULT_ZONE"), singleFailure.toString());
    Assert.assertTrue(blocking.containsKey("NODE_CAPACITY"), singleFailure.toString());

    int least = (Integer) results.get("least").search.get("maxRemovable");
    Assert.assertTrue(least >= 1 && least <= 3, results.get("least").search.toString());

    // The start and every probe are round records, and the best probe has a per-node file.
    long records = Files.readAllLines(out.resolve(RunOutput.ROUNDS), StandardCharsets.UTF_8).stream()
        .filter(line -> line.contains("\"variant\":\"balanced\"")).count();
    Assert.assertEquals(records, balanced.rounds + 1);
    Assert.assertTrue(Files.exists(out.resolve(RunOutput.nodesFile("balanced", balanced.rounds))));
  }

  @Test
  public void testLinearSearchAndRequiredCount() throws Exception {
    ClusterState state = SpecSource.build(spec("TEST_SCALE_LINEAR"));
    Scenario scenario = scenario(String.join("\n",
        "name: scale-linear",
        "search:",
        "  removeNodes: {strategy: mz-single, method: linear, step: 1, max: 6}",
        "  requireAtLeast: 2",
        "variants:",
        "  single: {}"));
    Runner.VariantResult result = run(state, scenario, Files.createTempDirectory("helix-sim-linear")).get("single");
    Assert.assertEquals(result.search.get("maxRemovable"), 1, result.search.toString());
    // Linear: probes 0, 1 and 2 (the first failure).
    Assert.assertEquals(result.rounds, 3, result.search.toString());
    Assert.assertEquals(result.verdict.status, Verdict.Status.FAIL, result.verdict.toString());
    Assert.assertTrue(result.verdict.reason.contains("needs at least 2"), result.verdict.reason);
  }

  @Test
  public void testZoneLossTolerance() throws Exception {
    // 15 instances in 5 zones: 15000 CU for 8400 CU of replicas. Losing the largest zone on top of the
    // removal must still leave 8400 CU: with 3 removed the zones are 2,2,2,3,3 instances (9000 CU left
    // after losing a zone of 3); with 4 removed only 8000 CU would be left.
    ClusterState state = SpecSource.build(spec("TEST_ZONE_LOSS", 15, 5));
    Scenario scenario = scenario(String.join("\n",
        "name: zone-loss",
        "search:",
        "  removeNodes: {strategy: mz-balanced}",
        "variants:",
        "  plain: {}",
        "  survive:",
        "    tolerateZoneLoss: largest"));
    Map<String, Runner.VariantResult> results = run(state, scenario, Files.createTempDirectory("helix-sim-zl"));
    Runner.VariantResult survive = results.get("survive");
    Assert.assertEquals(survive.verdict.status, Verdict.Status.PASS, survive.verdict.toString());
    Assert.assertEquals(survive.search.get("maxRemovable"), 3, survive.search.toString());
    Assert.assertEquals(survive.search.get("tolerateZoneLoss"), "largest");
    @SuppressWarnings("unchecked")
    Map<String, Object> failure = (Map<String, Object>) survive.search.get("firstInfeasible");
    Assert.assertEquals(failure.get("k"), 4, survive.search.toString());
    Assert.assertNotNull(failure.get("lostZone"), failure.toString());
    Assert.assertTrue(failure.get("reason").toString().contains("losing zone"), failure.toString());
    int plain = (Integer) results.get("plain").search.get("maxRemovable");
    Assert.assertTrue(plain > 3, results.get("plain").search.toString());

    // With as many zones as replicas, losing any zone leaves replicas without a zone: WAGED places
    // fewer replicas without failing, and the search reports it before removing anything.
    Runner.VariantResult threeZones = run(SpecSource.build(spec("TEST_ZONE_LOSS_3")), scenario(String.join("\n",
        "name: zone-loss-3",
        "search: {tolerateZoneLoss: every}",
        "variants:",
        "  survive: {}")), Files.createTempDirectory("helix-sim-zl3")).get("survive");
    Assert.assertEquals(threeZones.verdict.status, Verdict.Status.FAIL, threeZones.verdict.toString());
    Assert.assertTrue(threeZones.verdict.reason.contains("cannot lose zone"), threeZones.verdict.reason);
    Assert.assertTrue(threeZones.verdict.reason.contains("2 fault zone(s) left for 3 replicas"),
        threeZones.verdict.reason);
  }

  @Test
  public void testWithoutTopologyAwarenessZonesDoNotLimit() throws Exception {
    // Without topology awareness WAGED treats each instance as its own fault zone, so emptying one
    // domain zone is as good as any other removal: capacity alone allows 3.
    ClusterState state = SpecSource.build(spec("TEST_NO_TOPOLOGY"));
    Scenario scenario = scenario(String.join("\n",
        "name: no-topology",
        "clusterConfig: {topologyAwareEnabled: false}",
        "search:",
        "  removeNodes: {strategy: mz-single}",
        "  tolerateZoneLoss: largest",
        "  feasibleIf: \"rebalanceFailures == 0 and unplacedReplicas.added == 0 and maxUtil.all.CU <= 90\"",
        "variants:",
        "  single: {}"));
    Runner.VariantResult result = run(state, scenario, Files.createTempDirectory("helix-sim-nt")).get("single");
    Assert.assertEquals(result.verdict.status, Verdict.Status.PASS, result.verdict.toString());
    Assert.assertEquals(result.search.get("tolerateZoneLoss"), "none", result.search.toString());
    Assert.assertNotNull(result.search.get("note"));
    // 90% caps it below the capacity bound; the reason must not blame fault zones.
    Assert.assertTrue((Integer) result.search.get("maxRemovable") < 3, result.search.toString());
    Assert.assertFalse(result.verdict.reason.contains("fault zone"), result.verdict.reason);
  }

  @Test
  public void testWorstCaseOrderOnUnevenZones() throws Exception {
    // Zones of 10, 8 and 6 instances of 10,000 CU; with 3 replicas every zone holds one replica of each
    // of the 768 partitions (46,080 CU). Balanced removal reaches 9 (5/3/1). The tightest order takes
    // from the 6-instance zone, which can lose only one instance.
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("cluster", TestClusters.map("name", "TEST_UNEVEN", "capacityKeys", Collections.singletonList("CU"),
        "instanceCapacity", TestClusters.map("CU", 10000), "defaultPartitionWeight", TestClusters.map("CU", 60)));
    spec.put("instances", Arrays.asList(TestClusters.map("count", 18, "prefix", "node", "zones", 3),
        TestClusters.map("count", 4, "prefix", "more", "zones", 2), TestClusters.map("count", 2, "prefix", "extra",
            "zones", 1)));
    spec.put("resources", Collections.singletonList(TestClusters.map("count", 6, "prefix", "db", "partitions", 128,
        "replicas", 3, "stateModel", "MasterSlave", "weights", TestClusters.map("CU", 60))));
    spec.put("seed", 3);
    Scenario scenario = ScenarioLoader.load("preset:scale-down-worst-case");
    scenario.variants.keySet().retainAll(Arrays.asList("mz-balanced", "mz-tightest", "random-1"));
    Map<String, Runner.VariantResult> results =
        run(SpecSource.build(spec), scenario, Files.createTempDirectory("helix-sim-worst"));
    Assert.assertEquals(results.get("mz-balanced").search.get("maxRemovable"), 9);
    Runner.VariantResult tightest = results.get("mz-tightest");
    Assert.assertEquals(tightest.search.get("maxRemovable"), 1, tightest.search.toString());
    Assert.assertEquals(tightest.search.get("removedPerZone"), TestClusters.map("z02", 1));
    Assert.assertEquals(results.get("random-1").search.get("seed"), 1L);
    int random = (Integer) results.get("random-1").search.get("maxRemovable");
    Assert.assertTrue(random >= 1 && random <= 9, results.get("random-1").search.toString());
  }

  @Test
  public void testZoneOutageWithinTheDelayWindow() throws Exception {
    // 15 instances of 1,000 CU in 5 zones of 3; 8,400 CU of replicas. Plain removal allows 6 and
    // surviving the loss of a whole zone allows 3 (15 - k - 3 >= 9 instances).
    Scenario scenario = scenario(String.join("\n",
        "name: zone-outage",
        "search:",
        "  removeNodes: {strategy: mz-balanced}",
        "  tolerateZoneOutage: largest",
        "variants:",
        "  outage: {}"));
    // MIN_ACTIVE_REPLICAS 2: a zone outage leaves 2 of 3 replicas up, WAGED adds nothing, so the
    // outage costs no capacity and the answer stays at 6.
    Runner.VariantResult minTwo = run(SpecSource.build(outageSpec("TEST_OUTAGE_MIN2", 2, true)), scenario,
        Files.createTempDirectory("helix-sim-outage")).get("outage");
    Assert.assertEquals(minTwo.search.get("maxRemovable"), 6, minTwo.search.toString());
    Assert.assertEquals(minTwo.search.get("tolerateZoneOutage"), "largest");
    // Default MIN_ACTIVE_REPLICAS (all 3): WAGED adds a temporary replica for every partition of the down
    // zone, which needs the same room as losing the zone.
    Runner.VariantResult minAll = run(SpecSource.build(outageSpec("TEST_OUTAGE_MIN3", -1, true)), scenario,
        Files.createTempDirectory("helix-sim-outage")).get("outage");
    Assert.assertEquals(minAll.search.get("maxRemovable"), 3, minAll.search.toString());
    @SuppressWarnings("unchecked")
    Map<String, Object> failure = (Map<String, Object>) minAll.search.get("firstInfeasible");
    Assert.assertTrue(failure.get("reason").toString().contains("within the delay window"), failure.toString());
    // Only asking that every partition keeps a replica up: WAGED fails to add the temporary replicas
    // beyond 3, but 2 of 3 replicas stay up, so the answer is the plain 6.
    Scenario serving = scenario(String.join("\n",
        "name: zone-outage-serving",
        "search:",
        "  removeNodes: {strategy: mz-balanced}",
        "  tolerateZoneOutage: largest",
        "variants:",
        "  outage: {outageFeasibleIf: \"noLiveReplica.added == 0\"}"));
    Runner.VariantResult servingAll = run(SpecSource.build(outageSpec("TEST_OUTAGE_SERVING", -1, true)), serving,
        Files.createTempDirectory("helix-sim-outage")).get("outage");
    Assert.assertEquals(servingAll.search.get("maxRemovable"), 6, servingAll.search.toString());
    Assert.assertEquals(servingAll.search.get("outageCriterion"), "serving");
    // Without delayed rebalance WAGED tries to re-place the zone's replicas at once and fails beyond 3,
    // but with 2 of 3 as the minimum every partition still has 2 replicas serving: 6 by default, 3 when
    // WAGED must not fail either.
    Runner.VariantResult noDelay = run(SpecSource.build(outageSpec("TEST_OUTAGE_NODELAY", 2, false)), scenario,
        Files.createTempDirectory("helix-sim-outage")).get("outage");
    Assert.assertEquals(noDelay.search.get("maxRemovable"), 6, noDelay.search.toString());
    Scenario strict = scenario(String.join("\n",
        "name: zone-outage-strict",
        "search:",
        "  removeNodes: {strategy: mz-balanced}",
        "  tolerateZoneOutage: largest",
        "  outageFeasibleIf: \"rebalanceFailures == 0 and belowMinActive.added == 0 and noLiveReplica.added == 0\"",
        "variants:",
        "  outage: {}"));
    Runner.VariantResult noDelayStrict = run(SpecSource.build(outageSpec("TEST_OUTAGE_NODELAY_STRICT", 2, false)),
        strict, Files.createTempDirectory("helix-sim-outage")).get("outage");
    Assert.assertEquals(noDelayStrict.search.get("maxRemovable"), 3, noDelayStrict.search.toString());
    Assert.assertEquals(noDelayStrict.search.get("outageCriterion"), "custom");
  }

  @Test
  public void testZoneOutageOnEveryZone() throws Exception {
    // As in testZoneOutageWithinTheDelayWindow (MIN_ACTIVE_REPLICAS 2: 6 removable), but each feasible
    // probe takes every zone down in turn, not only the largest.
    Scenario scenario = scenario(String.join("\n",
        "name: zone-outage-every",
        "search:",
        "  removeNodes: {strategy: mz-balanced}",
        "  tolerateZoneOutage: every",
        "variants:",
        "  outage: {}"));
    Runner.VariantResult result = run(SpecSource.build(outageSpec("TEST_OUTAGE_EVERY", 2, true)), scenario,
        Files.createTempDirectory("helix-sim-outage")).get("outage");
    Assert.assertEquals(result.search.get("maxRemovable"), 6, result.search.toString());
    Assert.assertEquals(result.end.get("zoneOutage.checked"), 5, result.end.toString());
  }

  @Test
  public void testRemovalOrdersWithoutCapacityKeys() throws Exception {
    // No capacity keys: zones compare by instance count and instances by replica count. 7 instances in
    // 3 zones, so one zone has 3.
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_ORDER_COUNTS", 7, false,
        TestClusters.map("name", "crush", "partitions", 12, "replicas", 3, "rebalancer", "delayed-auto",
            "strategy", "crush-ed")));
    Map<String, NodeStats> nodes = new StatsCollector(state, null).nodes(state.getServedLayout());
    List<String> all = new ArrayList<>(nodes.keySet());
    for (RemovalOrder.Strategy strategy : RemovalOrder.Strategy.values()) {
      List<String> order = RemovalOrder.order(strategy, all, nodes, null, new Random(1));
      Assert.assertEquals(new HashSet<>(order), new HashSet<>(all), strategy.label());
    }
    Map<String, Integer> sizes = RemovalOrder.countByZone(all, nodes);
    String largest = java.util.Collections.max(sizes.keySet(), java.util.Comparator.comparingInt(sizes::get));
    Assert.assertEquals(sizes.get(largest).intValue(), 3, sizes.toString());
    List<String> flatten = RemovalOrder.order(RemovalOrder.Strategy.MZ_FLATTEN, all, nodes, null, new Random(1));
    Assert.assertEquals(RemovalOrder.zone(nodes, flatten.get(0)), largest, flatten.toString());
    // The balanced order always takes from a zone with the most instances left.
    List<String> balanced = RemovalOrder.order(RemovalOrder.Strategy.MZ_BALANCED, all, nodes, null, new Random(1));
    for (int k = 0; k <= balanced.size(); k++) {
      Map<String, Integer> removed = RemovalOrder.countByZone(balanced.subList(0, k), nodes);
      List<Integer> left = new ArrayList<>();
      sizes.forEach((zone, size) -> left.add(size - removed.getOrDefault(zone, 0)));
      Assert.assertTrue(java.util.Collections.max(left) - java.util.Collections.min(left) <= 1,
          "after " + k + ": " + left + " " + balanced);
    }
  }

  private static Map<String, Object> outageSpec(String name, int minActive, boolean delay) {
    Map<String, Object> spec = spec(name, 15, 5);
    @SuppressWarnings("unchecked")
    Map<String, Object> cluster = (Map<String, Object>) spec.get("cluster");
    if (delay) {
      cluster.put("delayRebalance", TestClusters.map("enabled", true, "time", "1h"));
    }
    if (minActive > 0) {
      @SuppressWarnings("unchecked")
      Map<String, Object> resource = ((List<Map<String, Object>>) spec.get("resources")).get(0);
      resource.put("minActiveReplicas", minActive);
    }
    return spec;
  }

  @Test
  public void testEvacuationKeepsReplicasServingUntilTheyMove() throws Exception {
    // EVACUATE keeps the old replicas serving until their replacements are up (n + 1), then drops them.
    ClusterState state = SpecSource.build(spec("TEST_EVACUATE"));
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new org.apache.helix.sim.engine.EngineSettings());
      long before = hosted(engine.state().getServedLayout(), "node_00");
      Assert.assertTrue(before > 0);
      org.apache.helix.sim.engine.StateOps.setOperation(engine.state(), "node_00",
          org.apache.helix.constants.InstanceConstants.InstanceOperation.EVACUATE);
      engine.runRound(1);
      // Replacements are placed, and the evacuating instance still serves every replica it had.
      Assert.assertEquals(hosted(engine.state().getServedLayout(), "node_00"), before);
      long left = before;
      for (int round = 2; round <= 10 && left > 0; round++) {
        StatsCollector collector = new StatsCollector(engine.state(), "CU");
        Map<String, Object> stats = collector.stats(engine.state().getServedLayout(), null, null,
            collector.nodes(engine.state().getServedLayout()));
        // Every partition keeps all its replicas and a top state on the other instances throughout.
        Assert.assertEquals(stats.get("underReplicated"), 0, "round " + round);
        Assert.assertEquals(stats.get("missingTopState"), 0, "round " + round);
        engine.runRound(round);
        long now = hosted(engine.state().getServedLayout(), "node_00");
        Assert.assertTrue(now <= left, "round " + round);
        left = now;
      }
      // Once a replacement is up, the evacuating instance's replica is dropped; top states hand off first.
      Assert.assertEquals(left, 0L);
    }

    // The search evacuates by default and gives the same answer as deleting.
    Map<String, Runner.VariantResult> results = run(SpecSource.build(spec("TEST_EVACUATE_SEARCH")), scenario(
        String.join("\n",
            "name: evacuate-or-delete",
            "search: {removeNodes: {strategy: mz-balanced}}",
            "variants:",
            "  evacuate: {}")), Files.createTempDirectory("helix-sim-evac"));
    Map<String, Runner.VariantResult> deleted = run(SpecSource.build(spec("TEST_DELETE_SEARCH")), scenario(
        String.join("\n",
            "name: evacuate-or-delete",
            "search: {removeNodes: {strategy: mz-balanced, as: delete}}",
            "variants:",
            "  delete: {}")), Files.createTempDirectory("helix-sim-del"));
    Runner.VariantResult evacuate = results.get("evacuate");
    Assert.assertEquals(evacuate.search.get("maxRemovable"), 3, evacuate.search.toString());
    Assert.assertEquals(deleted.get("delete").search.get("maxRemovable"), 3);
    Assert.assertEquals(number(evacuate.end.get("evacuationStuck")), 0L);
    Assert.assertTrue(number(evacuate.end.get("evacuation.rounds")) >= 2, evacuate.end.toString());
  }

  @Test
  public void testEvacuationBatchesAndDownInstances() throws Exception {
    // 15 instances in 5 zones, one of them down within its delay window, and at most 4 instances unable
    // to take replicas: evacuations run 3 at a time (4 minus the down one). WAGED gives some replacements
    // to the down instance, which cannot take them, so the evacuation waits out the window; after it the
    // down instance's capacity is gone, so 5 can be removed (9 live instances for 8,400 CU).
    Map<String, Object> spec = outageSpec("TEST_EVAC_BATCHES", 2, true);
    @SuppressWarnings("unchecked")
    Map<String, Object> cluster = (Map<String, Object>) spec.get("cluster");
    cluster.put("maxOfflineInstancesAllowed", 4);
    spec.put("liveness", TestClusters.map("down", 1));
    Runner.VariantResult result = run(SpecSource.build(spec), scenario(String.join("\n",
        "name: evacuate-batches",
        "search: {removeNodes: {strategy: mz-balanced}}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-batches")).get("plan");
    Assert.assertEquals(result.search.get("maxRemovable"), 5, result.search.toString());
    Assert.assertEquals(number(result.end.get("evacuation.batchSize")), 3L, result.end.toString());
    Assert.assertEquals(number(result.end.get("evacuation.batches")), 2L);
    Assert.assertEquals(number(result.end.get("evacuation.waitedForDelayWindow")), 1L);
    Assert.assertEquals(number(result.end.get("evacuation.maintenance")), 0L);
  }

  private static long hosted(Map<String, Map<String, Map<String, String>>> layout, String instance) {
    long count = 0;
    for (Map<String, Map<String, String>> partitions : layout.values()) {
      for (Map<String, String> replicas : partitions.values()) {
        String state = replicas.get(instance);
        if (state != null && !"OFFLINE".equals(state) && !"DROPPED".equals(state)) {
          count++;
        }
      }
    }
    return count;
  }

  private static long number(Object value) {
    return value instanceof Number ? ((Number) value).longValue() : -1;
  }

  @Test
  public void testRemovingNonServingInstances() throws Exception {
    Map<String, Object> spec = spec("TEST_NON_SERVING");
    spec.put("liveness", TestClusters.map("disabled", 1));
    ClusterState state = SpecSource.build(spec);
    Scenario scenario = scenario(String.join("\n",
        "name: non-serving",
        "search: {nonServing: remove}",
        "variants:",
        "  balanced: {}"));
    Runner.VariantResult result = run(state, scenario, Files.createTempDirectory("helix-sim-ns")).get("balanced");
    Assert.assertEquals(result.search.get("servingInstances"), 11, result.search.toString());
    Assert.assertEquals(result.search.get("nonServingInstances"), 1);
    Assert.assertEquals(result.search.get("nonServing"), "removed");
    // Without the disabled instance 11 hold 11,000 CU for 8,400: 2 can go. Brought back up, 3 can.
    Assert.assertEquals(result.search.get("maxRemovable"), 2, result.search.toString());
    Runner.VariantResult revived = run(SpecSource.build(spec), scenario(String.join("\n",
        "name: non-serving-revive",
        "search: {nonServing: revive}",
        "variants:",
        "  balanced: {}")), Files.createTempDirectory("helix-sim-ns")).get("balanced");
    Assert.assertEquals(revived.search.get("nonServing"), "revived");
    Assert.assertEquals(revived.search.get("maxRemovable"), 3, revived.search.toString());
  }

  @Test
  public void testWindowRevivesOnlyInstancesWagedExpectsBack() throws Exception {
    Map<String, Object> spec = spec("TEST_WINDOW");
    spec.put("liveness", TestClusters.map("disabled", 2));
    ClusterState state = SpecSource.build(spec);
    List<String> down = new ArrayList<>();
    for (String instance : state.getInstanceNames()) {
      if (!state.getInstanceConfig(instance).getInstanceEnabled()) {
        down.add(instance);
      }
    }
    Assert.assertEquals(down.size(), 2);
    // WAGED keeps replicas on an instance down within the delay window: give the first some.
    String back = down.get(0);
    int moved = 0;
    for (Map<String, Map<String, String>> partitions : state.getBestPossible().values()) {
      for (Map<String, String> replicas : partitions.values()) {
        String slave = replicas.entrySet().stream().filter(e -> "SLAVE".equals(e.getValue()))
            .map(Map.Entry::getKey).findFirst().orElse(null);
        if (moved < 20 && slave != null && !replicas.containsKey(back)) {
          replicas.remove(slave);
          replicas.put(back, "SLAVE");
          moved++;
        }
      }
    }
    Assert.assertEquals(ScaleDownSearch.assignedInstances(state).contains(back), true);
    Assert.assertEquals(ScaleDownSearch.assignedInstances(state).contains(down.get(1)), false);
    Runner.VariantResult result = run(state, scenario(String.join("\n",
        "name: non-serving-window",
        "search: {nonServing: window}",
        "variants:",
        "  balanced: {}")), Files.createTempDirectory("helix-sim-ns")).get("balanced");
    Assert.assertEquals(result.search.get("nonServing"), "window: 1 revived, 1 removed");
    Assert.assertEquals(result.search.get("nonServingRevived"), Collections.singletonList(back));
    Assert.assertEquals(result.search.get("nonServingRemoved"), Collections.singletonList(down.get(1)));
    // 11 instances: the zone that lost one has none to spare, the other two one each.
    Assert.assertEquals(result.search.get("maxRemovable"), 2, result.search.toString());
  }

  @Test
  public void testNonServingWithoutASavedAssignmentAndOtherOperations() throws Exception {
    // A helix-rest copy has no best possible: one controller round tells which down instances WAGED still
    // counts on (both disabled ones, within the one-hour window). An evacuating instance keeps its operation.
    Map<String, Object> spec = spec("TEST_WINDOW_REST");
    @SuppressWarnings("unchecked")
    Map<String, Object> cluster = (Map<String, Object>) spec.get("cluster");
    cluster.put("delayRebalance", TestClusters.map("enabled", true, "time", "1h"));
    ClusterState state = SpecSource.build(spec);
    state.setBestPossible(null);
    state.setBaseline(null);
    // Disabled just now, with their replicas: within the delay window WAGED keeps them.
    List<String> disabled = Arrays.asList("node_01", "node_02");
    for (String instance : disabled) {
      org.apache.helix.sim.engine.StateOps.setOperation(state, instance,
          org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE);
    }
    String evacuating = "node_03";
    org.apache.helix.sim.engine.StateOps.setOperation(state, evacuating,
        org.apache.helix.constants.InstanceConstants.InstanceOperation.EVACUATE);
    Runner.VariantResult window = run(state, scenario(String.join("\n",
        "name: window-rest",
        "search: {nonServing: window}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-ns")).get("plan");
    Assert.assertEquals(window.search.get("nonServingRevived"), disabled, window.search.toString());
    Assert.assertEquals(window.search.get("nonServingRemoved"), Collections.emptyList());
    Runner.VariantResult revive = run(state, scenario(String.join("\n",
        "name: revive",
        "search: {nonServing: revive}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-ns")).get("plan");
    Assert.assertEquals(revive.search.get("nonServingRevived"), disabled, revive.search.toString());
  }

  @Test
  public void testRemovalOrderSelectorsInEvents() throws Exception {
    ClusterState state = SpecSource.build(spec("TEST_SELECTOR"));
    Scenario scenario = scenario(String.join("\n",
        "name: remove-balanced",
        "variants:",
        "  a: {}",
        "events:",
        "  - at: 1",
        "    removeNode: mz-balanced:3",
        "exit:",
        "  maxRounds: 2"));
    ByteArrayOutputStream console = new ByteArrayOutputStream();
    Runner runner = new Runner(scenario, new RunOutput(Files.createTempDirectory("helix-sim-sel")),
        new PrintStream(console, true, "UTF-8"), DryRunEngine::new, "CU");
    Runner.VariantResult result = runner.run(state, 1).get(0);
    Assert.assertEquals(result.verdict.status, Verdict.Status.PASS, result.verdict.toString());
    String log = new String(console.toByteArray(), StandardCharsets.UTF_8);
    Set<String> zones = new HashSet<>();
    java.util.regex.Matcher matcher = java.util.regex.Pattern.compile("removeNode node_(\\d+)").matcher(log);
    int removed = 0;
    while (matcher.find()) {
      removed++;
      zones.add("z0" + (Integer.parseInt(matcher.group(1)) % 3));
    }
    Assert.assertEquals(removed, 3, log);
    Assert.assertEquals(zones.size(), 3, "one instance from each zone: " + log);
    Assert.assertEquals(result.end.get("nodes.total"), 9);
  }

  @Test
  public void testEnableClearsAutomatedDisable() throws Exception {
    // An automated maintenance's DISABLE outranks a plain ENABLE; reviving must clear it.
    ClusterState state = SpecSource.build(spec("TEST_ENABLE"));
    org.apache.helix.model.InstanceConfig config = state.getInstanceConfig("node_00");
    config.setInstanceOperation(new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
        .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE)
        .setSource(org.apache.helix.constants.InstanceConstants.InstanceOperationSource.AUTOMATION)
        .setReason("maintenance").build());
    state.putInstanceConfig(config);
    org.apache.helix.sim.engine.StateOps.setOperation(state, "node_00",
        org.apache.helix.constants.InstanceConstants.InstanceOperation.ENABLE);
    Assert.assertFalse(state.getInstanceConfig("node_00").getInstanceEnabled(), "a plain ENABLE does not win");
    org.apache.helix.sim.engine.StateOps.enable(state, "node_00");
    Assert.assertTrue(state.getInstanceConfig("node_00").getInstanceEnabled());
  }

  @Test
  public void testCapacityResizedWithTheScaleDown() throws Exception {
    // 12 instances of 1000 CU in 3 zones hold 8400 CU of replicas, 2800 CU per zone. With the capacity
    // as is, one instance per zone can go. Resized to 1.2 x 8400 CU / instances left, each zone keeps
    // enough until it has one instance left (3360 CU): 9 can go, and a 10th leaves 2 zones for 3 replicas.
    ClusterState state = SpecSource.build(spec("TEST_SCALE_CAPACITY"));
    Scenario scenario = scenario(String.join("\n",
        "name: scale-capacity",
        "search:",
        "  removeNodes: {strategy: mz-balanced, as: delete}",
        "variants:",
        "  plain: {}",
        "  resized: {scaleCapacity: {key: CU, factor: 1.2}}",
        "  floor: {scaleCapacity: {factor: 0.1, min: 1000}}"));
    Map<String, Runner.VariantResult> results = run(state, scenario, Files.createTempDirectory("helix-sim-resize"));
    Assert.assertEquals(results.get("plain").search.get("maxRemovable"), 3, results.get("plain").search.toString());
    // A floor at today's capacity changes nothing.
    Assert.assertEquals(results.get("floor").search.get("maxRemovable"), 3, results.get("floor").search.toString());
    Runner.VariantResult resized = results.get("resized");
    Assert.assertEquals(resized.search.get("maxRemovable"), 9, resized.search.toString());
    Assert.assertEquals(number(resized.search.get("scaleCapacity.required")), 8400L);
    Assert.assertEquals(number(resized.search.get("scaleCapacity.instances")), 12L);
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> probes = (List<Map<String, Object>>) resized.search.get("probes");
    Map<Integer, Long> resizedAt = new LinkedHashMap<>();
    probes.forEach(p -> resizedAt.put((Integer) p.get("k"), number(p.get("capacity.resized.CU"))));
    Assert.assertEquals(resizedAt.get(0), Long.valueOf(840), resizedAt.toString());
    Assert.assertEquals(resizedAt.get(9), Long.valueOf(3360), resizedAt.toString());
    // The cluster itself keeps its capacity: each probe resizes a copy.
    Assert.assertEquals(state.getClusterConfig().getDefaultInstanceCapacityMap().get("CU"), Integer.valueOf(1000));
  }

  @Test
  public void testErrorReplicaIsADrainBlocker() throws Exception {
    // A fixed list removes node_00 only. 11 instances still hold every replica, so it can go, unless one of
    // its replicas is in ERROR: the controller never moves that one, so the evacuation cannot finish.
    String yaml = String.join("\n",
        "name: drain",
        "search: {removeNodes: {nodes: [node_00]}}",
        "variants:",
        "  plan: {}");
    ClusterState clean = SpecSource.build(spec("TEST_DRAIN"));
    Runner.VariantResult ok = run(clean, scenario(yaml), Files.createTempDirectory("helix-sim-drain")).get("plan");
    Assert.assertEquals(ok.search.get("maxRemovable"), 1, ok.search.toString());
    Assert.assertEquals(ok.search.get("strategy"), "list");
    Assert.assertEquals(ok.search.get("servingInstances"), 12);
    Assert.assertEquals(ok.search.get("listedInstances"), 1);
    // Per zone before the removal: every serving instance, not just the listed one.
    Assert.assertEquals(ok.search.get("servingPerZoneBefore"), TestClusters.map("z00", 4, "z01", 4, "z02", 4));

    ClusterState blocked = SpecSource.build(spec("TEST_DRAIN"));
    String resource = "db0";
    String partition = blocked.getServedLayout().get(resource).entrySet().stream()
        .filter(p -> p.getValue().containsKey("node_00")).findFirst().get().getKey();
    ZNRecord currentState = blocked.get(ClusterState.currentStatePath("node_00", resource));
    currentState.getMapField(partition).put("CURRENT_STATE", "ERROR");
    blocked.put(ClusterState.currentStatePath("node_00", resource), currentState);
    Runner.VariantResult result =
        run(blocked, scenario(yaml), Files.createTempDirectory("helix-sim-drain")).get("plan");
    Assert.assertEquals(result.search.get("maxRemovable"), 0, result.search.toString());
    @SuppressWarnings("unchecked")
    Map<String, Object> failure = (Map<String, Object>) result.search.get("firstInfeasible");
    Assert.assertEquals(number(failure.get("drainBlockers")), 1L, failure.toString());
    String reason = String.valueOf(failure.get("reason"));
    Assert.assertTrue(reason.contains("drain blocker") && reason.contains(partition + " on node_00 (ERROR)"), reason);
    @SuppressWarnings("unchecked")
    List<Map<String, String>> left = (List<Map<String, String>>) failure.get("leftOnEvacuating");
    Assert.assertEquals(left.size(), 1, left.toString());
    Assert.assertEquals(left.get(0).get("resource"), resource);

    Runner.VariantResult unknown = run(clean, scenario(yaml.replace("node_00]", "node_99]")),
        Files.createTempDirectory("helix-sim-drain")).get("plan");
    Assert.assertEquals(unknown.verdict.status, Verdict.Status.ERROR);
    Assert.assertTrue(unknown.verdict.reason.contains("node_99 is not a serving instance"), unknown.verdict.reason);
  }

  @Test
  public void testOnlyTheBatchThatStalledIsListed() throws Exception {
    // Batches of 2 (at most 2 instances unable to take replicas): node_00 and node_01, then node_02. An
    // ERROR replica on node_00 stalls the first batch; node_02 was never evacuated, so nothing of it is listed.
    Map<String, Object> spec = spec("TEST_DRAIN_BATCH");
    @SuppressWarnings("unchecked")
    Map<String, Object> cluster = (Map<String, Object>) spec.get("cluster");
    cluster.put("maxOfflineInstancesAllowed", 2);
    ClusterState state = SpecSource.build(spec);
    String partition = state.getServedLayout().get("db0").entrySet().stream()
        .filter(p -> p.getValue().containsKey("node_00")).findFirst().get().getKey();
    ZNRecord currentState = state.get(ClusterState.currentStatePath("node_00", "db0"));
    currentState.getMapField(partition).put("CURRENT_STATE", "ERROR");
    state.put(ClusterState.currentStatePath("node_00", "db0"), currentState);
    Runner.VariantResult result = run(state, scenario(String.join("\n",
        "name: drain-batch",
        "search: {removeNodes: {nodes: [node_00, node_01, node_02], method: linear, step: 3}}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-drain")).get("plan");
    @SuppressWarnings("unchecked")
    Map<String, Object> failure = (Map<String, Object>) result.search.get("firstInfeasible");
    Assert.assertEquals(number(failure.get("k")), 3L, failure.toString());
    @SuppressWarnings("unchecked")
    List<Map<String, String>> left = (List<Map<String, String>>) failure.get("leftOnEvacuating");
    Assert.assertFalse(left.isEmpty());
    Assert.assertTrue(left.stream().noneMatch(r -> r.get("instance").equals("node_02")), left.toString());
  }

  @Test
  public void testPeerInErrorIsADrainBlocker() throws Exception {
    // db is a FULL_AUTO resource: the evacuation must move its replicas.
    ClusterState state = TestClusters.tiny("TEST_PEER_ERROR");
    Map<String, Map<String, Map<String, String>>> layout = new java.util.TreeMap<>();
    TestClusters.place(layout, "db", "db_0", "n0", "SLAVE");
    TestClusters.place(layout, "db", "db_0", "n1", "ERROR");
    TestClusters.place(layout, "db", "db_1", "n0", "SLAVE");
    state.replaceCurrentStates(layout);
    List<Map<String, String>> left = ScaleDownSearch.leftOn(state, Collections.singletonList("n0"));
    Assert.assertEquals(left.size(), 2);
    Assert.assertEquals(left.get(0).get("peerError"), "n1");
    Assert.assertTrue(ScaleDownSearch.isDrainBlocker(left.get(0)));
    Assert.assertFalse(ScaleDownSearch.isDrainBlocker(left.get(1)));
  }

  @Test
  public void testMixedClusterOperatorPlacedReplicas() throws Exception {
    // A SEMI_AUTO resource next to the WAGED ones: its replicas stay on an evacuating instance (the operator
    // places them), so they neither stall the evacuation nor count as unhealthy at the start.
    Map<String, Object> spec = spec("TEST_MIXED_DRAIN");
    @SuppressWarnings("unchecked")
    List<Object> resources = new ArrayList<>((List<Object>) spec.get("resources"));
    resources.add(TestClusters.map("name", "semi", "partitions", 12, "replicas", 3, "rebalancer", "semi-auto",
        "weights", TestClusters.map("CU", 0)));
    spec.put("resources", resources);
    ClusterState state = SpecSource.build(spec);
    Assert.assertTrue(state.getServedLayout().get("semi").values().stream().anyMatch(r -> r.containsKey("node_00")));
    Runner.VariantResult result = run(state, scenario(String.join("\n",
        "name: mixed",
        "search: {removeNodes: {nodes: [node_00]}}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-mixed")).get("plan");
    Assert.assertEquals(result.search.get("maxRemovable"), 1, result.search.toString());
    Assert.assertEquals(number(result.start.get("missingTopState")), 0L, result.start.toString());
    Assert.assertEquals(number(result.start.get("underReplicated")), 0L, result.start.toString());
    // Nothing removed, nothing moved: the start's assignment includes the SEMI_AUTO resource's replicas.
    Assert.assertEquals(number(result.start.get("moves.replicas")), 0L, result.start.toString());
    Assert.assertTrue(number(result.end.get("evacuation.operatorPlacedReplicas")) > 0, result.end.toString());
  }

  @Test
  public void testLeftOnListsOnlyReplicasTheEvacuationMoves() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_LEFT_ON");
    Map<String, Map<String, Map<String, String>>> layout = new java.util.TreeMap<>();
    TestClusters.place(layout, "db", "db_0", "n0", "MASTER");
    TestClusters.place(layout, "db", "db_0", "n1", "SLAVE");
    TestClusters.place(layout, "semi", "semi_0", "n0", "ERROR");
    state.replaceCurrentStates(layout);
    // semi is SEMI_AUTO: its replica in ERROR stays with the instance and does not block the drain.
    List<Map<String, String>> left = ScaleDownSearch.leftOn(state, Collections.singletonList("n0"));
    Assert.assertEquals(left.size(), 1, left.toString());
    Assert.assertEquals(left.get(0).get("resource"), "db");
    Assert.assertFalse(ScaleDownSearch.isDrainBlocker(left.get(0)), left.toString());
  }

  @Test
  public void testCapacityBoundPerTagAndScaledInstanceCapacity() throws Exception {
    // Two tag groups of 3 instances of 100 CU: group A needs 250 CU, group B 50. Over all six there is
    // room for 2 removals (300 spare), but taking two A instances leaves A 100 CU for 250.
    Map<String, NodeStats> nodes = new LinkedHashMap<>();
    Map<String, List<String>> tags = new LinkedHashMap<>();
    for (String name : new String[]{"a0", "a1", "a2", "b0", "b1", "b2"}) {
      NodeStats node = new NodeStats();
      node.instance = name;
      node.assignable = true;
      node.capacity.put("CU", 100);
      nodes.put(name, node);
      tags.put(name, Collections.singletonList(name.substring(0, 1).toUpperCase()));
    }
    Map<String, Map<String, Long>> required = new LinkedHashMap<>();
    Map<String, Long> cu = new LinkedHashMap<>();
    cu.put("", 300L);
    cu.put("A", 250L);
    cu.put("B", 50L);
    required.put("CU", cu);
    Assert.assertEquals(ScaleDownSearch.capacityBound(java.util.Arrays.asList("a0", "a1", "b0"), nodes, required,
        tags, Collections.emptySet()), 0);
    Assert.assertEquals(ScaleDownSearch.capacityBound(java.util.Arrays.asList("b0", "b1", "a0"), nodes, required,
        tags, Collections.emptySet()), 2);

    // A resize sets the instances that have their own capacity on the key too.
    ClusterState state = SpecSource.build(spec("TEST_SCALE_OWN", 3, 3));
    InstanceConfig own = state.getInstanceConfig("node_0");
    own.setInstanceCapacityMap(Collections.singletonMap("CU", 5000));
    state.putInstanceConfig(own);
    ClusterState resized = ScaleDownSearch.withDefaultCapacity(state, "CU", 1234);
    Assert.assertEquals(resized.getClusterConfig().getDefaultInstanceCapacityMap().get("CU"), Integer.valueOf(1234));
    Assert.assertEquals(resized.getInstanceConfig("node_0").getInstanceCapacityMap().get("CU"), Integer.valueOf(1234));
  }

  @Test
  public void testReserveLowersTheCapacityWagedPlacesAgainst() throws Exception {
    // 12 instances of 1000 CU in 3 zones, 2800 CU per zone: one instance per zone can go (3 left need
    // 933 CU each). Holding back 5% (950 CU left) still allows it; 10% (900 CU) leaves no zone room for any.
    Scenario scenario = scenario(String.join("\n",
        "name: reserve",
        "search: {removeNodes: {strategy: mz-balanced}}",
        "variants:",
        "  plain: {}",
        "  five: {reserve: {CU: 5}}",
        "  ten: {reserve: {CU: 10}}",
        "  typo: {reserve: {cu: 10}}"));
    ClusterState state = SpecSource.build(spec("TEST_RESERVE"));
    Map<String, Runner.VariantResult> results = run(state, scenario, Files.createTempDirectory("helix-sim-reserve"));
    Assert.assertEquals(results.get("plain").search.get("maxRemovable"), 3, results.get("plain").search.toString());
    Runner.VariantResult five = results.get("five");
    Assert.assertEquals(five.search.get("maxRemovable"), 3, five.search.toString());
    Assert.assertEquals(results.get("ten").search.get("maxRemovable"), 0, results.get("ten").search.toString());
    // The hottest instance is reported against its full capacity, and the reserve keeps it under 95%.
    @SuppressWarnings("unchecked")
    Map<String, Map<String, Object>> hottest = (Map<String, Map<String, Object>>) five.search.get("hottest");
    double util = ((Number) hottest.get("CU").get("utilPct")).doubleValue();
    Assert.assertTrue(util > 90 && util <= 95, hottest.toString());
    String hot = "hottest instance after removal: " + hottest.get("CU").get("instance");
    Assert.assertTrue(five.verdict.reason.contains(hot), five.verdict.reason);
    // While replicas move, an instance can hold old and new replicas at once: never less than the end state.
    double inflight = ((Number) five.search.get("inflight.maxUtil.all.CU")).doubleValue();
    Assert.assertTrue(inflight >= util, inflight + " < " + util);
    Assert.assertEquals(state.getClusterConfig().getDefaultInstanceCapacityMap().get("CU"), Integer.valueOf(1000));
    // A key the cluster does not have would be ignored silently; it is an error instead.
    Runner.VariantResult typo = results.get("typo");
    Assert.assertEquals(typo.verdict.status, Verdict.Status.ERROR);
    Assert.assertTrue(typo.verdict.reason.contains("reserve cu in variant typo is not a capacity key"),
        typo.verdict.reason);

    // Instances with their own capacity are lowered too, on a copy.
    InstanceConfig config = state.getInstanceConfig("node_00");
    config.setInstanceCapacityMap(Collections.singletonMap("CU", 2000));
    state.putInstanceConfig(config);
    ClusterState reserved = ScaleDownSearch.withReserve(state, Collections.singletonMap("CU", 10.0));
    Assert.assertEquals(reserved.getClusterConfig().getDefaultInstanceCapacityMap().get("CU"), Integer.valueOf(900));
    Assert.assertEquals(reserved.getInstanceConfig("node_00").getInstanceCapacityMap().get("CU"),
        Integer.valueOf(1800));
    Assert.assertEquals(state.getInstanceConfig("node_00").getInstanceCapacityMap().get("CU"),
        Integer.valueOf(2000));
  }

  @Test
  public void testInflightLoadIsMeasuredInTheZoneLossCheckToo() throws Exception {
    // feasibleIf also judges the zone-loss check, so a condition on the in-flight load must find it there.
    ClusterState state = SpecSource.build(spec("TEST_INFLIGHT_LOSS", 15, 5));
    String yaml = String.join("\n",
        "name: inflight",
        "search: {removeNodes: {strategy: mz-balanced}, tolerateZoneLoss: largest, feasibleIf: \"FEASIBLE\"}",
        "variants:",
        "  plan: {}");
    Runner.VariantResult plain = run(state, scenario(yaml.replace("FEASIBLE", Scenario.SearchSpec.DEFAULT_FEASIBLE)),
        Files.createTempDirectory("helix-sim-inflight")).get("plan");
    Runner.VariantResult withInflight = run(state, scenario(yaml.replace("FEASIBLE",
        Scenario.SearchSpec.DEFAULT_FEASIBLE + " and inflight.maxUtil.all.CU < 1000")),
        Files.createTempDirectory("helix-sim-inflight")).get("plan");
    Assert.assertTrue(((Number) plain.search.get("maxRemovable")).intValue() > 0, plain.search.toString());
    Assert.assertEquals(withInflight.search.get("maxRemovable"), plain.search.get("maxRemovable"),
        withInflight.search.toString());
  }

  @Test
  public void testProblemsAddedAreCountedPerItem() {
    // An instance that recovers does not hide another that breaks.
    Map<String, Long> node0 = Collections.singletonMap("node_0", 1L);
    Map<String, Long> node1 = Collections.singletonMap("node_1", 1L);
    Assert.assertEquals(ScaleDownSearch.added(node1, node0), 1L);
    Map<String, Long> once = Collections.singletonMap("db/p1", 1L);
    Map<String, Long> twice = Collections.singletonMap("db/p1", 2L);
    Assert.assertEquals(ScaleDownSearch.added(twice, once), 1L);
    Assert.assertEquals(ScaleDownSearch.added(Collections.emptyMap(), once), 0L);
  }

  @Test
  public void testScenarioValidation() {
    expectFailure("name: x\nmode: local\nsearch: {}\nvariants: {a: {}}", "dry-run mode only");
    expectFailure("name: x\nsearch: {}\nevents: [{at: 1, kill: node_0}]\nvariants: {a: {}}", "does not take events");
    expectFailure("name: x\nsearch: {removeNodes: {method: random}}\nvariants: {a: {}}", "binary or linear");
    expectFailure("name: x\nsearch: {removeNodes: {strategy: biggest}}\nvariants: {a: {}}", "Unknown removal strategy");
    expectFailure("name: x\nsearch: {}\nvariants: {a: {scaleCapacity: {key: CU}}}", "needs a factor above 0");
    expectFailure("name: x\nsearch: {}\nvariants: {a: {scaleCapacity: {factor: 1.2, floor: 1}}}",
        "Unknown scaleCapacity field 'floor'");
    Scenario scenario = scenario("name: x\nsearch: {feasibleIf: \"rebalanceFailures == 0\"}\nvariants: {a: {}}");
    Assert.assertEquals(scenario.search.describe().get("feasibleIf"), "rebalanceFailures == 0");
    Assert.assertEquals(scenario.search.strategy, RemovalOrder.Strategy.MZ_BALANCED);
  }

  private static void expectFailure(String yaml, String message) {
    try {
      scenario(yaml);
      Assert.fail("Expected a failure for " + yaml);
    } catch (IllegalArgumentException e) {
      Assert.assertTrue(e.getMessage().contains(message), e.getMessage());
    }
  }

  @Test
  public void testPresetEndToEnd() throws Exception {
    Path work = Files.createTempDirectory("helix-sim-scale-cli");
    Path clusterDir = work.resolve("cluster");
    ClusterFolder.write(SpecSource.build(spec("TEST_SCALE_CLI")), clusterDir);
    Path runDir = work.resolve("run");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int code = new SimCli(new PrintStream(out, true, "UTF-8"), System.err).execute(new String[]{
        "run", clusterDir.toString(), "--scenario", "preset:scale-down", "-o", runDir.toString()});
    String text = new String(out.toByteArray(), StandardCharsets.UTF_8);
    // Three zones for three replicas: the zone-loss variant fails before removing anything.
    Assert.assertEquals(code, 1, text);
    Assert.assertTrue(text.contains("[mz-balanced-zone-loss] FAIL"), text);
    String md = new String(Files.readAllBytes(runDir.resolve("report.md")), StandardCharsets.UTF_8);
    Assert.assertTrue(md.contains("### Every removal count tried"), md);
    Assert.assertTrue(md.contains("Probes for mz-balanced"), md);
    Assert.assertTrue(md.contains("Serving nodes per zone"), md);
    Assert.assertFalse(md.contains("Round by round:"), "a search has probes, not rounds");
    // The summary leads with the first variant's answer, in plain words, and compares the others.
    Assert.assertTrue(md.contains("**Answer: 3 nodes.** You can remove 3 of"), md);
    Assert.assertTrue(md.contains("| mz-balanced-zone-loss | mz-balanced | survive losing the largest zone for good | none |"),
        md);
    String html = new String(Files.readAllBytes(runDir.resolve("report.html")), StandardCharsets.UTF_8);
    Assert.assertTrue(html.contains("nodes removed"), "charts are plotted against nodes removed");
    RunData data = new RunData(runDir);
    Set<Object> answers = new HashSet<>();
    for (Map<String, Object> variant : data.variants()) {
      answers.add(data.map(variant.get("search")).get("maxRemovable"));
    }
    Assert.assertTrue(answers.containsAll(Arrays.asList(3, 1, -1)), answers.toString());
  }

  @Test
  public void testRemovalOrderInterleavesTagGroups() throws Exception {
    // Tag group A: 3 instances at 40% CU, its resource 2 replicas, so A can lose one (60%). Group B:
    // 6 instances at 52%, room for two removals (78%; a third needs 104%). A's instances are the least
    // loaded, so an order that ignores tags takes two of A's and stops at 1; by headroom it takes A, B, B: 3.
    Map<String, Object> cluster = new LinkedHashMap<>();
    cluster.put("name", "TEST_TAG_GROUPS");
    cluster.put("capacityKeys", Collections.singletonList("CU"));
    cluster.put("instanceCapacity", TestClusters.map("CU", 100));
    cluster.put("defaultPartitionWeight", TestClusters.map("CU", 3));
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("cluster", cluster);
    spec.put("instances", Arrays.asList(
        TestClusters.map("count", 3, "prefix", "a", "zones", 3, "tags", Collections.singletonList("A")),
        TestClusters.map("count", 6, "prefix", "b", "zones", 3, "tags", Collections.singletonList("B"))));
    spec.put("resources", Arrays.asList(
        TestClusters.map("count", 1, "prefix", "ra", "partitions", 20, "replicas", 2, "weights",
            TestClusters.map("CU", 3), "tag", "A"),
        TestClusters.map("count", 1, "prefix", "rb", "partitions", 52, "replicas", 2, "weights",
            TestClusters.map("CU", 3), "tag", "B")));
    spec.put("seed", 5);
    ClusterState state = SpecSource.build(spec);

    Map<String, String> groups = RemovalOrder.tagGroups(state);
    Assert.assertEquals(groups.get("a_0"), "A");
    Assert.assertEquals(groups.get("b_0"), "B");
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, NodeStats> nodes = collector.nodes(state.getServedLayout());
    List<String> order = RemovalOrder.order(RemovalOrder.Strategy.MZ_BALANCED, nodes.keySet(), nodes, "CU",
        new Random(1), Collections.emptyList(), groups);
    Assert.assertEquals(order.subList(0, 3).stream().map(groups::get).collect(java.util.stream.Collectors.toList()),
        Arrays.asList("A", "B", "B"), order.toString());

    Scenario scenario = scenario(String.join("\n",
        "name: scale-tags",
        "search:",
        "  removeNodes: {strategy: mz-balanced, method: linear}",
        "variants:",
        "  balanced: {}"));
    Runner.VariantResult result = run(state, scenario, Files.createTempDirectory("helix-sim-tags")).get("balanced");
    Assert.assertEquals(result.search.get("maxRemovable"), 3, result.search.toString());
  }

  @Test
  public void testSearchConditionsAreChecked() throws Exception {
    Scenario scenario = scenario(String.join("\n",
        "name: typo",
        "search:",
        "  removeNodes: {strategy: mz-balanced}",
        "  feasibleIf: \"rebalanceFailures == 0 and not (overCapacityInstance.added > 0)\"",
        "variants:",
        "  balanced: {}"));
    try {
      run(SpecSource.build(spec("TEST_SEARCH_TYPO")), scenario, Files.createTempDirectory("helix-sim-typo"));
      Assert.fail("a misspelled stat in feasibleIf was accepted");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().startsWith("search.feasibleIf reads overCapacityInstance.added"),
          expected.getMessage());
    }
  }

  @Test
  public void testZoneWideOrdersIgnoreTagGroups() {
    // Group A has one instance in each of z1 and z2, group B one in z1 and two in z2. Interleaving the
    // groups would alternate zones; mz-single empties z2 (the largest) first, then z1.
    Map<String, NodeStats> nodes = new LinkedHashMap<>();
    Map<String, String> groups = new LinkedHashMap<>();
    String[][] instances = {{"a0", "z1", "A"}, {"a1", "z2", "A"}, {"b0", "z1", "B"}, {"b1", "z2", "B"}, {"b2", "z2", "B"}};
    for (String[] spec : instances) {
      NodeStats node = new NodeStats();
      node.instance = spec[0];
      node.zone = spec[1];
      node.serving = true;
      node.assignable = true;
      node.capacity.put("CU", 100);
      node.allLoad.put("CU", 50L);
      nodes.put(spec[0], node);
      groups.put(spec[0], spec[2]);
    }
    for (RemovalOrder.Strategy strategy : new RemovalOrder.Strategy[] {RemovalOrder.Strategy.MZ_SINGLE,
        RemovalOrder.Strategy.MZ_FLATTEN}) {
      List<String> withGroups = RemovalOrder.order(strategy, nodes.keySet(), nodes, "CU", new Random(1),
          Collections.emptyList(), groups);
      Assert.assertEquals(withGroups, RemovalOrder.order(strategy, nodes.keySet(), nodes, "CU", new Random(1)),
          strategy.label());
    }
    List<String> single = RemovalOrder.order(RemovalOrder.Strategy.MZ_SINGLE, nodes.keySet(), nodes, "CU",
        new Random(1), Collections.emptyList(), groups);
    Assert.assertEquals(single.stream().map(i -> nodes.get(i).zone).collect(java.util.stream.Collectors.toList()),
        Arrays.asList("z2", "z2", "z2", "z1", "z1"), single.toString());
  }

  @Test
  public void testSearchInputsThatCannotGiveAnAnswer() throws Exception {
    // A scaleCapacity key the cluster does not have would resize nothing.
    Runner.VariantResult typo = run(SpecSource.build(spec("TEST_SCALE_TYPO")), scenario(String.join("\n",
        "name: typo",
        "search: {removeNodes: {strategy: mz-balanced}}",
        "variants:",
        "  resized: {scaleCapacity: {key: Cu, factor: 1.2}}")), Files.createTempDirectory("helix-sim-typo")).get("resized");
    Assert.assertEquals(typo.verdict.status, Verdict.Status.ERROR, typo.verdict.toString());
    Assert.assertTrue(typo.verdict.reason.contains("scaleCapacity key Cu"), typo.verdict.reason);
    // In maintenance mode the controller moves nothing, so every removal would look infeasible.
    ClusterState held = SpecSource.build(spec("TEST_SEARCH_MAINTENANCE"));
    org.apache.helix.model.MaintenanceSignal signal = new org.apache.helix.model.MaintenanceSignal("maintenance");
    signal.setReason("an operator's maintenance");
    held.put(org.apache.helix.sim.engine.StateOps.MAINTENANCE_PATH, signal.getRecord());
    Runner.VariantResult result = run(held, scenario(String.join("\n",
        "name: held",
        "search: {removeNodes: {strategy: mz-balanced}}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-held")).get("plan");
    Assert.assertEquals(result.verdict.status, Verdict.Status.ERROR, result.verdict.toString());
    Assert.assertTrue(result.verdict.reason.contains("maintenance mode (an operator's maintenance)"),
        result.verdict.reason);
  }

  @Test
  public void testFeasibleIfReadsWhatAProbeReportsWhenJudged() throws Exception {
    ClusterState state = SpecSource.build(spec("TEST_PROBE_STATS"));
    // search.k is added to a probe after it is judged: a condition on it would never hold.
    try {
      run(state, scenario(String.join("\n",
          "name: k",
          "search: {removeNodes: {strategy: mz-balanced}, feasibleIf: \"search.k < 3\"}",
          "variants:",
          "  plan: {}")), Files.createTempDirectory("helix-sim-k"));
      Assert.fail("a condition on search.k was accepted");
    } catch (IllegalArgumentException expected) {
      Assert.assertTrue(expected.getMessage().startsWith("search.feasibleIf reads search.k"), expected.getMessage());
    }
    // An evacuating search's probe that removes nothing reports its evacuation stats as 0.
    Runner.VariantResult evacuated = run(state, scenario(String.join("\n",
        "name: evacuation-rounds",
        "search: {removeNodes: {strategy: mz-balanced}, feasibleIf: \"rebalanceFailures == 0 and "
            + "evacuation.rounds <= 100\"}",
        "variants:",
        "  plan: {}")), Files.createTempDirectory("helix-sim-evac-k0")).get("plan");
    Assert.assertEquals(evacuated.search.get("maxRemovable"), 3, evacuated.search.toString());
    // A search that deletes never evacuates: every probe lacks the stat, which the warning and the verdict name.
    ByteArrayOutputStream console = new ByteArrayOutputStream();
    Runner runner = new Runner(scenario(String.join("\n",
        "name: evacuation-rounds",
        "search: {removeNodes: {strategy: mz-balanced, max: 1, as: delete}, feasibleIf: \"rebalanceFailures == 0 "
            + "and evacuation.rounds < 50\"}",
        "variants:",
        "  plan: {}")), new RunOutput(Files.createTempDirectory("helix-sim-warn")),
        new PrintStream(console, true, "UTF-8"), DryRunEngine::new, "CU");
    Runner.VariantResult deleted = runner.run(state, 1).get(0);
    Assert.assertTrue(console.toString("UTF-8").contains("warning: feasibleIf reads evacuation.rounds, which the "
        + "probe removing 0 did not report"), console.toString("UTF-8"));
    Assert.assertEquals(deleted.search.get("maxRemovable"), -1, deleted.search.toString());
    Assert.assertTrue(deleted.verdict.reason.contains("The cluster fails the feasibility condition even before any "
        + "instance is removed") && deleted.verdict.reason.contains("it reads evacuation.rounds, which this probe did "
        + "not report"), deleted.verdict.reason);
  }

  @Test
  public void testZoneChecksTakeEveryInstanceOfTheZone() {
    Map<String, NodeStats> nodes = new LinkedHashMap<>();
    String[][] instances = {{"a", "z1", "true"}, {"b", "z1", "false"}, {"c", "z2", "true"}, {"d", "z3", "false"}};
    for (String[] spec : instances) {
      NodeStats node = new NodeStats();
      node.instance = spec[0];
      node.zone = spec[1];
      node.serving = Boolean.parseBoolean(spec[2]);
      node.capacity.put("CU", spec[0].equals("a") ? 100 : 50);
      nodes.put(spec[0], node);
    }
    // b is down or disabled: it goes with its zone. z3 has no serving instance, so nothing to check there.
    Map<String, List<String>> every = ScaleDownSearch.zonesToLose(nodes, "every", "CU");
    Assert.assertEquals(every.get("z1"), Arrays.asList("a", "b"));
    Assert.assertEquals(every.keySet(), new HashSet<>(Arrays.asList("z1", "z2")));
    Assert.assertEquals(ScaleDownSearch.zonesToLose(nodes, "largest", "CU").keySet(), Collections.singleton("z1"));
  }

  @Test
  public void testATopStateHandoffIsEvacuationProgress() {
    Map<String, Map<String, Map<String, String>>> before = new java.util.TreeMap<>();
    TestClusters.place(before, "db", "db_0", "n0", "MASTER");
    TestClusters.place(before, "db", "db_0", "n1", "SLAVE");
    Map<String, Map<String, Map<String, String>>> handedOver = new java.util.TreeMap<>();
    TestClusters.place(handedOver, "db", "db_0", "n0", "SLAVE");
    TestClusters.place(handedOver, "db", "db_0", "n1", "MASTER");
    // n0 evacuates: its replica is still there, but its top state moved, so the round was not idle.
    Assert.assertTrue(ScaleDownSearch.progressed(1, 1, before, handedOver));
    Assert.assertTrue(ScaleDownSearch.progressed(1, 0, before, before));
    Assert.assertFalse(ScaleDownSearch.progressed(1, 1, handedOver, handedOver));
  }
}
