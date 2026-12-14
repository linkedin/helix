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

import java.util.List;
import java.util.Map;

import org.apache.helix.controller.rebalancer.DelayedAutoRebalancer;
import org.apache.helix.controller.rebalancer.strategy.CrushEdRebalanceStrategy;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterNormalizer;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.engine.EngineSettings;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.stats.StatsCollector;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestSpecSource {

  @SuppressWarnings("unchecked")
  @Test
  public void testOutliersAreDistinctPartitions() throws Exception {
    for (int seed : new int[]{4, 7, 11}) {
      Map<String, Object> spec = TestClusters.spec("TEST_OUTLIERS", 6, 1, 8, false);
      Map<String, Object> resource = (Map<String, Object>) ((java.util.List<Object>) spec.get("resources")).get(0);
      resource.put("weights", TestClusters.map("CU", 10, "DISK", 100, "PARTCOUNT", 1));
      resource.put("outliers", TestClusters.map("count", 3, "factor", 10, "key", "CU"));
      spec.put("seed", seed);
      spec.put("initialPlacement", "none");
      ClusterState state = SpecSource.build(spec);
      Map<String, Map<String, Integer>> weights =
          new ResourceConfig(state.get(ClusterState.resourceConfigPath("db0"))).getPartitionCapacityMap();
      long outliers = weights.entrySet().stream()
          .filter(e -> !e.getKey().equals(ResourceConfig.DEFAULT_PARTITION_KEY))
          .filter(e -> e.getValue().get("CU") == 100).count();
      long normal = weights.entrySet().stream()
          .filter(e -> !e.getKey().equals(ResourceConfig.DEFAULT_PARTITION_KEY))
          .filter(e -> e.getValue().get("CU") == 10).count();
      Assert.assertEquals(outliers, 3, "seed " + seed + ": " + weights);
      Assert.assertEquals(normal, 5, "seed " + seed + ": " + weights);
    }
  }

  @Test
  public void testSameSeedSameCluster() throws Exception {
    ClusterState first = SpecSource.build(TestClusters.spec("TEST_SEED", 6, 2, 8, false));
    ClusterState second = SpecSource.build(TestClusters.spec("TEST_SEED", 6, 2, 8, false));
    Assert.assertEquals(first.getResourceConfigs(), second.getResourceConfigs());
    Assert.assertEquals(first.getServedLayout(), second.getServedLayout());
  }

  @Test
  public void testEveryRebalancerWithoutCapacity() throws Exception {
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_REBALANCERS", 6, false,
        TestClusters.map("name", "crush", "partitions", 6, "replicas", 3, "rebalancer", "delayed-auto",
            "strategy", "crush-ed"),
        TestClusters.map("name", "semi", "partitions", 6, "replicas", 3, "rebalancer", "semi-auto"),
        TestClusters.map("name", "custom", "partitions", 6, "replicas", 2, "stateModel", "OnlineOffline",
            "rebalancer", "customized"),
        TestClusters.map("name", "legacy", "partitions", 6, "replicas", 3, "stateModel", "LeaderStandby",
            "rebalancer", "auto"),
        TestClusters.map("name", "user", "partitions", 6, "replicas", 3, "rebalancer", "user-defined",
            "class", DelayedAutoRebalancer.class.getName())));
    Assert.assertTrue(ClusterNormalizer.validate(state).isEmpty(), ClusterNormalizer.validate(state).toString());
    Assert.assertTrue(state.getWagedIdealStates().isEmpty());
    Assert.assertTrue(state.getResourceConfigs().isEmpty());
    Map<String, IdealState> idealStates = state.getIdealStates();
    Assert.assertEquals(idealStates.get("crush").getRebalanceMode(), IdealState.RebalanceMode.FULL_AUTO);
    Assert.assertEquals(idealStates.get("crush").getRebalanceStrategy(), CrushEdRebalanceStrategy.class.getName());
    Assert.assertEquals(idealStates.get("user").getRebalanceMode(), IdealState.RebalanceMode.USER_DEFINED);
    // Generated preference lists put a partition's replicas in different zones.
    for (String partition : idealStates.get("semi").getPartitionSet()) {
      List<String> preference = idealStates.get("semi").getPreferenceList(partition);
      Assert.assertEquals(preference.size(), 3);
      Assert.assertEquals(preference.stream().map(i -> state.getInstanceConfig(i).getDomainAsMap().get("zone"))
          .distinct().count(), 3, preference.toString());
    }
    // A customized state map takes the state model's counts: every OnlineOffline replica is ONLINE.
    for (String partition : idealStates.get("custom").getPartitionSet()) {
      Assert.assertEquals(idealStates.get("custom").getInstanceStateMap(partition).values(),
          java.util.Arrays.asList("ONLINE", "ONLINE"));
    }
    // The cold start places every replica with one top state, through each resource's rebalancer.
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    Assert.assertEquals(served.keySet(), idealStates.keySet());
    StatsCollector collector = new StatsCollector(state, null);
    Map<String, Object> stats = collector.stats(served, null, null, collector.nodes(served));
    Assert.assertEquals(stats.get("missingTopState"), 0, stats.toString());
    Assert.assertEquals(stats.get("underReplicated"), 0, stats.toString());
    Assert.assertNotNull(stats.get("skew.replicaCount"));
    Assert.assertNull(collector.focusKey());
  }

  @Test
  public void testExplicitPlacementSpreadsZonesOnUnevenZones() throws Exception {
    // 8 instances in 3 zones (3, 3 and 2): every partition still gets one replica per zone.
    ClusterState state = SpecSource.build(TestClusters.rebalancerSpec("TEST_UNEVEN_ZONES", 8, true,
        TestClusters.map("name", "semi", "partitions", 12, "replicas", 3, "rebalancer", "semi-auto"),
        TestClusters.map("name", "custom", "partitions", 12, "replicas", 3, "rebalancer", "customized")));
    Map<String, IdealState> idealStates = state.getIdealStates();
    Map<String, Integer> tops = new java.util.TreeMap<>();
    for (String resource : new String[]{"semi", "custom"}) {
      IdealState idealState = idealStates.get(resource);
      for (String partition : idealState.getPartitionSet()) {
        List<String> replicas = resource.equals("semi") ? idealState.getPreferenceList(partition)
            : new java.util.ArrayList<>(idealState.getInstanceStateMap(partition).keySet());
        Assert.assertEquals(replicas.size(), 3, partition + " " + replicas);
        Assert.assertEquals(replicas.stream().map(i -> state.getInstanceConfig(i).getDomainAsMap().get("zone"))
            .distinct().count(), 3, partition + " " + replicas);
        if (resource.equals("semi")) {
          tops.merge(replicas.get(0), 1, Integer::sum);
        }
      }
    }
    // The first (top-state) replica rotates over the zones and over each zone's instances.
    Assert.assertEquals(tops.size(), 8, tops.toString());
    // A generated cluster records its generation time, so its offline and disable times have a fixed age.
    Assert.assertNotNull(state.getManifest().capturedAtMillis);
  }

  @Test(expectedExceptions = IllegalArgumentException.class,
      expectedExceptionsMessageRegExp = ".*WAGED resources need cluster capacityKeys.*")
  public void testWagedResourceNeedsCapacity() throws Exception {
    SpecSource.build(TestClusters.rebalancerSpec("TEST_NO_CAPACITY", 3, false,
        TestClusters.map("name", "db", "partitions", 3, "replicas", 3)));
  }

  @Test
  public void testDomainCoversEveryTopologyKey() throws Exception {
    Map<String, Object> spec = TestClusters.rebalancerSpec("TEST_TOPOLOGY", 6, false,
        TestClusters.map("name", "crush", "partitions", 12, "replicas", 3, "rebalancer", "delayed-auto",
            "strategy", "crush-ed"));
    @SuppressWarnings("unchecked")
    Map<String, Object> cluster = (Map<String, Object>) spec.get("cluster");
    cluster.put("topology", TestClusters.map("path", "/dc/rack/host", "faultZoneType", "rack"));
    ClusterState state = SpecSource.build(spec);
    for (org.apache.helix.model.InstanceConfig config : state.getInstanceConfigs().values()) {
      Map<String, String> domain = config.getDomainAsMap();
      Assert.assertEquals(domain.keySet(), new java.util.HashSet<>(java.util.Arrays.asList("dc", "rack", "host")),
          domain.toString());
      Assert.assertEquals(domain.get("dc"), "dc0");
      Assert.assertEquals(domain.get("host"), config.getInstanceName());
    }
    // Three replicas on three racks; with a shared end node CRUSH fails on duplicate leaf nodes.
    for (Map<String, String> replicas : state.getServedLayout().get("crush").values()) {
      Assert.assertEquals(replicas.size(), 3, replicas.toString());
    }
    try (DryRunEngine engine = new DryRunEngine()) {
      engine.start(state, new EngineSettings());
      Assert.assertTrue(engine.runRound(1).failures.isEmpty());
    }
    // An added instance joins its zone's upper levels.
    SpecSource.addInstance(state, "extra", "z01", java.util.Collections.emptyMap(), java.util.Collections.emptyList(),
        true);
    Assert.assertEquals(state.getInstanceConfig("extra").getDomainAsMap().get("dc"), "dc0");
    Assert.assertEquals(state.getInstanceConfig("extra").getDomainAsMap().get("rack"), "z01");
  }
}
