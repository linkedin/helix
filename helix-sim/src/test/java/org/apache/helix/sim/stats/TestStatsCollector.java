package org.apache.helix.sim.stats;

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

import java.util.Map;
import java.util.TreeMap;

import org.apache.helix.model.BuiltInStateModelDefinitions;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.testng.Assert;
import org.testng.annotations.Test;

/** Hand-computed stats on {@link TestClusters#tiny}: db_0 to db_2 weigh 10, 20 and 30 CU. */
public class TestStatsCollector {

  /** db_0 n0 MASTER, n1 SLAVE; db_1 n0 MASTER, n2 SLAVE; db_2 n1 MASTER, n2 SLAVE; semi_0 n2 ONLINE. */
  private static Map<String, Map<String, Map<String, String>>> layout() {
    Map<String, Map<String, Map<String, String>>> layout = new TreeMap<>();
    TestClusters.place(layout, "db", "db_0", "n0", "MASTER");
    TestClusters.place(layout, "db", "db_0", "n1", "SLAVE");
    TestClusters.place(layout, "db", "db_1", "n0", "MASTER");
    TestClusters.place(layout, "db", "db_1", "n2", "SLAVE");
    TestClusters.place(layout, "db", "db_2", "n1", "MASTER");
    TestClusters.place(layout, "db", "db_2", "n2", "SLAVE");
    TestClusters.place(layout, "semi", "semi_0", "n2", "ONLINE");
    return layout;
  }

  @Test
  public void testLoadsAndCounts() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_STATS");
    state.replaceCurrentStates(layout());
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, NodeStats> nodes = collector.nodes(served);
    Map<String, Object> stats = collector.stats(served, null, null, nodes);
    // Top-state CU: n0 30, n1 30, n2 0, n3 0 (empty, still serving): mean 15, max 30.
    Assert.assertEquals(stats.get("skew.top.CU"), 2.0);
    Assert.assertEquals(stats.get("util.top.CU"), 15.0);
    // All replicas: n0 30, n1 40, n2 50, n3 0: mean 30, max 50. The SEMI_AUTO replica weighs nothing.
    Assert.assertEquals(stats.get("skew.all.CU"), 1.667);
    Assert.assertEquals(stats.get("maxUtil.all.CU"), 50.0);
    Assert.assertEquals(nodes.get("n2").allLoad.get("CU"), Long.valueOf(50));
    // Counts include every resource: top states 2, 1, 1, 0 and replicas 2, 2, 3, 0.
    Assert.assertEquals(stats.get("skew.topCount"), 2.0);
    Assert.assertEquals(stats.get("skew.replicaCount"), 1.714);
    Assert.assertEquals(stats.get("nodes.serving"), 4);
    Assert.assertEquals(stats.get("missingTopState"), 0);
    Assert.assertEquals(stats.get("underReplicated"), 0);
    Assert.assertEquals(stats.get("violations.capacity"), 0);
  }

  @Test
  public void testMoves() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_MOVES");
    Map<String, Map<String, Map<String, String>>> previous = layout();
    // Before: db_0 led from n3, which no longer holds it; db_2 led from n2, which still holds it.
    previous.get("db").get("db_0").remove("n0");
    TestClusters.place(previous, "db", "db_0", "n3", "MASTER");
    TestClusters.place(previous, "db", "db_2", "n1", "SLAVE");
    TestClusters.place(previous, "db", "db_2", "n2", "MASTER");
    state.replaceCurrentStates(layout());
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, Object> stats = collector.stats(served, previous, null, collector.nodes(served));
    Assert.assertEquals(stats.get("moves.replicas"), 1L);
    Assert.assertEquals(stats.get("moves.topState"), 2L);
    Assert.assertEquals(stats.get("moves.roleSwap"), 1L);
    Assert.assertEquals(stats.get("moves.toNonHolder"), 1L);
    Assert.assertEquals(stats.get("moves.kept"), 2L);
  }

  @Test
  public void testMovesWithSeveralTopStates() throws Exception {
    // semi is OnlineOffline: every replica is a top state. semi_0 was ONLINE on n2 and n3; now on n2 and n0.
    ClusterState state = TestClusters.tiny("TEST_MULTI_TOP");
    Map<String, Map<String, Map<String, String>>> previous = layout();
    TestClusters.place(previous, "semi", "semi_0", "n3", "ONLINE");
    Map<String, Map<String, Map<String, String>>> current = layout();
    TestClusters.place(current, "semi", "semi_0", "n0", "ONLINE");
    state.replaceCurrentStates(current);
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, Object> stats = collector.stats(served, previous, null, collector.nodes(served));
    // n2 keeps its top state, n0 gains one it did not hold; db is unchanged (3 kept top states).
    Assert.assertEquals(stats.get("moves.replicas"), 1L);
    Assert.assertEquals(stats.get("moves.topState"), 1L);
    Assert.assertEquals(stats.get("moves.toNonHolder"), 1L);
    Assert.assertEquals(stats.get("moves.roleSwap"), 0L);
    Assert.assertEquals(stats.get("moves.kept"), 4L);
  }

  @Test
  public void testDownInstanceIsNotServing() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_DOWN");
    state.remove(ClusterState.liveInstancePath("n0"));
    state.replaceCurrentStates(layout());
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    StatsCollector collector = new StatsCollector(state, "CU");
    Map<String, Object> stats = collector.stats(served, null, null, collector.nodes(served));
    Assert.assertEquals(stats.get("nodes.serving"), 3);
    // n0 led db_0 and db_1; each keeps one of its two replicas.
    Assert.assertEquals(stats.get("missingTopState"), 2);
    Assert.assertEquals(stats.get("underReplicated"), 2);
  }

  private static Map<String, Object> statsOf(ClusterState state, Map<String, Map<String, Map<String, String>>> layout) {
    state.replaceCurrentStates(layout);
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    StatsCollector collector = new StatsCollector(state, "CU");
    return collector.stats(served, null, null, collector.nodes(served));
  }

  @Test
  public void testHealthOnADeadCluster() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_DEAD");
    for (int i = 0; i < 4; i++) {
      state.remove(ClusterState.liveInstancePath("n" + i));
    }
    Map<String, Object> stats = statsOf(state, layout());
    Assert.assertEquals(stats.get("nodes.serving"), 0);
    // Every partition of db and semi has no instance left: missing its top state and under-replicated.
    Assert.assertEquals(stats.get("missingTopState"), 4);
    Assert.assertEquals(stats.get("underReplicated"), 4);
  }

  @Test
  public void testDisabledResourcesAreNotUnhealthy() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_DISABLED_RESOURCE");
    IdealState db = state.getIdealStates().get("db");
    db.enable(false);
    state.put(ClusterState.idealStatePath("db"), db.getRecord());
    Map<String, Map<String, Map<String, String>>> offline = new TreeMap<>();
    layout().get("db").forEach((partition, replicas) -> replicas.keySet()
        .forEach(instance -> TestClusters.place(offline, "db", partition, instance, "OFFLINE")));
    TestClusters.place(offline, "semi", "semi_0", "n2", "ONLINE");
    Map<String, Object> stats = statsOf(state, offline);
    Assert.assertEquals(stats.get("missingTopState"), 0);
    Assert.assertEquals(stats.get("underReplicated"), 0);
  }

  @Test
  public void testConfiguredActiveStates() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_ACTIVE_STATES");
    ResourceConfig config = new ResourceConfig(state.get(ClusterState.resourceConfigPath("db")));
    config.setActiveStatesForMinActiveReplicaCheck(java.util.Collections.singletonList("MASTER"));
    state.put(ClusterState.resourceConfigPath("db"), config.getRecord());
    // Only MASTER counts as active for db, so each of its 3 partitions has 1 of the 2 replicas wanted.
    Assert.assertEquals(statsOf(state, layout()).get("underReplicated"), 3);
  }

  @Test
  public void testTopStateSkipsDroppedListedFirst() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_DROPPED_FIRST");
    StateModelDefinition model = BuiltInStateModelDefinitions.OnlineOffline.getStateModelDefinition();
    ZNRecord record = new ZNRecord(model.getRecord());
    record.setListField("STATE_PRIORITY_LIST", java.util.Arrays.asList("DROPPED", "ONLINE", "OFFLINE"));
    state.put(ClusterState.stateModelDefPath("OnlineOffline"), record);
    Assert.assertEquals(statsOf(state, layout()).get("missingTopState"), 0);
  }

  @Test
  public void testYardstickUsesTopStateScoringKeysFirst() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_SCORING_KEYS");
    ClusterConfig config = state.getClusterConfig();
    config.setInstanceCapacityKeys(java.util.Arrays.asList("CU", "DISK"));
    Map<String, Integer> capacity = new TreeMap<>();
    capacity.put("CU", 100);
    capacity.put("DISK", 100);
    config.setDefaultInstanceCapacityMap(capacity);
    config.setDefaultPartitionWeightMap(capacity);
    config.setPreferredScoringKeys(java.util.Collections.singletonList("DISK"));
    config.setTopStateScoringKeys(java.util.Collections.singletonList("CU"));
    state.setClusterConfig(config);
    Assert.assertEquals(statsOf(state, layout()).get("yardstick.targetKey"), "CU");
  }

  @Test
  public void testFloorOnlyForEqualCapacities() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_FLOOR");
    Assert.assertNotNull(statsOf(state, layout()).get("floor.top.CU"));
    InstanceConfig big = state.getInstanceConfig("n3");
    big.setInstanceCapacityMap(java.util.Collections.singletonMap("CU", 400));
    state.putInstanceConfig(big);
    Assert.assertNull(statsOf(state, layout()).get("floor.top.CU"));
  }

  @Test
  public void testFloorCountsOnlyServingInstances() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_FLOOR_SERVING");
    ResourceConfig config = new ResourceConfig(state.get(ClusterState.resourceConfigPath("db")));
    Map<String, Map<String, Integer>> weights = new TreeMap<>();
    for (String partition : new String[] {ResourceConfig.DEFAULT_PARTITION_KEY, "db_0", "db_1", "db_2"}) {
      weights.put(partition, java.util.Collections.singletonMap("CU", 10));
    }
    config.setPartitionCapacityMap(weights);
    state.put(ClusterState.resourceConfigPath("db"), config.getRecord());
    InstanceConfig evacuating = state.getInstanceConfig("n0");
    evacuating.setInstanceOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.EVACUATE);
    state.putInstanceConfig(evacuating);
    state.remove(ClusterState.liveInstancePath("n3"));
    Map<String, Map<String, Map<String, String>>> layout = new TreeMap<>();
    TestClusters.place(layout, "db", "db_0", "n0", "MASTER");
    TestClusters.place(layout, "db", "db_0", "n1", "SLAVE");
    TestClusters.place(layout, "db", "db_1", "n1", "MASTER");
    TestClusters.place(layout, "db", "db_1", "n2", "SLAVE");
    TestClusters.place(layout, "db", "db_2", "n2", "MASTER");
    TestClusters.place(layout, "db", "db_2", "n1", "SLAVE");
    Map<String, Object> stats = statsOf(state, layout);
    // n1 and n2 serve one top state each, evenly; n0 is evacuating and still holds db_0's.
    Assert.assertEquals(stats.get("skew.top.CU"), 1.0, stats.toString());
    Assert.assertEquals(stats.get("floor.top.CU"), 1.0, stats.toString());
  }

  @Test
  public void testUnderReplicatedCountsReplicasLostWithInstances() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_LOST_REPLICAS");
    for (String dead : new String[] {"n0", "n1", "n3"}) {
      state.remove(ClusterState.liveInstancePath(dead));
    }
    // n2 alone serves: db_1 and db_2 keep one of their two replicas, db_0 none; semi_0 (one replica) is whole.
    Assert.assertEquals(statsOf(state, layout()).get("underReplicated"), 3);
  }

  @Test
  public void testAnyLiveInstanceWantsOnlyServingInstances() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_ANY_LIVE");
    IdealState any = new IdealState("any");
    any.setRebalanceMode(IdealState.RebalanceMode.FULL_AUTO);
    any.setStateModelDefRef("OnlineOffline");
    any.setReplicas(IdealState.IdealStateConstants.ANY_LIVEINSTANCE.name());
    any.setNumPartitions(1);
    any.setPreferenceList("any_0", new java.util.ArrayList<>());
    state.put(ClusterState.idealStatePath("any"), any.getRecord());
    InstanceConfig disabled = state.getInstanceConfig("n3");
    disabled.setInstanceOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE);
    state.putInstanceConfig(disabled);
    Map<String, Map<String, Map<String, String>>> layout = layout();
    for (String instance : new String[] {"n0", "n1", "n2"}) {
      TestClusters.place(layout, "any", "any_0", instance, "ONLINE");
    }
    // n3 is live but disabled: an ONLINE replica on each of the three serving instances is all Helix wants.
    Assert.assertEquals(statsOf(state, layout).get("underReplicated"), 0);
  }

  @Test
  public void testATagNoInstanceCarriesIsUnderReplicated() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_NO_TAGGED");
    IdealState db = state.getIdealStates().get("db");
    db.setInstanceGroupTag("NOT_ON_ANY_INSTANCE");
    state.put(ClusterState.idealStatePath("db"), db.getRecord());
    Map<String, Map<String, Map<String, String>>> layout = layout();
    layout.remove("db");
    Map<String, Object> stats = statsOf(state, layout);
    Assert.assertEquals(stats.get("missingTopState"), 3);
    Assert.assertEquals(stats.get("underReplicated"), 3);
  }

  @Test
  public void testNoReplicasWantedIsNotUnderReplicated() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_ZERO_REPLICAS");
    IdealState semi = state.getIdealStates().get("semi");
    semi.setReplicas("0");
    state.put(ClusterState.idealStatePath("semi"), semi.getRecord());
    Map<String, Map<String, Map<String, String>>> layout = layout();
    layout.remove("semi");
    Assert.assertEquals(statsOf(state, layout).get("underReplicated"), 0);
  }
}
