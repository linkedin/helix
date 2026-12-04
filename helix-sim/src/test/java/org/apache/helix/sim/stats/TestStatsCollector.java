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

import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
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
}
