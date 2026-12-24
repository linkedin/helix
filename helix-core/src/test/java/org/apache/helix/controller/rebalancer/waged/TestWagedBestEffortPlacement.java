package org.apache.helix.controller.rebalancer.waged;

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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.MoreExecutors;
import org.apache.helix.HelixConstants;
import org.apache.helix.HelixRebalanceException;
import org.apache.helix.api.config.StateTransitionThrottleConfig;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.rebalancer.util.WagedRebalanceUtil;
import org.apache.helix.controller.rebalancer.waged.constraints.ConstraintBasedAlgorithmFactory;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModel;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModel.RebalanceScopeType;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModelProvider;
import org.apache.helix.controller.rebalancer.waged.model.OptimalAssignment;
import org.apache.helix.controller.stages.AttributeName;
import org.apache.helix.controller.stages.BestPossibleStateCalcStage;
import org.apache.helix.controller.stages.BestPossibleStateOutput;
import org.apache.helix.controller.stages.ClusterEvent;
import org.apache.helix.controller.stages.ClusterEventType;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.model.BuiltInStateModelDefinitions;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.Message;
import org.apache.helix.model.Partition;
import org.apache.helix.model.Resource;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.monitoring.mbeans.ClusterStatusMonitor;
import org.apache.helix.monitoring.metrics.implementation.RebalanceLatencyGauge;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestWagedBestEffortPlacement {
  private static final String RES = "TestResource";
  private static final String KEY = "PARTITION_COUNT";

  @Test
  public void testBestEffortCannotRunPastAFailedGlobal() throws Exception {
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b", "z3-c"), 1, 3, 2);
    RebalanceAlgorithm failGlobal = model -> {
      Assert.assertEquals(model.getRebalanceScopeType(), RebalanceScopeType.GLOBAL_BASELINE);
      throw new HelixRebalanceException("failed baseline",
          HelixRebalanceException.Type.FAILED_TO_CALCULATE,
          HelixRebalanceException.FailureCategory.NO_CANDIDATE_NODE);
    };
    WagedRebalancer reb = new WagedRebalancer(new MockAssignmentMetadataStore(), failGlobal,
        Optional.empty());
    try {
      reb.setGlobalRebalanceAsyncMode(true);
      CurrentStateOutput current = new CurrentStateOutput();
      reb.computeBestPossibleAssignment(dp, attachCapacity(dp, current), dp.getEnabledLiveInstances(),
          current, failGlobal);
      Assert.fail("Best effort must wait for the global result");
    } catch (HelixRebalanceException failure) {
      Assert.assertEquals(failure.getFailureCategory(),
          HelixRebalanceException.FailureCategory.NO_CANDIDATE_NODE);
    } finally {
      reb.close();
    }
  }

  @Test
  public void testOnlyGlobalExpandsAShortBaseline() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d");
    ResourceAssignment shortPlan = assign("z1-a:ONLINE,z2-b:ONLINE");
    Partition partition = new Partition(RES + "_0");
    for (boolean bestEffort : new boolean[]{false, true}) {
      ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 3, 2, bestEffort, null, 1);
      Set<String> live = dp.getEnabledLiveInstances();
      Assert.assertEquals(calc(dp, live, shortPlan, shortPlan).getReplicaMap(partition),
          shortPlan.getReplicaMap(partition));
      ResourceAssignment full = calc(dp, null, shortPlan, null);
      Assert.assertEquals(full.getReplicaMap(partition).size(), 3);
      Assert.assertEquals(calc(dp, live, full, shortPlan).getReplicaMap(partition).size(), 3);

      // A replacement already covers the unavailable baseline host. No placement is needed.
      ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE");
      ResourceAssignment replacement = assign("z1-a:ONLINE,z2-b:ONLINE,z4-d:ONLINE");
      ClusterModel partial = ClusterModelProvider.generateClusterModelForPartialRebalance(dp,
          attachCapacity(dp, currentStates(replacement)), setOf("z1-a", "z2-b", "z4-d"),
          Collections.singletonMap(RES, baseline), Collections.singletonMap(RES, replacement));
      Assert.assertTrue(partial.getAssignableReplicaMap().isEmpty());
    }
  }

  @Test
  public void testEmergencyRepairsOnlyTheLostAssignment() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f", "z7-g");
    ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE", "z4-d:ONLINE,z5-e:ONLINE");
    Set<String> live = setOf("z1-a", "z2-b", "z4-d", "z5-e", "z6-f", "z7-g");
    CurrentStateOutput current =
        currentStates(assign("z1-a:ONLINE,z2-b:ONLINE", "z4-d:ONLINE,z5-e:ONLINE"));
    for (boolean bestEffort : new boolean[]{false, true}) {
      ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, bestEffort, live, 1);
      ResourceAssignment after = calculateEmergency(dp, live, plan, current);
      Partition lost = new Partition(RES + "_0");
      Partition shortBefore = new Partition(RES + "_1");
      Assert.assertEquals(after.getReplicaMap(lost).size(), 3);
      Assert.assertFalse(after.getReplicaMap(lost).containsKey("z3-c"));
      Assert.assertEquals(after.getReplicaMap(shortBefore), plan.getReplicaMap(shortBefore));
    }
  }

  @Test
  public void testStockScopeOrderAndTemporaryMinimum() throws Exception {
    // P0 has two hosts inside the delay. P1 has one past it.
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f",
        "z7-g", "z8-h", "z9-i");
    ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE",
        "z4-d:ONLINE,z5-e:ONLINE,z6-f:ONLINE");
    Set<String> live = setOf("z1-a", "z4-d", "z5-e", "z7-g", "z8-h", "z9-i");
    Set<String> active = new HashSet<>(live);
    active.addAll(setOf("z2-b", "z3-c"));
    CurrentStateOutput cs = currentStates(assign("z1-a:ONLINE", "z4-d:ONLINE,z5-e:ONLINE"));
    Partition delayed = new Partition(RES + "_0");
    Partition expired = new Partition(RES + "_1");
    for (boolean bestEffort : new boolean[]{false, true}) {
      for (boolean async : new boolean[]{false, true}) {
        ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, bestEffort, live, 1);
        MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
        store.persistBaseline(Collections.singletonMap(RES, plan));
        store.persistBestPossibleAssignment(Collections.singletonMap(RES, plan));
        RebalanceAlgorithm actual = ConstraintBasedAlgorithmFactory.getInstance(
            dp.getClusterConfig().getGlobalRebalancePreference());
        List<ClusterModel> calls = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch done = new CountDownLatch(4);
        RebalanceAlgorithm observed = model -> {
          OptimalAssignment result = actual.calculate(model);
          calls.add(model);
          done.countDown();
          return result;
        };
        WagedRebalancer reb = new WagedRebalancer(store, observed, Optional.empty());
        try {
          reb.setGlobalRebalanceAsyncMode(bestEffort);
          reb.setPartialRebalanceAsyncMode(async);
          ResourceAssignment overlay = reb.computeBestPossibleAssignment(dp, attachCapacity(dp, cs),
              active, cs, observed).get(RES);
          Assert.assertTrue(done.await(10, TimeUnit.SECONDS));
          List<RebalanceScopeType> scopes = calls.stream().map(ClusterModel::getRebalanceScopeType)
              .collect(Collectors.toList());
          Assert.assertEquals(scopes, Arrays.asList(RebalanceScopeType.GLOBAL_BASELINE,
              RebalanceScopeType.EMERGENCY,
              async ? RebalanceScopeType.DELAYED_REBALANCE_OVERWRITES : RebalanceScopeType.PARTIAL,
              async ? RebalanceScopeType.PARTIAL : RebalanceScopeType.DELAYED_REBALANCE_OVERWRITES));
          Assert.assertEquals(calls.get(1).getAssignableReplicaMap().get(RES).stream()
              .map(r -> r.getPartitionName()).collect(Collectors.toList()), Arrays.asList(RES + "_1"));
          Assert.assertEquals(calls.get(async ? 2 : 3).getAssignableReplicaMap().get(RES).stream()
              .map(r -> r.getPartitionName()).collect(Collectors.toList()), Arrays.asList(RES + "_0"));
          Assert.assertTrue(calls.get(async ? 3 : 2).getAssignableReplicaMap().isEmpty());
          Assert.assertEquals(overlay.getReplicaMap(delayed).keySet().stream()
              .filter(live::contains).count(), 2L);
          ResourceAssignment saved = store.getBestPossibleAssignment().get(RES);
          Assert.assertEquals(saved.getReplicaMap(delayed), plan.getReplicaMap(delayed));
          Assert.assertEquals(saved.getReplicaMap(expired).size(), 3);
          Assert.assertFalse(saved.getReplicaMap(expired).containsKey("z6-f"));
        } finally {
          reb.close();
        }
      }
    }
  }

  @Test
  public void testDelayedOverwriteOnlyCoversRecordedHomes() throws Exception {
    // P0 is still starting. Only P1 has a recorded home inside the delay window.
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true,
        setOf("z1-a", "z2-b", "z3-c", "z4-d"), 1);
    ResourceAssignment starting = assign("z1-a:ONLINE", "z2-b:ONLINE");
    CurrentStateOutput cs = currentStates(starting);
    Set<String> active = dp.getAssignableInstances();
    Assert.assertEquals(calculateEmergency(dp, active, starting, cs).getRecord().getMapFields(),
        starting.getRecord().getMapFields());

    ResourceAssignment delayed = assign("z1-a:ONLINE", "z2-b:ONLINE,z5-e:ONLINE");
    ResourceAssignment overlay = calculateEmergency(dp, active, delayed, cs);
    Assert.assertEquals(overlay.getReplicaMap(new Partition(RES + "_0")),
        starting.getReplicaMap(new Partition(RES + "_0")));
    Assert.assertEquals(overlay.getReplicaMap(new Partition(RES + "_1")).keySet().stream()
        .filter(dp.getEnabledLiveInstances()::contains).count(), 2L);
  }

  @Test
  public void testColdStartTrapZeroSpareRemovalAndSkewScaleUp() throws Exception {
    List<InstanceConfig> trapNodes = buildZoneNodes(new int[]{4, 2, 2, 2, 2, 2, 2, 2, 2, 1});
    try {
      calc(buildClusterData(trapNodes, 7, 3, 2, false, null, 1), null, null, null);
      Assert.fail("Default mode should fail on cold-start skewed fault-zone trap");
    } catch (HelixRebalanceException ex) {
      Assert.assertEquals(ex.getFailureCategory(), HelixRebalanceException.FailureCategory.NO_CANDIDATE_NODE);
    }
    ResourceAssignment full = calc(clusterData(trapNodes, 7, 3, 2), null, null, null);
    assertValidPlacement(full, trapNodes, 7, 21, 3);
    List<InstanceConfig> survivors = new ArrayList<>(trapNodes.subList(1, trapNodes.size()));
    ResourceAssignment reduced = calc(clusterData(survivors, 7, 3, 2), null, full, null);
    assertValidPlacement(reduced, survivors, 7, 20, 2);
    survivors.add(buildNodeConfig("zone11-node1", "zone11", 1));
    ResourceAssignment scaledUp = calc(clusterData(survivors, 7, 3, 2), null, reduced, null);
    assertValidPlacement(scaledUp, survivors, 7, 21, 3);
    reduced.getMappedPartitions().forEach(p -> Assert.assertTrue(
        scaledUp.getReplicaMap(p).keySet().containsAll(reduced.getReplicaMap(p).keySet())));
    List<InstanceConfig> skewedNodes = buildZoneNodes(new int[]{10, 2, 2, 1, 1, 1, 1, 1, 1, 1});
    assertValidPlacement(calc(clusterData(skewedNodes, 7, 3, 2), null, null, null), skewedNodes, 7, 18, 2);
    assertZoneEditTieBreakOutcome();
  }

  @Test
  public void testPostDelayReturnSpareNonEvictionAndCapacityCut() throws Exception {
    List<InstanceConfig> t2Configs = buildZoneNodes(new int[]{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1});
    ResourceControllerDataProvider fullCluster = clusterData(t2Configs, 7, 3, 2);
    ResourceAssignment baseline = calc(fullCluster, null, null, null);
    List<Partition> zone5Partitions = baseline.getMappedPartitions().stream()
        .filter(p -> baseline.getReplicaMap(p).containsKey("zone05-node1")
            || baseline.getReplicaMap(p).containsKey("zone05-node2"))
        .sorted(Comparator.comparing(Partition::getPartitionName)).collect(Collectors.toList());
    Partition partitionA = zone5Partitions.get(0);
    Partition partitionB = zone5Partitions.get(1);
    String hostA = baseline.getReplicaMap(partitionA).containsKey("zone05-node1") ? "zone05-node1" : "zone05-node2";
    String hostB = "zone05-node1".equals(hostA) ? "zone05-node2" : "zone05-node1";
    Set<String> degradedLiveSet = new LinkedHashSet<>(fullCluster.getAssignableInstances());
    degradedLiveSet.removeAll(Arrays.asList(hostA, hostB));
    ResourceAssignment degraded =
        calc(buildClusterData(t2Configs, 7, 3, 2, true, degradedLiveSet, 1), degradedLiveSet, baseline, baseline);
    Set<String> oneBack = new LinkedHashSet<>(degradedLiveSet);
    oneBack.add(hostB);
    Partition partition0 = new Partition(RES + "_0");
    ResourceAssignment spareBaseline = new ResourceAssignment(RES);
    spareBaseline.addReplicaMap(partition0,
        ImmutableMap.of("zone01-node1", "ONLINE", "zone02-node1", "ONLINE", "zone03-node1", "ONLINE"));
    ResourceAssignment spareBestPossible = new ResourceAssignment(RES);
    spareBestPossible.addReplicaMap(partition0, ImmutableMap.of("zone01-node1", "ONLINE", "zone04-node1", "ONLINE"));
    Set<String> fourLive =
        new HashSet<>(Arrays.asList("zone01-node1", "zone02-node1", "zone03-node1", "zone04-node1"));
    for (int evenness : new int[]{1, 0}) {
      ResourceAssignment restored = calc(buildClusterData(t2Configs, 7, 3, 2, true, null, evenness),
          fullCluster.getAssignableInstances(), baseline, degraded);
      Assert.assertEquals(restored.getReplicaMap(partitionA).get(hostA), "ONLINE");
      Assert.assertEquals(restored.getReplicaMap(partitionB).get(hostB), "ONLINE");
      ResourceAssignment afterOne =
          calc(buildClusterData(t2Configs, 7, 3, 2, true, oneBack, evenness), oneBack, baseline, degraded);
      Assert.assertEquals(afterOne.getReplicaMap(partitionB).get(hostB), "ONLINE");
      Assert.assertFalse(afterOne.getReplicaMap(partitionA).containsKey(hostB));
      Assert.assertEquals(calc(buildClusterData(buildZoneNodes(new int[]{1, 1, 1, 1}), 1, 3, 2, true, null, evenness),
          fourLive, spareBaseline, spareBestPossible).getReplicaMap(partition0).get("zone04-node1"), "ONLINE");
    }
    ResourceAssignment preCutBaseline = new ResourceAssignment(RES);
    preCutBaseline.addReplicaMap(partition0, Collections.singletonMap("zone02-node1", "ONLINE"));
    preCutBaseline.addReplicaMap(new Partition(RES + "_1"), Collections.singletonMap("zone02-node1", "ONLINE"));
    preCutBaseline.addReplicaMap(new Partition(RES + "_2"), Collections.singletonMap("zone01-node1", "ONLINE"));
    ResourceControllerDataProvider cutCluster = clusterData(buildZoneNodes(new int[]{1, 1}), 3, 1, 1);
    cutCluster.getIdealState(RES).setMaxPartitionsPerInstance(3);
    Assert.assertEquals(calc(cutCluster, null, preCutBaseline, null)
        .getReplicaMap(new Partition(RES + "_2")).get("zone01-node1"), "ONLINE");
  }

  @Test
  public void testEmergencyDoesNotRedirectAnActiveTarget() throws Exception {
    // z1-b could take P0 and free z3-a for P1, but no assigned host is inactive.
    List<InstanceConfig> nodes = hostList("z1-a", "z1-b", "z2-a", "z3-a");
    ResourceAssignment plan = assign("z2-a:ONLINE,z3-a:ONLINE", "z1-a:ONLINE");
    ResourceAssignment baseline = assign("z1-b:ONLINE,z2-a:ONLINE", "z1-a:ONLINE,z3-a:ONLINE");
    ResourceAssignment serving = assign("z2-a:ONLINE", "z1-a:ONLINE");
    for (int replicas : new int[]{2, 3}) {
      IdealState target = firstMapping(clusterData(nodes, 2, replicas, 2), baseline, plan,
          currentStates(serving));
      Assert.assertEquals(target.getRecord().getMapFields(), plan.getRecord().getMapFields());
    }
    CurrentStateOutput sent = currentStates(serving, pendingMessage(RES + "_0", "z3-a"));
    IdealState target = firstMapping(clusterData(nodes, 2, 2, 2), baseline, plan, sent);
    Assert.assertEquals(target.getRecord().getMapFields(), plan.getRecord().getMapFields());

    // The same plan and empty CURRENTSTATE after a restart are not a new bootstrap.
    nodes.get(3).setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
    ResourceControllerDataProvider down = clusterData(nodes, 2, 2, 1);
    down.getClusterConfig().setDelayRebalaceEnabled(true);
    down.getClusterConfig().setRebalanceDelayTime(3600 * 1000L);
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    syncPass(down, plan, currentStates(serving), store);
    ResourceAssignment delayed = store.getBestPossibleAssignment().get(RES);
    Assert.assertEquals(delayed.getRecord().getMapFields(), plan.getRecord().getMapFields());
    nodes.get(3).setInstanceOperation(InstanceConstants.InstanceOperation.ENABLE);
    target = firstMapping(clusterData(nodes, 2, 2, 1), baseline, delayed, currentStates(serving));
    Assert.assertEquals(target.getRecord().getMapFields(), plan.getRecord().getMapFields());
  }

  @Test
  public void testRestoredHomeIsNotAnUnsentBootstrap() throws Exception {
    // z3-a has P0 on disk but no CURRENTSTATE yet. z1-b cannot take P1.
    ResourceControllerDataProvider dp =
        clusterData(hostList("z1-a", "z1-b", "z2-a", "z3-a"), 2, 2, 1);
    ResourceAssignment shortPlan = assign("z2-a:ONLINE", "z1-a:ONLINE");
    shortPlan.getRecord().setListField(RES + "_0", Collections.singletonList("z3-a"));
    ResourceAssignment baseline = assign("z1-b:ONLINE,z2-a:ONLINE", "z1-a:ONLINE,z3-a:ONLINE");
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, baseline));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, shortPlan));
    WagedRebalancer reb = newSyncRebalancer(dp, store);
    try {
      reb.getChangeDetector().updateSnapshots(dp);
      // Another pipeline can run before the first message is dispatched.
      for (int pass = 0; pass < 2; pass++) {
        IdealState target = compute(reb, dp, currentStates(shortPlan));
        Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z3-a"), "ONLINE",
            "pass " + pass);
        Assert.assertEquals(target.getInstanceStateMap(RES + "_1").keySet(), setOf("z1-a"));
      }
      compute(reb, dp, currentStates(assign("z2-a:ONLINE,z3-a:ONLINE", "z1-a:ONLINE")));
      Assert.assertTrue(store.getBestPossibleAssignment().get(RES).getRecord().getListFields()
          .isEmpty());
    } finally {
      reb.close();
    }
  }

  @Test
  public void testHomePriorityPreservesReplicaRoles() throws Exception {
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b"), 1, 2, 1);
    dp.getIdealState(RES).setStateModelDefRef("MasterSlave");
    ResourceAssignment plan = assign("z1-a:SLAVE,z2-b:MASTER");
    ResourceAssignment baseline = assign("z1-a:MASTER,z2-b:SLAVE");
    CurrentStateOutput cs = currentStates(plan);
    Map<String, Resource> resources = attachCapacity(dp, cs);
    Map<String, ResourceAssignment> prior = Collections.singletonMap(RES, plan);
    ClusterModel model = ClusterModelProvider.generateClusterModelForPartialRebalance(dp, resources,
        dp.getEnabledLiveInstances(), Collections.singletonMap(RES, baseline), prior);
    ClusterModelProvider.attachCurrentStateHoldings(model, dp, resources, cs);
    RebalanceAlgorithm algorithm = ConstraintBasedAlgorithmFactory
        .getInstance(dp.getClusterConfig().getGlobalRebalancePreference());
    ResourceAssignment result =
        WagedRebalanceUtil.calculateAssignment(model, algorithm, prior).get(RES);
    Assert.assertEquals(result.getRecord().getMapFields(), plan.getRecord().getMapFields());
  }

  @Test
  public void testAsyncReturnAfterDelay() throws Exception {
    // Check the first mapping. A later pass can hide a drop followed by a re-add.
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE");
    for (boolean replaced : new boolean[]{false, true}) {
      List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c");
      if (replaced) {
        nodes.add(buildNodeConfig("z4-spare", "z4", 1));
      }
      ResourceAssignment plan = replaced ? assign("z1-a:ONLINE,z2-b:ONLINE,z4-spare:ONLINE")
          : assign("z1-a:ONLINE,z2-b:ONLINE");
      CurrentStateOutput cs = currentStates(plan);
      cs.setCurrentState(RES, new Partition(RES + "_0"), "z3-c", "OFFLINE");
      ResourceControllerDataProvider dp = clusterData(nodes, 1, 3, 2);
      IdealState target = firstMapping(dp, baseline, plan, cs);
      Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z3-c"),
          replaced ? "DROPPED" : "OFFLINE");
      target = mapping(dp, baseline, plan, cs, false);
      Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z3-c"),
          replaced ? "DROPPED" : "ONLINE");

      // DISABLE takes the copy offline. Expiry alone is not a replacement.
      nodes.get(2).setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
      target = firstMapping(clusterData(nodes, 1, 3, 2), baseline, plan, cs);
      Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z3-c"),
          replaced ? "DROPPED" : "OFFLINE");
    }
  }

  @Test
  public void testReturnDuringSameZoneBootstrapKeepsItsSlot() throws Exception {
    // P0 is already bootstrapping on z1-b. Reviving z1-a duplicates the zone;
    // planning P1 there blocks both shards until z1-a has released P0.
    List<InstanceConfig> nodes = hostList("z1-a", "z1-b", "z2-a", "z3-a", "z4-a");
    ResourceControllerDataProvider dp = clusterData(nodes, 2, 3, 2);
    ResourceAssignment plan = assign("z1-b:ONLINE,z2-a:ONLINE", "z3-a:ONLINE,z4-a:ONLINE");
    CurrentStateOutput cs = currentStates(
        assign("z1-a:OFFLINE,z2-a:ONLINE", "z3-a:ONLINE,z4-a:ONLINE"),
        pendingMessage(RES + "_0", "z1-b"));
    IdealState target = firstMapping(dp, plan, plan, cs);
    Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z1-a"), "OFFLINE");
    Assert.assertFalse(target.getPreferenceList(RES + "_1").contains("z1-a"));

    // The replacement can be a temporary MIN copy, absent from the persisted plan.
    ResourceAssignment delayed = assign("z1-a:ONLINE,z2-a:ONLINE", "z3-a:ONLINE,z4-a:ONLINE");
    delayed.getRecord().setListField(RES + "_0", Collections.singletonList("z1-a"));
    target = firstMapping(dp, delayed, delayed, cs);
    Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z1-a"), "OFFLINE");
    Assert.assertTrue(target.getPreferenceList(RES + "_0").contains("z1-b"));

    // Even after z1-b comes online, do not delete z1-a with only one active peer.
    ResourceAssignment one = assign("z1-b:ONLINE");
    dp = clusterData(hostList("z1-a", "z1-b"), 1, 3, 2);
    target = firstMapping(dp, one, one, currentStates(assign("z1-a:OFFLINE,z1-b:ONLINE")));
    Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z1-a"), "OFFLINE");
  }

  @Test
  public void testReleasedZonePeerCanCoverAnotherMinimum() throws Exception {
    // The temporary copy replaced z1-old in its own zone. After z1-old drops the
    // duplicate, it is the only slot that can bring the other partition back to MIN.
    List<InstanceConfig> nodes = hostList("z1-old", "z1-new", "z2-b", "z3-c", "z4-d", "z5-e");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true,
        setOf("z1-old", "z1-new", "z2-b", "z3-c"), 1);
    ResourceAssignment prior = assign("z1-old:ONLINE,z2-b:ONLINE", "z3-c:ONLINE,z4-d:ONLINE,z5-e:ONLINE");
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, new ResourceAssignment(prior.getRecord())));
    prior.getRecord().setListField(RES + "_0", Arrays.asList("z1-old", "z1-new"));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, prior));
    RebalanceAlgorithm algorithm = ConstraintBasedAlgorithmFactory.getInstance(
        dp.getClusterConfig().getGlobalRebalancePreference());
    WagedRebalancer reb = new WagedRebalancer(store, algorithm, Optional.empty());
    try {
      reb.setPartialRebalanceAsyncMode(false);
      for (boolean released : new boolean[]{false, true}) {
        CurrentStateOutput cs = currentStates(assign("z1-new:ONLINE,z2-b:ONLINE", "z3-c:ONLINE"));
        if (!released) {
          cs.setCurrentState(RES, new Partition(RES + "_0"), "z1-old", "OFFLINE");
        }
        ResourceAssignment target = reb.emergencyRebalance(dp, attachCapacity(dp, cs),
            dp.getAssignableInstances(), cs, algorithm).get(RES);
        Assert.assertEquals(target.getReplicaMap(new Partition(RES + "_1")).containsKey("z1-old"), released);
      }
      Assert.assertEquals(store.getBestPossibleAssignment().get(RES).getRecord().getMapFields(),
          assign("z1-new:ONLINE,z2-b:ONLINE", "z3-c:ONLINE,z4-d:ONLINE,z5-e:ONLINE")
              .getRecord().getMapFields());
    } finally {
      reb.close();
    }
  }

  @Test
  public void testShortBaselineReleasesReplacedDiskAfterMinimumIsServing() throws Exception {
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z1-b", "z2-c"), 1, 3, 2);
    ResourceAssignment plan = assign("z1-b:ONLINE,z2-c:ONLINE");
    CurrentStateOutput current = currentStates(assign("z1-a:OFFLINE,z1-b:ONLINE,z2-c:ONLINE"));
    for (boolean async : new boolean[]{false, true}) {
      IdealState target = mapping(dp, plan, plan, current, async);
      Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z1-a"), "DROPPED");
      ResourceAssignment stale = assign("z1-a:ONLINE,z2-c:ONLINE,z3-d:ONLINE");
      target = mapping(dp, stale, plan, current, async);
      Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z1-a"), "DROPPED");
    }
  }

  @Test
  public void testCleanDiskWaitsForReplacementBeforeReuse() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z1-b", "z2-a", "z3-a");
    ResourceAssignment saved = assign("z2-a:ONLINE,z3-a:ONLINE", "z1-a:ONLINE");
    ResourceAssignment serving = assign("z2-a:ONLINE", "z1-a:ONLINE");
    Set<String> live = setOf("z1-a", "z1-b", "z2-a");
    ResourceControllerDataProvider down = buildClusterData(nodes, 2, 2, 1, true, live, 1);
    ResourceAssignment plan = calculateEmergency(down, live, saved, currentStates(serving));
    Assert.assertEquals(plan.getReplicaMap(new Partition(RES + "_0")).get("z1-b"), "ONLINE");

    ResourceControllerDataProvider dp = clusterData(nodes, 2, 2, 1);
    WagedRebalancer reb = newSyncRebalancer(dp);
    try {
      reb.getAssignmentMetadataStore().persistBestPossibleAssignment(
          Collections.singletonMap(RES, plan));
      CurrentStateOutput pending = currentStates(serving, pendingMessage(RES + "_0", "z1-b"));
      Assert.assertFalse(compute(reb, dp, pending).getPreferenceList(RES + "_1").contains("z3-a"));
      compute(reb, dp, currentStates(plan));
      Assert.assertEquals(compute(reb, dp, currentStates(plan))
          .getInstanceStateMap(RES + "_1").get("z3-a"), "ONLINE");
    } finally {
      reb.close();
    }
  }

  @Test
  public void testCleanJoinWaitsForAsyncPartial() throws Exception {
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b", "z3-c"), 1, 3, 2);
    ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE");
    SignallingStore store = new SignallingStore();
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, plan));
    WagedRebalancer reb = newSyncRebalancer(dp, store);
    try {
      reb.setPartialRebalanceAsyncMode(true);
      IdealState first = compute(reb, dp, currentStates(plan));
      Assert.assertEquals(first.getRecord().getMapFields(), plan.getRecord().getMapFields());
      Assert.assertTrue(store.updated.await(10, TimeUnit.SECONDS));
      IdealState next = compute(reb, dp, currentStates(plan));
      Assert.assertEquals(next.getInstanceStateMap(RES + "_0").get("z3-c"), "ONLINE");
    } finally {
      reb.close();
    }
  }

  private static class SignallingStore extends MockAssignmentMetadataStore {
    final CountDownLatch updated = new CountDownLatch(1);

    @Override
    public synchronized boolean asyncUpdateBestPossibleAssignmentCache(
        Map<String, ResourceAssignment> next, int version) {
      boolean changed = super.asyncUpdateBestPossibleAssignmentCache(next, version);
      if (changed) {
        updated.countDown();
      }
      return changed;
    }
  }

  @Test
  public void testCapacityArrivesBeforeApplyingPartial() throws Exception {
    // Only P0 can use the last pod in z1. Either the pod or its baseline may arrive last.
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z5-d", "z4-e", "z1-f");
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE,z4-e:ONLINE",
        "z3-c:ONLINE,z5-d:ONLINE,z1-f:ONLINE");
    ResourceAssignment live = assign("z2-b:ONLINE,z3-c:ONLINE", "z1-a:ONLINE,z5-d:ONLINE");
    for (String event : Arrays.asList("join", "registered", "baseline", "pending")) {
      boolean pending = event.equals("pending");
      boolean lateBaseline = event.equals("baseline");
      ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true,
          lateBaseline ? null : setOf("z1-a", "z2-b", "z3-c", "z5-d", "z4-e"), 1);
      SignallingStore store = new SignallingStore();
      store.persistBaseline(Collections.singletonMap(RES, lateBaseline
          ? assign("z2-b:ONLINE,z3-c:ONLINE,z4-e:ONLINE", "z1-a:ONLINE,z5-d:ONLINE") : baseline));
      store.persistBestPossibleAssignment(Collections.singletonMap(RES, live));
      WagedRebalancer reb = newSyncRebalancer(dp, store);
      try {
        reb.setPartialRebalanceAsyncMode(true);
        reb.getChangeDetector().updateSnapshots(dp);
        if (event.equals("registered")) {
          // The last pod counts as active for delay, but it has no session yet.
          CurrentStateOutput current = currentStates(live);
          reb.computeBestPossibleAssignment(dp, attachCapacity(dp, current),
              dp.getAssignableInstances(), current, ConstraintBasedAlgorithmFactory.getInstance(
                  dp.getClusterConfig().getGlobalRebalancePreference()));
        } else {
          compute(reb, dp, currentStates(live));
        }
        Assert.assertTrue(store.updated.await(10, TimeUnit.SECONDS));
        Assert.assertTrue(store.getBestPossibleAssignment().get(RES)
            .getReplicaMap(new Partition(RES + "_0")).containsKey("z4-e"));

        reb.close();
        if (lateBaseline) {
          store.persistBaseline(Collections.singletonMap(RES, baseline));
        }
        ResourceControllerDataProvider all = clusterData(nodes, 2, 3, 2);
        reb = newSyncRebalancer(all, store);
        reb.setPartialRebalanceAsyncMode(true);
        reb.getChangeDetector().updateSnapshots(all);
        CurrentStateOutput cs = pending ? currentStates(live, pendingMessage(RES + "_0", "z4-e"))
            : currentStates(live);
        IdealState target = compute(reb, all, cs);
        Assert.assertEquals(target.getPreferenceList(RES + "_0").contains("z4-e"), pending);
        reb.setPartialRebalanceAsyncMode(false);
        target = compute(reb, all, cs);
        Assert.assertEquals(target.getPreferenceList(RES + "_0").contains("z1-f"), !pending);
        Assert.assertEquals(target.getPreferenceList(RES + "_1").contains("z4-e"), !pending);
      } finally {
        reb.close();
      }
    }
  }

  @Test
  public void testReturningDiskBeatsUnsentReplacement() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-old", "z4-spare");
    nodes.forEach(node -> node.setDomain(node.getDomain() + ",id=app-" + node.getInstanceName()));
    ResourceControllerDataProvider dp = clusterData(nodes, 1, 3, 2);
    dp.getClusterConfig().setTopology("/zone/instance/id");
    ResourceAssignment prior = assign("z1-a:ONLINE,z2-b:ONLINE");
    ResourceAssignment proposed = assign("z1-a:ONLINE,z2-b:ONLINE,z4-spare:ONLINE");
    String name = RES + "_0";
    prior.getRecord().setListField(name, Collections.singletonList("app-z3-old"));
    proposed.getRecord().setListField(name, Collections.singletonList("app-z3-old"));
    for (boolean carried : new boolean[]{false, true}) {
      CurrentStateOutput cs = currentStates(prior);
      if (carried) {
        cs.setCurrentState(RES, new Partition(name), "z3-old", "OFFLINE");
      }
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      store.persistBaseline(Collections.singletonMap(RES, proposed));
      store.persistBestPossibleAssignment(Collections.singletonMap(RES, prior));
      store.cachePartial(Collections.singletonMap(RES, proposed),
          new AssignmentMetadataStore.PendingPartial(store.getBestPossibleVersion() + 1,
              setOf("z1-a", "z2-b", "z4-spare"), store.getBaseline(), store.getBestPossibleAssignment()));
      WagedRebalancer reb = newSyncRebalancer(dp, store);
      try {
        reb.getChangeDetector().updateSnapshots(dp);
        IdealState next = compute(reb, dp, cs);
        Assert.assertEquals(next.getInstanceStateMap(name),
            ImmutableMap.of("z1-a", "ONLINE", "z2-b", "ONLINE", "z3-old", "ONLINE"));
      } finally {
        reb.close();
      }
    }
  }

  @Test
  public void testUnsentBaselineChoiceMustNotBlockMinimum() throws Exception {
    // z3-c was the last free host. Now z2-d can take P0, but P1 still needs z3-c.
    ResourceControllerDataProvider dp = buildClusterData(
        hostList("z1-a", "z2-b", "z3-c", "z2-d", "z4-e", "z5-f"), 2, 3, 2, true,
        setOf("z1-a", "z2-b", "z3-c", "z2-d"), 1);
    ResourceAssignment live = assign("z1-a:ONLINE", "z2-b:ONLINE");
    Map<String, ResourceAssignment> baseline = Collections.singletonMap(RES,
        assign("z1-a:ONLINE,z3-c:ONLINE,z2-d:ONLINE", "z2-b:ONLINE,z4-e:ONLINE,z5-f:ONLINE"));
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(baseline);
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, live));
    store.cachePartial(Collections.singletonMap(RES, assign("z1-a:ONLINE,z3-c:ONLINE", "z2-b:ONLINE")),
        new AssignmentMetadataStore.PendingPartial(store.getBestPossibleVersion() + 1,
            setOf("z1-a", "z2-b", "z3-c"), baseline, Collections.singletonMap(RES, live)));
    WagedRebalancer reb = newSyncRebalancer(dp, store);
    try {
      reb.getChangeDetector().updateSnapshots(dp);
      IdealState result = compute(reb, dp, currentStates(live));
      Assert.assertEquals(result.getRecord().getMapFields(),
          assign("z1-a:ONLINE,z2-d:ONLINE", "z2-b:ONLINE,z3-c:ONLINE").getRecord().getMapFields());
    } finally {
      reb.close();
    }
  }

  @Test
  public void testPartialCannotClaimTheTemporaryMinSlot() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true,
        setOf("z1-a", "z2-b", "z5-e", "z6-f"), 1);
    ResourceAssignment prior = assign("z1-a:ONLINE,z2-b:ONLINE", "z3-c:ONLINE,z4-d:ONLINE,z5-e:ONLINE");
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE,z6-f:ONLINE",
        "z3-c:ONLINE,z4-d:ONLINE,z5-e:ONLINE");
    SignallingStore store = new SignallingStore();
    store.persistBaseline(Collections.singletonMap(RES, baseline));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, prior));
    RebalanceAlgorithm algorithm = ConstraintBasedAlgorithmFactory.getInstance(
        dp.getClusterConfig().getGlobalRebalancePreference());
    WagedRebalancer reb = new WagedRebalancer(store, algorithm, Optional.empty());
    try {
      reb.setPartialRebalanceAsyncMode(true);
      CurrentStateOutput cs = currentStates(assign("z1-a:ONLINE,z2-b:ONLINE", "z5-e:ONLINE"));
      ResourceAssignment overlay = reb.emergencyRebalance(dp, attachCapacity(dp, cs),
          dp.getAssignableInstances(), cs, algorithm).get(RES);
      Assert.assertEquals(overlay.getReplicaMap(new Partition(RES + "_1")).get("z6-f"), "ONLINE");
      // Partial records the two absent homes, but neither partition owns z6-f permanently.
      Assert.assertTrue(store.updated.await(10, TimeUnit.SECONDS));
      Assert.assertEquals(store.getBestPossibleAssignment().get(RES).getRecord().getMapFields(),
          prior.getRecord().getMapFields());
    } finally {
      reb.close();
    }
  }

  @Test
  public void testPartialRechecksNewSlotClaimsWithoutMembershipChange() throws Exception {
    String other = "Other";
    Set<String> live = setOf("z1-a", "z2-b");
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b"), 2, 2, 1);
    dp.setIdealStates(Arrays.asList(dp.getIdealState(RES), buildIdealState(other, 1, 1, 1, 1, null)));
    Map<String, ResourceAssignment> before = Collections.singletonMap(RES, assign("z1-a:ONLINE"));
    Map<String, ResourceAssignment> proposed =
        Collections.singletonMap(RES, assign("z1-a:ONLINE,z2-b:ONLINE"));
    AssignmentManager reader = new AssignmentManager(new RebalanceLatencyGauge("read", 1000));
    for (boolean clusterCap : new boolean[]{true, false}) {
      dp.getClusterConfig().setMaxPartitionsPerInstance(clusterCap ? 1 : -1);
      for (String resource : Arrays.asList(RES, other)) {
        for (boolean pending : new boolean[]{true, false}) {
          MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
          store.persistBaseline(proposed);
          store.cachePartial(proposed, new AssignmentMetadataStore.PendingPartial(1, live, proposed, before));
          CurrentStateOutput cs = currentStates(before.get(RES));
          Partition part = new Partition(resource + (resource.equals(RES) ? "_1" : "_0"));
          if (pending) {
            cs.setPendingMessage(resource, part, "z2-b", pendingMessage(part.getPartitionName(), "z2-b"));
          } else {
            cs.setCurrentState(resource, part, "z2-b", "ONLINE");
          }
          ResourceAssignment dispatch = reader.getBestPossibleForDispatch(store, dp, cs,
              setOf(RES, other)).get(RES);
          Assert.assertEquals(dispatch.getRecord().getMapFields(),
              (clusterCap || resource.equals(RES) ? before : proposed).get(RES).getRecord().getMapFields());
        }
      }
    }
  }

  @Test
  public void testFailedWriteDoesNotConsumePartialValidation() throws Exception {
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b", "z3-c"), 1, 3, 2);
    ResourceAssignment prior = assign("z1-a:ONLINE,z2-b:ONLINE");
    Map<String, ResourceAssignment> proposed =
        Collections.singletonMap(RES, assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE"));
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore() {
      @Override
      public void persistBestPossibleAssignment(Map<String, ResourceAssignment> assignment) {
        if (getBestPossibleVersion() > 0) {
          throw new IllegalStateException("write failed");
        }
        super.persistBestPossibleAssignment(assignment);
      }
    };
    store.persistBaseline(proposed);
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, prior));
    store.cachePartial(proposed, new AssignmentMetadataStore.PendingPartial(
        store.getBestPossibleVersion() + 1, setOf("z1-a", "z2-b"), proposed,
        Collections.singletonMap(RES, prior)));
    WagedRebalancer reb = newSyncRebalancer(dp, store);
    try {
      reb.getChangeDetector().updateSnapshots(dp);
      compute(reb, dp, currentStates(prior));
      Assert.fail("A failed metadata write must propagate");
    } catch (HelixRebalanceException expected) {
      Assert.assertEquals(expected.getFailureCategory(), HelixRebalanceException.FailureCategory.METADATA_STORE_IO);
    } finally {
      reb.close();
    }
    AssignmentManager reader = new AssignmentManager(new RebalanceLatencyGauge("read", 1000));
    Assert.assertEquals(reader.getBestPossibleForDispatch(store, dp, currentStates(prior),
        Collections.singleton(RES)).get(RES).getRecord().getMapFields(), prior.getRecord().getMapFields());
    RebalanceAlgorithm failGlobal = model -> {
      throw new HelixRebalanceException("global failed", HelixRebalanceException.Type.FAILED_TO_CALCULATE);
    };
    reb = new WagedRebalancer(store, failGlobal, Optional.empty());
    try {
      IdealState fallback = compute(reb, dp, currentStates(prior));
      Assert.assertTrue(reb.getConvergenceStatus().isLastKnownGoodFallback());
      Assert.assertEquals(fallback.getRecord().getMapFields(), prior.getRecord().getMapFields());
    } finally {
      reb.close();
    }
  }

  @Test
  public void testTemporaryBootstrapLostBeforePendingWasObserved() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-temp");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 3, 2, true, setOf("z1-a"), 1);
    dp.getClusterConfig().setPersistBestPossibleAssignment(true);
    IdealState desired = dp.getIdealState(RES);
    String part = RES + "_0";
    desired.setPreferenceList(part, Arrays.asList("z1-a", "z2-b", "z3-c", "z4-temp"));
    ResourceAssignment prior = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE");
    for (String target : Arrays.asList("ONLINE", "OFFLINE")) {
      desired.setInstanceStateMap(part, ImmutableMap.of("z1-a", "ONLINE", "z4-temp", target));
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      syncPass(dp, prior, currentStates(assign("z1-a:ONLINE")), store);
      ResourceAssignment saved = store.getBestPossibleAssignment().get(RES);
      Assert.assertEquals(saved.getReplicaMap(new Partition(part)), Collections.singletonMap("z1-a", "ONLINE"));
      Assert.assertEquals(saved.getRecord().getListField(part).contains("z4-temp"), target.equals("ONLINE"));
    }
  }

  @Test
  public void testTemporaryMinCopyIsRememberedButNotCounted() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d");
    nodes.get(1).setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
    ResourceControllerDataProvider dp = clusterData(nodes, 1, 3, 2);
    dp.getClusterConfig().setDelayRebalaceEnabled(true);
    dp.getClusterConfig().setRebalanceDelayTime(3600 * 1000L);
    ResourceAssignment prior = assign("z1-a:ONLINE,z2-b:ONLINE,z4-d:ONLINE");
    for (CurrentStateOutput cs : Arrays.asList(
        currentStates(assign("z1-a:ONLINE,z2-b:OFFLINE,z3-c:ONLINE,z4-d:ONLINE")),
        currentStates(assign("z1-a:ONLINE,z2-b:OFFLINE,z4-d:ONLINE"),
            pendingMessage(RES + "_0", "z3-c")))) {
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      syncPass(dp, prior, cs, store);
      ResourceAssignment plan = store.getBestPossibleAssignment().get(RES);
      Assert.assertEquals(plan.getRecord().getMapFields(), prior.getRecord().getMapFields());
      Assert.assertEquals(plan.getRecord().getListField(RES + "_0"), Arrays.asList("z2-b", "z3-c"));
    }
  }

  @Test
  public void testCompetingMinCopiesRespectTheOnlySpare() throws Exception {
    // Both partitions have two hosts in the delay window. The only spare is
    // already bootstrapping one of them, or has restarted with that data.
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f", "z7-g");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true,
        setOf("z1-a", "z4-d", "z7-g"), 1);
    ResourceAssignment current = assign("z1-a:ONLINE", "z4-d:ONLINE");
    for (String owner : Arrays.asList(RES + "_0", RES + "_1")) {
      ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE",
          "z4-d:ONLINE,z5-e:ONLINE,z6-f:ONLINE");
      CurrentStateOutput pending = currentStates(current, pendingMessage(owner, "z7-g"));
      Assert.assertEquals(calculateEmergency(dp, dp.getAssignableInstances(), plan, pending)
          .getReplicaMap(new Partition(owner)).get("z7-g"), "ONLINE");
      plan.getRecord().setListField(owner, Collections.singletonList("z7-g"));
      Assert.assertEquals(calculateEmergency(dp, dp.getAssignableInstances(), plan,
          currentStates(current)).getReplicaMap(new Partition(owner)).get("z7-g"), "ONLINE");
    }
  }

  @Test
  public void testReturnAndAnotherExpiryInSamePass() throws Exception {
    // The last P0 host expires as z5-e returns without a previous session record.
    // Even though P0 is empty, the returning slot belongs to P1.
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f");
    Set<String> live = setOf("z4-d", "z5-e");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true, live, 1);
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE",
        "z4-d:ONLINE,z5-e:ONLINE,z6-f:ONLINE");
    CurrentStateOutput cs = new CurrentStateOutput();
    cs.setCurrentState(RES, new Partition(RES + "_1"), "z4-d", "ONLINE");
    ResourceAssignment shortPlan = assign("z3-c:ONLINE", "z4-d:ONLINE");
    IdealState target = firstMapping(dp, baseline, shortPlan, cs);
    Assert.assertTrue(target.getPreferenceList(RES + "_0").isEmpty());
    Assert.assertEquals(target.getInstanceStateMap(RES + "_1").keySet(), setOf("z4-d"));
    target = mapping(dp, baseline, shortPlan, cs, false);
    Assert.assertEquals(target.getInstanceStateMap(RES + "_1").keySet(), live);

    // A second P1 host expires in this pass too. The baseline agrees with every
    // surviving copy but points z5-e at P0. The saved P1 home is stronger evidence.
    ResourceAssignment previous = assign("z1-a:ONLINE", "z4-d:ONLINE,z6-f:ONLINE");
    previous.getRecord().setListField(RES + "_1", Collections.singletonList("z5-e"));
    ResourceAssignment stale = assign("z1-a:ONLINE,z2-b:ONLINE,z5-e:ONLINE",
        "z3-c:ONLINE,z4-d:ONLINE,z6-f:ONLINE");
    target = firstMapping(dp, stale, previous, cs);
    Assert.assertTrue(target.getPreferenceList(RES + "_0").isEmpty());
    Assert.assertEquals(target.getInstanceStateMap(RES + "_1").keySet(), live);
  }

  @Test
  public void testCleanReturnUsesLastPlacementNotStaleBaseline() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d");
    nodes.forEach(n -> n.setDomain(n.getDomain() + ",id=app-" + n.getInstanceName()));
    ResourceAssignment actual = assign("z1-a:ONLINE,z3-c:ONLINE", "z2-b:ONLINE,z4-d:ONLINE");
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE", "z3-c:ONLINE,z4-d:ONLINE");
    Set<String> live = setOf("z4-d");
    ResourceControllerDataProvider down = buildClusterData(nodes, 2, 2, 1, true, live, 1);
    down.getClusterConfig().setTopology("/zone/instance/id");
    CurrentStateOutput cs = new CurrentStateOutput();
    Partition p1 = new Partition(RES + "_1");
    cs.setCurrentState(RES, p1, "z4-d", "ONLINE");
    ResourceAssignment shortPlan = calculateEmergency(down, live, actual, cs);
    Assert.assertEquals(shortPlan.getReplicaMap(p1).keySet(), live);

    // The new instance name is different, but the logical ID and the disk did not change.
    nodes.set(1, buildNodeConfig("z2-new", "z2", 1));
    nodes.get(1).setDomain("zone=z2,instance=z2-new,id=app-z2-b");
    live = setOf("z4-d", "z2-new");
    ResourceControllerDataProvider back = buildClusterData(nodes, 2, 2, 1, true, live, 1);
    back.getClusterConfig().setTopology("/zone/instance/id");
    IdealState target = firstMapping(back, baseline, shortPlan, cs);
    Assert.assertEquals(target.getInstanceStateMap(p1.getPartitionName()).keySet(), setOf("z4-d"));
    target = mapping(back, baseline, shortPlan, cs, false);
    Assert.assertEquals(target.getInstanceStateMap(p1.getPartitionName()).keySet(), live);
  }

  @Test
  public void testShortFallbackRecoversOnlyPlannedHolders() throws Exception {
    ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE");
    String holders = "z1-a:ONLINE,z2-b:ONLINE,z3-c:OFFLINE";
    assertFallback("OnlineOffline", plan, holders, holders);
    assertFallback("OnlineOffline", plan, "z1-a:OFFLINE,z2-b:ONLINE,z3-c:OFFLINE", holders);
    assertFallback("OnlineOffline", new ResourceAssignment(RES), holders, holders);
  }

  @Test
  public void testShortFallbackKeepsOrReplacesTheMaster() throws Exception {
    ResourceAssignment plan = assign("z1-a:MASTER,z2-b:SLAVE");
    String holders = "z1-a:SLAVE,z3-c:MASTER";
    assertFallback("MasterSlave", plan, holders, holders);
    assertFallback("MasterSlave", plan, "z1-a:SLAVE", "z1-a:MASTER");
  }

  private static void assertFallback(String model, ResourceAssignment plan, String current,
      String expected) throws HelixRebalanceException {
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b", "z3-c"), 1, 3, 2);
    dp.getIdealState(RES).setStateModelDefRef(model);
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, plan));
    WagedRebalancer reb = new WagedRebalancer(store, ignored -> {
      throw new HelixRebalanceException("injected failure",
          HelixRebalanceException.Type.FAILED_TO_CALCULATE);
    }, Optional.empty());
    try {
      IdealState target = compute(reb, dp, currentStates(assign(current)));
      Assert.assertTrue(reb.getConvergenceStatus().isLastKnownGoodFallback());
      Assert.assertEquals(target.getRecord().getMapFields(),
          assign(expected).getRecord().getMapFields());
    } finally {
      reb.close();
    }
  }

  private static IdealState firstMapping(ResourceControllerDataProvider dp,
      ResourceAssignment baseline, ResourceAssignment plan, CurrentStateOutput cs)
      throws HelixRebalanceException {
    return mapping(dp, baseline, plan, cs, true);
  }

  private static IdealState mapping(ResourceControllerDataProvider dp, ResourceAssignment baseline,
      ResourceAssignment plan, CurrentStateOutput cs, boolean asyncPartial)
      throws HelixRebalanceException {
    WagedRebalancer reb = newSyncRebalancer(dp);
    try {
      reb.setPartialRebalanceAsyncMode(asyncPartial);
      AssignmentMetadataStore store = reb.getAssignmentMetadataStore();
      // Model an existing cluster where the join event was already consumed.
      reb.getChangeDetector().updateSnapshots(dp);
      store.persistBaseline(Collections.singletonMap(RES, baseline));
      store.persistBestPossibleAssignment(Collections.singletonMap(RES, plan));
      return compute(reb, dp, cs);
    } finally {
      reb.close();
    }
  }

  @Test
  public void testExpiryKeepsSurvivorsWhenOnlyTwoZonesRemain() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f");
    ResourceAssignment before = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE",
        "z4-d:ONLINE,z5-e:ONLINE,z6-f:ONLINE");
    Partition p0 = new Partition(RES + "_0");
    for (String lost : before.getReplicaMap(p0).keySet()) {
      Set<String> live = new HashSet<>(before.getReplicaMap(p0).keySet());
      live.remove(lost);
      ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true, live, 1);
      ResourceAssignment result = calculateEmergency(dp, live, before, null);
      Assert.assertEquals(result.getReplicaMap(p0).keySet(), live);
    }
  }

  @Test
  public void testMixedWeightPackingAndSoleCopyRetention() throws Exception {
    ResourceControllerDataProvider mixedData = clusterData(
        Arrays.asList(buildNodeConfig("zone01-a", "zone01", 3), buildNodeConfig("zone02-a", "zone02", 3)), 1, 2, 1);
    mixedData.setIdealStates(Arrays.asList(
        buildIdealState(RES, 1, 2, 1, 5, null), buildIdealState("Light", 2, 2, 1, 5, null)));
    ResourceConfig heavyConfig = new ResourceConfig(RES);
    heavyConfig.setPartitionCapacityMap(
        Collections.singletonMap(ResourceConfig.DEFAULT_PARTITION_KEY, Collections.singletonMap(KEY, 2)));
    mixedData.setResourceConfigMap(ImmutableMap.of(RES, heavyConfig, "Light", new ResourceConfig("Light")));
    Assert.assertEquals(calc(mixedData, null, null, null).getReplicaMap(new Partition(RES + "_0")).size(), 2);

    // Unconditional sole-copy retention keeps unplaceable TestResource_0 (weight 4, tagB) ONLINE on
    // zone01-a (cap 4, tagA), while WagedInstanceCapacity charges 4/4 and blocks PeerResource_0's bootstrap.
    ResourceConfig p0Weight4 = new ResourceConfig(RES);
    p0Weight4.setPartitionCapacityMap(ImmutableMap.of(ResourceConfig.DEFAULT_PARTITION_KEY,
        Collections.singletonMap(KEY, 1), RES + "_0", Collections.singletonMap(KEY, 4)));
    ResourceControllerDataProvider soleData = clusterData(Arrays.asList(
        buildNodeConfig("zone01-a", "zone01", 4, "tagA"), buildNodeConfig("zone02-a", "zone02", 1, "tagB")), 2, 1, 1);
    soleData.setIdealStates(Arrays.asList(
        buildIdealState(RES, 2, 1, 1, 4, "tagB"), buildIdealState("PeerResource", 1, 1, 1, 4, "tagA")));
    soleData.setResourceConfigMap(ImmutableMap.of(RES, p0Weight4, "PeerResource", new ResourceConfig("PeerResource")));
    Map<String, IdealState> soleOut = computeWithSoleCopy(soleData, "ONLINE");
    Assert.assertEquals(soleOut.get(RES).getInstanceStateMap(RES + "_0").get("zone01-a"), "ONLINE");
    Map<String, String> peerStates = soleOut.get("PeerResource").getInstanceStateMap("PeerResource_0");
    Assert.assertTrue(peerStates == null || !"ONLINE".equals(peerStates.get("zone01-a")));
    Assert.assertFalse("DROPPED".equals(
        computeWithSoleCopy(soleData, "OFFLINE").get(RES).getInstanceStateMap(RES + "_0").get("zone01-a")));
    soleData.getInstanceConfigMap().get("zone01-a").setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
    Assert.assertEquals(
        computeWithSoleCopy(soleData, "ONLINE").get(RES).getInstanceStateMap(RES + "_0").get("zone01-a"), "ONLINE");

    ResourceControllerDataProvider stageData =
        clusterData(Collections.singletonList(buildNodeConfig("zone01-a", "zone01", 1)), 2, 1, 1);
    stageData.setIdealStates(Collections.singletonList(buildIdealState(RES, 2, 1, 1, 0, null)));
    stageData.getClusterConfig().setGlobalRebalanceAsyncMode(false);
    CurrentStateOutput emptyCs = new CurrentStateOutput();
    Assert.assertFalse(runStage(stageData, attachCapacity(stageData, emptyCs), emptyCs)
        .getPreferenceLists(RES).isEmpty());
  }

  private static BestPossibleStateOutput runStage(ResourceControllerDataProvider dp,
      Map<String, Resource> resources, CurrentStateOutput cs) throws Exception {
    return runStage(dp, resources, cs, newSyncRebalancer(dp));
  }

  private static BestPossibleStateOutput runStage(ResourceControllerDataProvider dp,
      Map<String, Resource> resources, CurrentStateOutput cs, WagedRebalancer rebalancer)
      throws Exception {
    try {
      ClusterEvent event = new ClusterEvent("TestCluster", ClusterEventType.Unknown);
      event.addAttribute(AttributeName.ControllerDataProvider.name(), dp);
      event.addAttribute(AttributeName.RESOURCES_TO_REBALANCE.name(), resources);
      event.addAttribute(AttributeName.CURRENT_STATE_EXCLUDING_UNKNOWN.name(), cs);
      event.addAttribute(AttributeName.STATEFUL_REBALANCER.name(), rebalancer);
      new BestPossibleStateCalcStage().process(event);
      return event.getAttribute(AttributeName.BEST_POSSIBLE_STATE.name());
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testEvacuatingCopyKeptUntilReplaced() throws Exception {
    // Zero spare: the other hosts are full, and the empty zone01-node3 is in a zone that holds
    // both partitions, like a swap's new host. Draining zone02-node2 and zone03-node1 leaves both
    // partitions short with zones to spare, so both copies stay ONLINE until replacements on the
    // new zone04 and zone05 hosts are ONLINE. A resource on every live instance is never held.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{3, 2, 2, 1, 1});
    Set<String> live = nodes.subList(0, 7).stream().map(InstanceConfig::getInstanceName)
        .collect(Collectors.toSet());
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 3, 2, true, live, 0);
    CurrentStateOutput cs = new CurrentStateOutput();
    for (int zone = 1; zone <= 3; zone++) {
      for (int node = 1; node <= 2; node++) {
        cs.setCurrentState(RES, new Partition(RES + "_" + (node - 1)),
            String.format("zone%02d-node%d", zone, node), "ONLINE");
      }
    }
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestCluster");
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
    rebalancer.setClusterStatusMonitor(monitor);
    try {
      compute(rebalancer, dp, cs);
      nodes.get(4).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
      nodes.get(5).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
      dp.setInstanceConfigMap(dp.getInstanceConfigMap());
      Assert.assertEquals(evacueeStates(compute(rebalancer, dp, cs)),
          Arrays.asList("ONLINE", "ONLINE"));
      Assert.assertEquals(monitor.getWagedEvacuatingReplicasHeldGauge(), 2L);
      dp.setIdealStates(
          Collections.singletonList(anyLiveInstance(buildIdealState(RES, 2, 3, 2, 1, null))));
      compute(rebalancer, dp, cs);
      Assert.assertEquals(monitor.getWagedEvacuatingReplicasHeldGauge(), 0L);
      dp.setIdealStates(Collections.singletonList(buildIdealState(RES, 2, 3, 2, 1, null)));
      ResourceControllerDataProvider grown = buildClusterData(nodes, 2, 3, 2, true, null, 0);
      IdealState out = compute(rebalancer, grown, cs);
      Assert.assertEquals(evacueeStates(out), Arrays.asList("ONLINE", "ONLINE"));
      Assert.assertEquals(monitor.getWagedEvacuatingReplicasHeldGauge(), 0L);
      out.getPreferenceLists().forEach((partition, hosts) -> hosts.forEach(
          host -> cs.setCurrentState(RES, new Partition(partition), host, "ONLINE")));
      Assert.assertEquals(evacueeStates(compute(rebalancer, grown, cs)),
          Arrays.asList("DROPPED", "DROPPED"));
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testEvacuatingCopyNotHeldWithoutFaultZones() throws Exception {
    // Of the tagA hosts only zone01 and zone02 stay once zone03 drains, and untagged zone04 cannot
    // host the resource, so a third copy can never be placed and holding zone03's would block the
    // drain for good.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{1, 1, 1, 1});
    nodes.subList(0, 3).forEach(node -> node.addTag("tagA"));
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 3, 2, true, null, 0);
    dp.setIdealStates(Collections.singletonList(buildIdealState(RES, 1, 3, 2, 1, "tagA")));
    CurrentStateOutput cs = new CurrentStateOutput();
    nodes.subList(0, 3).forEach(node ->
        cs.setCurrentState(RES, new Partition(RES + "_0"), node.getInstanceName(), "ONLINE"));
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
    try {
      compute(rebalancer, dp, cs);
      nodes.get(2).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
      dp.setInstanceConfigMap(dp.getInstanceConfigMap());
      Assert.assertEquals(compute(rebalancer, dp, cs).getInstanceStateMap(RES + "_0")
          .get("zone03-node1"), "DROPPED");
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testDrainFinishesWhenItsZoneHasAReplacement() throws Exception {
    // The third zone has no room. Once the replacement in zone01 is up, keeping both
    // zone01 copies would block the drain without protecting another zone.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{2, 1, 1});
    nodes.get(0).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
    nodes.get(3).setInstanceCapacityMap(Collections.singletonMap(KEY, 0));
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 3, 2, true, null, 0);
    CurrentStateOutput cs = new CurrentStateOutput();
    Partition p = new Partition(RES + "_0");
    cs.setCurrentState(RES, p, "zone01-node1", "ONLINE");
    cs.setCurrentState(RES, p, "zone02-node1", "ONLINE");
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
    try {
      IdealState out = compute(rebalancer, dp, cs);
      Assert.assertEquals(out.getInstanceStateMap(p.getPartitionName()).get("zone01-node1"),
          "ONLINE");
      cs.setCurrentState(RES, p, "zone01-node2", "ONLINE");
      out = compute(rebalancer, dp, cs);
      Assert.assertEquals(out.getInstanceStateMap(p.getPartitionName()).get("zone01-node1"),
          "DROPPED");
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testEvacuatingCopyHeldPastADisabledHost() throws Exception {
    // zone03-node1 is disabled inside the delay window: it stays in the list but serves nothing,
    // and its zone is not counted. So only zone02-node1 serves while the full zone01-node2 cannot
    // take the drained zone01-node1's copy, which must stay ONLINE.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{2, 1, 1});
    nodes.get(1).setInstanceCapacityMap(Collections.singletonMap(KEY, 0));
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 3, 1, true, null, 0);
    dp.getClusterConfig().setDelayRebalaceEnabled(true);
    dp.getClusterConfig().setRebalanceDelayTime(3600 * 1000L);
    Partition p0 = new Partition(RES + "_0");
    CurrentStateOutput cs = new CurrentStateOutput();
    for (String host : Arrays.asList("zone01-node1", "zone02-node1", "zone03-node1")) {
      cs.setCurrentState(RES, p0, host, "ONLINE");
    }
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestCluster");
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
    rebalancer.setClusterStatusMonitor(monitor);
    try {
      compute(rebalancer, dp, cs);
      nodes.get(0).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
      nodes.get(3).setInstanceOperation(InstanceConstants.InstanceOperation.DISABLE);
      dp.setInstanceConfigMap(dp.getInstanceConfigMap());
      cs.setCurrentState(RES, p0, "zone03-node1", "OFFLINE");
      Assert.assertEquals(
          compute(rebalancer, dp, cs).getInstanceStateMap(p0.getPartitionName()).get("zone01-node1"),
          "ONLINE");
      Assert.assertEquals(monitor.getWagedEvacuatingReplicasHeldGauge(), 1L);
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testEvacuatingSoleCopyCounted() throws Exception {
    // The drained zone01-node1 holds the only copy and no host can take it, so sole-copy
    // retention keeps it. The gauge must count it like any other held copy.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{1, 1});
    nodes.get(1).setInstanceCapacityMap(Collections.singletonMap(KEY, 0));
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 1, 1, true, null, 0);
    CurrentStateOutput cs = new CurrentStateOutput();
    cs.setCurrentState(RES, new Partition(RES + "_0"), "zone01-node1", "ONLINE");
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestCluster");
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
    rebalancer.setClusterStatusMonitor(monitor);
    try {
      compute(rebalancer, dp, cs);
      nodes.get(0).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
      dp.setInstanceConfigMap(dp.getInstanceConfigMap());
      Assert.assertEquals(
          compute(rebalancer, dp, cs).getInstanceStateMap(RES + "_0").get("zone01-node1"),
          "ONLINE");
      Assert.assertEquals(monitor.getWagedEvacuatingReplicasHeldGauge(), 1L);
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testRemovedPartitionsAndResourcesAreDropped() throws Exception {
    // CURRENTSTATE still brings the removed partitions into the pipeline. Neither an
    // evacuating holder nor a regular holder should keep them alive.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{1, 1, 1});
    nodes.get(1).setInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE);
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 1, 1, true, null, 0);
    dp.getClusterConfig().setGlobalRebalanceAsyncMode(false);
    CurrentStateOutput cs = new CurrentStateOutput();
    Partition kept = new Partition(RES + "_0");
    Partition removed = new Partition(RES + "_1");
    Partition other = new Partition(RES + "_2");
    cs.setCurrentState(RES, kept, "zone01-node1", "ONLINE");
    cs.setCurrentState(RES, removed, "zone02-node1", "ONLINE");
    cs.setCurrentState(RES, other, "zone03-node1", "ONLINE");
    Map<String, Resource> resources = attachCapacity(dp, cs);
    resources.get(RES).addPartition(removed.getPartitionName());
    resources.get(RES).addPartition(other.getPartitionName());
    Map<Partition, Map<String, String>> states = runStage(dp, resources, cs).getResourceMap(RES);
    Assert.assertEquals(states.get(kept).get("zone01-node1"), "ONLINE");
    Assert.assertEquals(states.get(removed).get("zone02-node1"), "DROPPED");
    Assert.assertEquals(states.get(other).get("zone03-node1"), "DROPPED");

    dp.setIdealStates(Collections.singletonList(buildIdealState(RES, 0, 1, 1, 1, null)));
    states = runStage(dp, resources, cs).getResourceMap(RES);
    Assert.assertEquals(states.get(kept), Collections.singletonMap("zone01-node1", "DROPPED"));

    dp.setIdealStates(Collections.emptyList());
    states = runStage(dp, resources, cs).getResourceMap(RES);
    Assert.assertEquals(states.get(kept).get("zone01-node1"), "DROPPED");
  }

  private static IdealState compute(WagedRebalancer rebalancer, ResourceControllerDataProvider dp,
      CurrentStateOutput cs) throws HelixRebalanceException {
    return rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs).get(RES);
  }

  // The states of the copies on the drained zone03-node1 and zone02-node2.
  private static List<String> evacueeStates(IdealState out) {
    return Arrays.asList(out.getInstanceStateMap(RES + "_0").get("zone03-node1"),
        out.getInstanceStateMap(RES + "_1").get("zone02-node2"));
  }

  private static IdealState anyLiveInstance(IdealState idealState) {
    idealState.setReplicas(ResourceConfig.ResourceConfigConstants.ANY_LIVEINSTANCE.name());
    return idealState;
  }

  @Test
  public void testShortBaselineRetriesOnlyAfterARealSlotRelease() throws Exception {
    ResourceControllerDataProvider dp =
        clusterData(hostList("z1-a", "z1-b", "z2-c", "z3-d"), 2, 2, 1);
    ResourceAssignment before = assign("z2-c:ONLINE,z3-d:ONLINE", "z1-a:ONLINE");
    ResourceAssignment replaced = assign("z2-c:ONLINE,z1-b:ONLINE", "z1-a:ONLINE");
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, before));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, before));
    RebalanceAlgorithm actual = ConstraintBasedAlgorithmFactory.getInstance(
        dp.getClusterConfig().getGlobalRebalancePreference());
    List<RebalanceScopeType> scopes = new ArrayList<>();
    WagedRebalancer reb = new WagedRebalancer(store, model -> {
      scopes.add(model.getRebalanceScopeType());
      return actual.calculate(model);
    }, Optional.empty());
    try {
      reb.setPartialRebalanceAsyncMode(false);
      compute(reb, dp, currentStates(before));
      Assert.assertEquals(store.getBaseline().get(RES).getRecord().getMapFields(),
          before.getRecord().getMapFields());
      // The only spare was in P1's zone. It replaced P0 on z3-d after an outage.
      store.persistBestPossibleAssignment(Collections.singletonMap(RES, replaced));
      CurrentStateOutput dropping = currentStates(replaced);
      dropping.setCurrentState(RES, new Partition(RES + "_0"), "z3-d", "OFFLINE");
      compute(reb, dp, dropping);
      Assert.assertEquals(Collections.frequency(scopes, RebalanceScopeType.GLOBAL_BASELINE), 1);
      for (int i = 0; i < 2; i++) {
        IdealState next = compute(reb, dp, currentStates(replaced));
        Assert.assertEquals(next.getInstanceStateMap(RES + "_1").get("z3-d"), "ONLINE");
        Assert.assertEquals(Collections.frequency(scopes, RebalanceScopeType.GLOBAL_BASELINE), 2);
      }
    } finally {
      reb.close();
    }
  }

  @Test
  public void testEmptyPlanDoesNotPromoteTwoReturningDisksInOneZone() throws Exception {
    // A temporary MIN copy and the original return together after every host expired.
    ResourceControllerDataProvider dp =
        clusterData(hostList("z1-a", "z1-temp", "z2-b"), 1, 3, 2);
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE");
    ResourceAssignment empty = new ResourceAssignment(RES);
    empty.getRecord().setListField(RES + "_0", Arrays.asList("z1-a", "z1-temp", "z2-b"));
    ResourceAssignment returning = assign("z1-a:OFFLINE,z1-temp:OFFLINE,z2-b:OFFLINE");
    CurrentStateOutput current = currentStates(returning);
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, baseline));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, empty));
    WagedRebalancer reb = newSyncRebalancer(dp, store);
    reb.setPartialRebalanceAsyncMode(true);
    reb.getChangeDetector().updateSnapshots(dp);
    BestPossibleStateOutput first = runStage(dp, attachCapacity(dp, current), current, reb);
    Partition partition = new Partition(RES + "_0");
    Assert.assertEquals(first.getInstanceStateMap(RES, partition), returning.getReplicaMap(partition));
    IdealState applied = mapping(dp, baseline, empty, currentStates(returning), false);
    Assert.assertEquals(applied.getInstanceStateMap(RES + "_0"),
        ImmutableMap.of("z1-a", "ONLINE", "z1-temp", "OFFLINE", "z2-b", "ONLINE"));
  }

  @Test
  public void testMaintenanceDoesNotRecoverTwoCopiesInOneZone() throws Exception {
    ResourceControllerDataProvider dp =
        clusterData(hostList("z1-a", "z1-temp", "z2-b"), 1, 3, 2);
    dp.enableMaintenanceMode();
    Partition part = new Partition(RES + "_0");
    ResourceAssignment returning = assign("z1-a:OFFLINE,z1-temp:OFFLINE,z2-b:OFFLINE");
    for (CurrentStateOutput cs : Arrays.asList(currentStates(returning),
        currentStates(returning, pendingMessage(part.getPartitionName(), "z1-temp")),
        currentStates(assign("z1-a:OFFLINE,z1-temp:ONLINE,z2-b:OFFLINE")))) {
      Map<String, String> states =
          runStage(dp, attachCapacity(dp, cs), cs).getInstanceStateMap(RES, part);
      Assert.assertEquals(states.get("z2-b"), "ONLINE");
      Assert.assertEquals(setOf(states.get("z1-a"), states.get("z1-temp")), setOf("ONLINE", "OFFLINE"));
      if (cs.getPendingMessage(RES, part, "z1-temp") != null
          || "ONLINE".equals(cs.getCurrentState(RES, part, "z1-temp"))) {
        Assert.assertEquals(states.get("z1-temp"), "ONLINE");
      }
    }
    CurrentStateOutput failed = currentStates(assign("z1-a:ERROR,z1-temp:OFFLINE,z2-b:ONLINE"));
    Assert.assertEquals(runStage(dp, attachCapacity(dp, failed), failed).getInstanceStateMap(RES, part),
        ImmutableMap.of("z1-a", "ERROR", "z1-temp", "ONLINE", "z2-b", "ONLINE"));
  }

  @Test
  public void testOldPartialCannotPublishAfterLeadershipReset() {
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    Map<String, ResourceAssignment> old = Collections.singletonMap(RES, assign("z1-a:ONLINE"));
    store.persistBestPossibleAssignment(old);
    AssignmentMetadataStore.PendingPartial pending = new AssignmentMetadataStore.PendingPartial(
        store.getBestPossibleVersion() + 1, setOf("z1-a"), old, old);
    store.reset();
    Assert.assertFalse(store.cachePartial(old, pending));
    Assert.assertTrue(store.getBestPossibleAssignment().isEmpty());
  }

  @Test
  public void testTemporaryDiskDoesNotDisplaceAnOriginalOnMassReturn() throws Exception {
    ResourceControllerDataProvider dp =
        clusterData(hostList("z1-temp", "z2-b", "z3-c", "z4-d"), 1, 3, 2);
    ResourceAssignment baseline = assign("z2-b:ONLINE,z3-c:ONLINE,z4-d:ONLINE");
    ResourceAssignment empty = new ResourceAssignment(RES);
    empty.getRecord().setListField(RES + "_0", Arrays.asList("z1-temp", "z2-b", "z3-c", "z4-d"));
    CurrentStateOutput returned =
        currentStates(assign("z1-temp:OFFLINE,z2-b:OFFLINE,z3-c:OFFLINE,z4-d:OFFLINE"));
    for (boolean async : new boolean[]{false, true}) {
      IdealState target = mapping(dp, baseline, empty, returned, async);
      Assert.assertEquals(target.getInstanceStateMap(RES + "_0").get("z1-temp"), "OFFLINE");
      if (!async) {
        Assert.assertEquals(new HashSet<>(target.getPreferenceList(RES + "_0")),
            setOf("z2-b", "z3-c", "z4-d"));
      }
    }
  }

  @Test
  public void testGlobalCompletesBaselineBeforePartialFillsTheGap() throws Exception {
    // A and C recovered each other's shards. F shares A's zone. Global can redirect its
    // tentative P1 on C to F. Partial can then fill P0 on F without moving A or C.
    ResourceControllerDataProvider dp = clusterData(
        hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z1-f"), 2, 3, 2);
    ResourceAssignment old = assign("z1-a:ONLINE,z2-b:ONLINE", "z3-c:ONLINE,z4-d:ONLINE,z5-e:ONLINE");
    ResourceAssignment live = assign("z2-b:ONLINE,z3-c:ONLINE", "z1-a:ONLINE,z4-d:ONLINE,z5-e:ONLINE");
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, old));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, live));
    WagedRebalancer reb = newSyncRebalancer(dp, store);
    try {
      IdealState target = compute(reb, dp, currentStates(live));
      Assert.assertEquals(store.getBaseline().get(RES).getRecord().getMapFields(),
          assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE", "z1-f:ONLINE,z4-d:ONLINE,z5-e:ONLINE")
              .getRecord().getMapFields());
      Assert.assertEquals(target.getRecord().getMapFields(),
          assign("z2-b:ONLINE,z3-c:ONLINE,z1-f:ONLINE", "z1-a:ONLINE,z4-d:ONLINE,z5-e:ONLINE")
              .getRecord().getMapFields());
    } finally {
      reb.close();
    }
  }

  @Test
  public void testGlobalHopIsLimitedToThisCalculation() throws Exception {
    ResourceControllerDataProvider dp =
        clusterData(hostList("z1-a", "z1-b", "z2-a", "z3-a"), 2, 2, 1);
    ResourceAssignment old = assign("z2-a:ONLINE,z3-a:ONLINE", "z1-a:ONLINE");
    ResourceAssignment live = assign("z2-a:ONLINE", "z1-a:ONLINE");
    ResourceAssignment full = assign("z2-a:ONLINE,z1-b:ONLINE", "z1-a:ONLINE,z3-a:ONLINE");
    for (boolean rebuild : new boolean[]{true, false}) {
      for (boolean pending : new boolean[]{false, true}) {
        CurrentStateOutput cs = pending ? currentStates(live, pendingMessage(RES + "_0", "z3-a"))
            : currentStates(live);
        Map<String, Resource> resources = attachCapacity(dp, cs);
        Map<String, ResourceAssignment> prior = Collections.singletonMap(RES, old);
        ClusterModel model = ClusterModelProvider.generateClusterModelForBaseline(dp, resources,
            dp.getAssignableInstances(), rebuild ? Collections.singletonMap(
                HelixConstants.ChangeType.INSTANCE_CONFIG, setOf("z1-b")) : Collections.emptyMap(), prior);
        ClusterModelProvider.attachCurrentStateHoldings(model, dp, resources, cs);
        RebalanceAlgorithm algorithm = ConstraintBasedAlgorithmFactory.getInstance(
            dp.getClusterConfig().getGlobalRebalancePreference());
        ResourceAssignment result = WagedRebalanceUtil.calculateAssignment(model, algorithm, prior).get(RES);
        Assert.assertEquals(result.getRecord().getMapFields(),
            (rebuild && !pending ? full : old).getRecord().getMapFields());
      }
    }
  }

  @Test
  public void testRelocationNeverMovesLiveCopiesAndScales() throws Exception {
    Partition p0 = new Partition(RES + "_0");
    Partition p1 = new Partition(RES + "_1");
    // Partition 1 lost its z4 copy and the only free host, z1-sp, is in its other zone. Moving
    // partition 0's copy off z3-n1 would make room, but a live copy never moves, in any scope.
    List<InstanceConfig> trapNodes = hostList("z1-n1", "z1-sp", "z2-n1", "z3-n1", "z4-dead");
    ResourceAssignment prior = assign("z2-n1:MASTER,z3-n1:SLAVE", "z1-n1:MASTER,z4-dead:SLAVE");
    Set<String> fourLive = setOf("z1-n1", "z1-sp", "z2-n1", "z3-n1");
    ResourceControllerDataProvider slotOnly = buildClusterData(trapNodes, 2, 2, 1, true, fourLive, 1);
    slotOnly.getIdealState(RES).setStateModelDefRef("MasterSlave");
    slotOnly.getClusterConfig().setInstanceCapacityKeys(Collections.emptyList());
    slotOnly.getClusterConfig().setDefaultInstanceCapacityMap(Collections.emptyMap());
    slotOnly.getClusterConfig().setDefaultPartitionWeightMap(Collections.emptyMap());
    trapNodes.forEach(ic -> ic.setInstanceCapacityMap(Collections.emptyMap()));
    Map<String, Map<String, String>> unmoved =
        assign("z2-n1:MASTER,z3-n1:SLAVE", "z1-n1:MASTER").getRecord().getMapFields();
    Assert.assertEquals(calculateEmergency(slotOnly, fourLive, prior, null).getRecord().getMapFields(), unmoved);
    Assert.assertEquals(calc(slotOnly, fourLive, prior, prior).getRecord().getMapFields(), unmoved);
    ResourceControllerDataProvider baselineData = clusterData(trapNodes.subList(0, 4), 2, 2, 1);
    baselineData.getIdealState(RES).setStateModelDefRef("MasterSlave");
    Assert.assertEquals(calc(baselineData, null, prior, null).getRecord().getMapFields(), unmoved);
    // A baseline never hops a live copy either. Partition 0's live copy on z3-n1 is missing from
    // the previous baseline, and its data wins the tie with z1-sp. Hopping it to z1-sp would make
    // room for partition 1.
    ResourceAssignment live = assign("z2-n1:ONLINE,z3-n1:ONLINE", "z1-n1:ONLINE");
    MockAssignmentMetadataStore liveStore = new MockAssignmentMetadataStore();
    syncPass(clusterData(trapNodes.subList(0, 4), 2, 2, 1), assign("z2-n1:ONLINE", "z1-n1:ONLINE"),
        currentStates(live), liveStore);
    Assert.assertEquals(liveStore.getBaseline().get(RES).getRecord().getMapFields(),
        live.getRecord().getMapFields());
    // Partition 0's z3-n1 copy is only planned in this run, so it can still make room.
    ResourceAssignment hopped =
        calc(slotOnly, fourLive, prior, assign("z2-n1:MASTER", "z1-n1:MASTER,z4-dead:SLAVE"));
    Assert.assertEquals(hopped.getReplicaMap(p0), ImmutableMap.of("z2-n1", "MASTER", "z1-sp", "SLAVE"));
    Assert.assertEquals(hopped.getReplicaMap(p1), ImmutableMap.of("z1-n1", "MASTER", "z3-n1", "SLAVE"));

    assertZoneEditMovesNoLiveCopy();
    List<InstanceConfig> cliqueNodes = IntStream.range(0, 600).mapToObj(i -> buildNodeConfig(
        String.format("zone%02d-n%03d", (i % 20) + 1, i), String.format("zone%02d", (i % 20) + 1), 1,
        i < 100 ? "tagFull" : "tagSpare")).collect(Collectors.toList());
    ResourceControllerDataProvider cliqueData = clusterData(cliqueNodes, 100, 3, 2);
    cliqueData.getIdealState(RES).setInstanceGroupTag("tagFull");
    long startMs = System.currentTimeMillis();
    ResourceAssignment cliqueOut = calc(cliqueData, null, null, null);
    Assert.assertTrue(System.currentTimeMillis() - startMs < 30000L);
    Assert.assertEquals(cliqueOut.getMappedPartitions().stream().mapToInt(p -> cliqueOut.getReplicaMap(p).size()).sum(),
        100);
  }

  private static void assertZoneEditMovesNoLiveCopy() throws Exception {
    for (boolean threeLevel : new boolean[]{false, true}) {
      Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> pref = ImmutableMap.of(
          ClusterConfig.GlobalRebalancePreferenceKey.EVENNESS, 1,
          ClusterConfig.GlobalRebalancePreferenceKey.LESS_MOVEMENT, 1,
          ClusterConfig.GlobalRebalancePreferenceKey.FORCE_BASELINE_CONVERGE, 0);
      Map<String, String> before = new LinkedHashMap<>(assign(
          "n0:zone01,n1:zone04,n2:zone02,n3:zone02,n4:zone03,n5:zone04").getReplicaMap(new Partition(RES + "_0")));
      Map<String, String> after = new LinkedHashMap<>(before);
      after.put("n1", "zone01");
      ResourceAssignment seed = assign("n0:ONLINE,n1:ONLINE,n2:ONLINE", "n3:ONLINE,n4:ONLINE,n5:ONLINE");
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      store.persistBaseline(Collections.singletonMap(RES, seed));
      store.persistBestPossibleAssignment(Collections.singletonMap(RES, seed));
      WagedRebalancer reb =
          new WagedRebalancer(store, ConstraintBasedAlgorithmFactory.getInstance(pref), Optional.empty());
      reb.setGlobalRebalanceAsyncMode(false);
      reb.setPartialRebalanceAsyncMode(false);
      CurrentStateOutput cur = currentStates(seed);
      try {
        for (int step = 0; step < 14; step++) {
          Map<String, String> activeZones = step == 0 ? before : after;
          List<InstanceConfig> nodes = activeZones.entrySet().stream().map(e -> {
            InstanceConfig ic = buildNodeConfig(e.getKey(), e.getValue(), 1);
            if (threeLevel) { ic.setDomain("zone=" + e.getValue() + ",host=" + e.getKey() + ",id=l-" + e.getKey()); }
            return ic;
          }).collect(Collectors.toList());
          ResourceControllerDataProvider dp = clusterData(nodes, 2, 3, 2);
          if (threeLevel) { dp.getClusterConfig().setTopology("/zone/host/id"); }
          dp.getClusterConfig().setGlobalRebalancePreference(pref);
          IdealState out = reb.computeNewIdealStates(dp, attachCapacity(dp, cur), cur).get(RES);
          CurrentStateOutput next = new CurrentStateOutput();
          Set<String> usedHosts = new HashSet<>();
          for (int i = 0; i < 2; i++) {
            Partition p = new Partition(RES + "_" + i);
            Map<String, String> desired = Optional.ofNullable(out.getInstanceStateMap(p.getPartitionName()))
                .orElse(Collections.emptyMap());
            Map<String, String> current = cur.getCurrentStateMap(RES, p);
            Set<String> hosts = new TreeSet<>(current.keySet());
            hosts.addAll(desired.keySet());
            Set<String> onlineZones = new HashSet<>();
            for (String h : hosts) {
              String cst = current.get(h);
              String des = desired.getOrDefault(h, "DROPPED");
              String nst = "ONLINE".equals(des) ? "ONLINE" : "OFFLINE".equals(des) ? (cst == null ? null : "OFFLINE")
                  : ("ONLINE".equals(cst) ? "OFFLINE" : null);
              if (nst != null) {
                next.setCurrentState(RES, p, h, nst);
                Assert.assertTrue(usedHosts.add(h) && (!"ONLINE".equals(nst) || step == 0
                    || onlineZones.add(activeZones.get(h))));
              }
            }
          }
          cur = next;
        }
        // n1 joins zone01, which partition 0 already uses, so that copy is dropped. A third copy
        // would need a live copy of partition 1 to move, so partition 0 stays at two.
        for (int i = 0; i < 2; i++) {
          Assert.assertEquals(cur.getCurrentStateMap(RES, new Partition(RES + "_" + i)).entrySet().stream()
              .filter(e -> "ONLINE".equals(e.getValue())).map(e -> after.get(e.getKey())).distinct().count(),
              i == 0 ? 2L : 3L);
        }
      } finally { reb.close(); }
    }
  }

  @Test
  public void testSameAppIdSwapKeepsTheZoneHolder() throws Exception {
    // Partition 1 is on old (z1) and holder (z2). Old's replacement joins z2 with old's logical ID,
    // which sorts first, so it inherits old's copy right next to holder. Holder keeps partition 1
    // and the replacement gets nothing, while old drains (planned swap) and after old is gone
    // (unplanned swap). A second copy would need a live copy to move, so partition 1 stays at one.
    Partition p1 = new Partition(RES + "_1");
    ResourceAssignment prior = assign("z3-n1:ONLINE,z4-n1:ONLINE", "z1-old:ONLINE,z2-holder:ONLINE");
    for (boolean planned : new boolean[]{true, false}) {
      ResourceControllerDataProvider dp = swapClusterData("z2-new", planned
          ? InstanceConstants.InstanceOperation.EVACUATE : InstanceConstants.InstanceOperation.UNKNOWN, planned);
      CurrentStateOutput cs =
          currentStates(planned ? prior : assign("z3-n1:ONLINE,z4-n1:ONLINE", "z2-holder:ONLINE"));
      // With async partial rebalance on, the pipeline serves the emergency result until partial
      // rebalance finishes, so it must keep the holder on its own.
      Assert.assertEquals(calculateEmergency(dp, setOf("z2-holder", "z2-new", "z3-n1", "z4-n1"), prior, cs)
          .getReplicaMap(p1).keySet(), setOf("z2-holder"), "planned=" + planned);
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      Map<String, String> states = syncPass(dp, prior, cs, store).getInstanceStateMap(p1.getPartitionName());
      Assert.assertEquals(states.get("z2-holder"), "ONLINE", "planned=" + planned);
      Assert.assertFalse(states.containsKey("z2-new"), "planned=" + planned);
      Assert.assertEquals(store.getBaseline().get(RES).getReplicaMap(p1).keySet(), setOf("z2-holder"));
      Assert.assertEquals(store.getBestPossibleAssignment().get(RES).getReplicaMap(p1).keySet(),
          setOf("z2-holder"));
    }
    // While old and new are both enabled in old's zone, they share old's copy on purpose so the new
    // pod can bootstrap before old drains. That copy is not re-queued.
    Assert.assertTrue(syncPass(swapClusterData("z1-new", InstanceConstants.InstanceOperation.ENABLE, true),
        prior, currentStates(prior), new MockAssignmentMetadataStore())
        .getInstanceStateMap(p1.getPartitionName()).containsKey("z1-new"));
    // The same overlap in another holder's zone is not a handoff with that holder.
    Assert.assertEquals(syncPass(swapClusterData("z2-new", InstanceConstants.InstanceOperation.ENABLE, true),
        prior, currentStates(prior), new MockAssignmentMetadataStore())
        .getInstanceStateMap(p1.getPartitionName()), prior.getReplicaMap(p1));
  }

  @Test
  public void testShortBaselineDoesNotEvictAnotherPartitionsCopy() throws Exception {
    // The replacement in z2 cannot take partition 0. The baseline gave it z3's slot instead,
    // but partition 1 is already serving there. A short baseline is not a request to drop it.
    ResourceControllerDataProvider dp =
        swapClusterData("z2-new", InstanceConstants.InstanceOperation.UNKNOWN, false);
    ResourceAssignment baseline = assign("z2-holder:ONLINE,z3-n1:ONLINE", "z4-n1:ONLINE");
    ResourceAssignment serving = assign("z2-holder:ONLINE", "z3-n1:ONLINE,z4-n1:ONLINE");
    IdealState result = mapping(dp, baseline, serving, currentStates(serving), false);
    Assert.assertEquals(result.getRecord().getMapFields(), serving.getRecord().getMapFields());
  }

  // Old and new share a logical ID. Old is in z1 with the given operation, and live if oldLive.
  private static ResourceControllerDataProvider swapClusterData(String newHost,
      InstanceConstants.InstanceOperation oldOp, boolean oldLive) {
    List<InstanceConfig> nodes = hostList("z1-old", "z2-holder", newHost, "z3-n1", "z4-n1");
    nodes.forEach(ic -> ic.setDomain(String.format("zone=%s,host=%s,id=%s", ic.getDomainAsMap().get("zone"),
        ic.getInstanceName(), ic.getInstanceName().matches(".*-(old|new)") ? "a-shared" : ic.getInstanceName())));
    nodes.get(0).setInstanceOperation(oldOp);
    Set<String> live = nodes.stream().map(InstanceConfig::getInstanceName)
        .filter(name -> oldLive || !name.equals("z1-old")).collect(Collectors.toSet());
    ResourceControllerDataProvider dp = buildClusterData(nodes, 2, 2, 1, true, live, 1);
    dp.getClusterConfig().setTopology("/zone/host/id");
    return dp;
  }

  // One synchronous WAGED pass from a saved baseline and BEST_POSSIBLE that both equal prior.
  private static IdealState syncPass(ResourceControllerDataProvider dp, ResourceAssignment prior,
      CurrentStateOutput cs, MockAssignmentMetadataStore store) throws HelixRebalanceException {
    store.persistBaseline(Collections.singletonMap(RES, prior));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, prior));
    WagedRebalancer rebalancer = newSyncRebalancer(dp, store);
    try {
      return rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs).get(RES);
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testSlotGateDefersBootstrapOnFullHost() {
    // z1-a holds partition 0 and has spare weight, so only the slot gate can stop partition 1
    // from bootstrapping there, as on a retained sole copy whose slot WAGED does not reserve. The
    // cluster cap runs without capacity keys, which takes the no-weight path.
    for (boolean clusterCap : new boolean[]{true, false}) {
      for (boolean bestEffort : new boolean[]{true, false}) {
        ResourceControllerDataProvider dp = buildClusterData(Arrays.asList(
            buildNodeConfig("z1-a", "z1", 1000), buildNodeConfig("z2-a", "z2", 1000)), 2, 1, 1,
            bestEffort, null, 1);
        if (clusterCap) {
          ClusterConfig config = dp.getClusterConfig();
          config.setMaxPartitionsPerInstance(1);
          config.setInstanceCapacityKeys(Collections.emptyList());
          config.setDefaultInstanceCapacityMap(Collections.emptyMap());
          config.setDefaultPartitionWeightMap(Collections.emptyMap());
          dp.setIdealStates(Collections.singletonList(buildIdealState(RES, 2, 1, 1, 0, null)));
        }
        CurrentStateOutput cs = new CurrentStateOutput();
        cs.setCurrentState(RES, new Partition(RES + "_0"), "z1-a", "ONLINE");
        attachCapacity(dp, cs);
        Assert.assertEquals(dp.checkAndReduceCapacity("z1-a", RES, RES + "_1"), !bestEffort);
        Assert.assertTrue(dp.checkAndReduceCapacity("z2-a", RES, RES + "_1"));
      }
    }
  }

  private static Set<String> setOf(String... xs) { return new HashSet<>(Arrays.asList(xs)); }

  private static CurrentStateOutput currentStates(ResourceAssignment assignment,
      Message... pending) {
    CurrentStateOutput cs = new CurrentStateOutput();
    assignment.getMappedPartitions().forEach(p -> assignment.getReplicaMap(p)
        .forEach((host, state) -> cs.setCurrentState(RES, p, host, state)));
    for (Message message : pending) {
      cs.setPendingMessage(RES, new Partition(message.getPartitionName()), message.getTgtName(),
          message);
    }
    return cs;
  }

  private static List<InstanceConfig> hostList(String... names) {
    return Arrays.stream(names).map(n -> buildNodeConfig(n, n.substring(0, n.indexOf('-')), 1))
        .collect(Collectors.toList());
  }

  private static ResourceAssignment assign(String... partSpecs) {
    ResourceAssignment ra = new ResourceAssignment(RES);
    IntStream.range(0, partSpecs.length).forEach(i -> ra.addReplicaMap(new Partition(RES + "_" + i),
        Arrays.stream(partSpecs[i].split(",")).collect(Collectors.toMap(
            s -> s.substring(0, s.indexOf(':')), s -> s.substring(s.indexOf(':') + 1)))));
    return ra;
  }

  private static ResourceAssignment calculateEmergency(ResourceControllerDataProvider dp, Set<String> active,
      ResourceAssignment priorBestPossible, CurrentStateOutput cs) throws HelixRebalanceException {
    CurrentStateOutput cur = cs == null ? new CurrentStateOutput() : cs;
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, priorBestPossible));
    RebalanceAlgorithm alg =
        ConstraintBasedAlgorithmFactory.getInstance(dp.getClusterConfig().getGlobalRebalancePreference());
    WagedRebalancer reb = new WagedRebalancer(store, alg, Optional.empty());
    reb.setPartialRebalanceAsyncMode(true);
    try {
      return reb.emergencyRebalance(dp, attachCapacity(dp, cur), active, cur, alg).get(RES);
    } finally {
      reb.close();
    }
  }

  private static void assertZoneEditTieBreakOutcome() throws Exception {
    // Row 6 pin: [2, 2, 2] with PARTITION_COUNT=1 only, two-hop drops, mz01-h1: mz01 -> mz02 -> 6/6 ONLINE.
    Map<String, String> zones = new LinkedHashMap<>();
    IntStream.rangeClosed(1, 3).forEach(z -> IntStream.rangeClosed(1, 2)
        .forEach(h -> zones.put(String.format("mz%02d-h%d", z, h), String.format("mz%02d", z))));
    WagedRebalancer rebalancer = newSyncRebalancer(clusterData(Collections.emptyList(), 1, 1, 1));
    CurrentStateOutput currentStates = new CurrentStateOutput();
    try {
      for (int step = 0; step < 12; step++) {
        if (step == 2) { zones.put("mz01-h1", "mz02"); }
        List<InstanceConfig> nodes = zones.entrySet().stream()
            .map(e -> buildNodeConfig(e.getKey(), e.getValue(), 1)).collect(Collectors.toList());
        ResourceControllerDataProvider dp = clusterData(nodes, 3, 2, 2);
        dp.setIdealStates(Collections.singletonList(buildIdealState(RES, 3, 2, 2, 0, null)));
        IdealState desired =
            rebalancer.computeNewIdealStates(dp, attachCapacity(dp, currentStates), currentStates).get(RES);
        CurrentStateOutput next = new CurrentStateOutput();
        for (int i = 0; i < 3; i++) {
          Partition p = new Partition(RES + "_" + i);
          Map<String, String> targetMap = desired.getInstanceStateMap(p.getPartitionName());
          Map<String, String> current = currentStates.getCurrentStateMap(RES, p);
          Set<String> hosts = new TreeSet<>(current.keySet());
          if (targetMap != null) { hosts.addAll(targetMap.keySet()); }
          for (String host : hosts) {
            String cur = current.get(host);
            String target = targetMap == null ? "DROPPED" : targetMap.getOrDefault(host, "DROPPED");
            String nextState = "ONLINE".equals(target) ? "ONLINE"
                : "OFFLINE".equals(target) ? (cur == null ? null : "OFFLINE")
                : ("ONLINE".equals(cur) ? "OFFLINE" : null);
            if (nextState != null) { next.setCurrentState(RES, p, host, nextState); }
          }
        }
        currentStates = next;
      }
      for (int i = 0; i < 3; i++) {
        Assert.assertEquals(currentStates.getCurrentStateMap(RES, new Partition(RES + "_" + i)).entrySet().stream()
            .filter(e -> "ONLINE".equals(e.getValue())).map(e -> zones.get(e.getKey())).distinct().count(), 2L);
      }
    } finally { rebalancer.close(); }
  }

  private static ResourceAssignment calc(ResourceControllerDataProvider dp, Set<String> active,
      ResourceAssignment baseline, ResourceAssignment bestPossible) throws HelixRebalanceException {
    Map<String, Resource> resourceMap = attachCapacity(dp, new CurrentStateOutput());
    Map<String, ResourceAssignment> baseMap =
        baseline == null ? Collections.emptyMap() : Collections.singletonMap(RES, baseline);
    Map<String, ResourceAssignment> priorMap =
        bestPossible == null ? baseMap : Collections.singletonMap(RES, bestPossible);
    ClusterModel model = bestPossible == null
        ? ClusterModelProvider.generateClusterModelForBaseline(dp, resourceMap, dp.getAssignableInstances(),
            Collections.singletonMap(HelixConstants.ChangeType.CLUSTER_CONFIG, Collections.emptySet()), baseMap)
        : ClusterModelProvider.generateClusterModelForPartialRebalance(dp, resourceMap, active, baseMap, priorMap);
    return WagedRebalanceUtil.calculateAssignment(model, ConstraintBasedAlgorithmFactory.getInstance(
        dp.getClusterConfig().getGlobalRebalancePreference()), priorMap).get(RES);
  }

  private static void assertValidPlacement(ResourceAssignment assignment, List<InstanceConfig> nodeConfigs,
      int partitionCount, int expectedTotalReplicas, int minPerPartition) {
    Map<String, String> zoneByHost = nodeConfigs.stream()
        .collect(Collectors.toMap(InstanceConfig::getInstanceName, c -> c.getDomainAsMap().get("zone")));
    int totalReplicas = 0;
    Set<String> usedHosts = new HashSet<>();
    for (int i = 0; i < partitionCount; i++) {
      Map<String, String> stateMap = assignment.getReplicaMap(new Partition(RES + "_" + i));
      Assert.assertTrue(stateMap.size() >= minPerPartition);
      Set<String> occupiedZones = new HashSet<>();
      for (String hostName : stateMap.keySet()) {
        totalReplicas++;
        Assert.assertTrue(usedHosts.add(hostName) && occupiedZones.add(zoneByHost.get(hostName)));
      }
    }
    Assert.assertEquals(totalReplicas, expectedTotalReplicas);
  }

  private static Map<String, Resource> attachCapacity(ResourceControllerDataProvider dp, CurrentStateOutput cs) {
    Map<String, Resource> resourceMap = new HashMap<>();
    dp.getIdealStates().values().forEach(is -> {
      Resource resource = new Resource(is.getResourceName());
      is.getPartitionSet().forEach(resource::addPartition);
      resource.setStateModelDefRef(is.getStateModelDefRef());
      resourceMap.put(is.getResourceName(), resource);
    });
    WagedResourceWeightsProvider weights = new WagedResourceWeightsProvider(dp);
    WagedInstanceCapacity capacity = new WagedInstanceCapacity(dp);
    capacity.process(dp, cs, resourceMap, weights);
    dp.setWagedCapacityProviders(capacity, weights);
    return resourceMap;
  }

  @Test
  public void testStalePlanCannotReplaceAServingCopyWithASpare() throws Exception {
    List<InstanceConfig> nodes = hostList("z1-a", "z2-b", "z3-c", "z4-d", "z5-e", "z6-f", "z7-g");
    ResourceAssignment live = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE",
        "z4-d:ONLINE,z5-e:ONLINE,z6-f:ONLINE");
    // Both plans name an empty spare, but they disagree about the other two slots.
    ResourceAssignment baseline = assign("z1-a:ONLINE,z2-b:ONLINE,z7-g:ONLINE",
        "z4-d:ONLINE,z5-e:ONLINE,z6-f:ONLINE");
    ResourceAssignment saved = assign("z4-d:ONLINE,z5-e:ONLINE,z7-g:ONLINE",
        "z1-a:ONLINE,z2-b:ONLINE,z6-f:ONLINE");
    for (boolean async : new boolean[]{true, false}) {
      ResourceControllerDataProvider dp = clusterData(nodes, 2, 3, 2);
      IdealState out = mapping(dp, baseline, saved, currentStates(live), async);
      Assert.assertEquals(out.getRecord().getMapFields(), live.getRecord().getMapFields());
      out = mapping(dp, live, baseline, currentStates(live), async);
      Assert.assertEquals(out.getRecord().getMapFields(), live.getRecord().getMapFields());
      dp.getClusterConfig().setPersistBestPossibleAssignment(true);
      dp.getIdealState(RES).setPreferenceList(RES + "_0", Arrays.asList("z1-a", "z2-b", "z7-g"));
      out = mapping(dp, baseline, baseline, currentStates(live), async);
      Assert.assertEquals(out.getRecord().getMapFields(), live.getRecord().getMapFields());
      CurrentStateOutput returning = currentStates(live);
      returning.setCurrentState(RES, new Partition(RES + "_0"), "z3-c", "OFFLINE");
      out = mapping(dp, baseline, baseline, returning, async);
      Assert.assertFalse(out.getInstanceStateMap(RES + "_0").containsKey("z7-g"));
      Assert.assertEquals(out.getInstanceStateMap(RES + "_0").get("z3-c"), async ? "OFFLINE" : "ONLINE");
    }
  }

  @Test
  public void testStaleMoveCheckRespectsSlotScopeAndEligibility() {
    String other = "Other";
    ResourceControllerDataProvider dp = clusterData(hostList("z1-a", "z2-b", "z3-c", "z4-d"), 1, 3, 2);
    dp.setIdealStates(Arrays.asList(dp.getIdealState(RES), buildIdealState(other, 1, 1, 1, 1, null)));
    dp.getInstanceConfigMap().get("z4-d").setInstanceCapacityMap(Collections.singletonMap(KEY, 2));
    ResourceAssignment live = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE");
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, live));
    CurrentStateOutput cs = currentStates(live);
    cs.setCurrentState(other, new Partition(other + "_0"), "z4-d", "ONLINE");
    Partition part = new Partition(RES + "_0");
    ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE,z4-d:ONLINE");
    Map<String, ResourceAssignment> plans = ImmutableMap.of(RES, plan, other, new ResourceAssignment(other));
    dp.getClusterConfig().setMaxPartitionsPerInstance(1);
    AssignmentManager.discardStaleMoves(store, dp, cs, plans);
    Assert.assertEquals(plan.getReplicaMap(part).keySet(), setOf("z1-a", "z2-b", "z4-d"));
    // A resource-only cap leaves z4-d free, but z3-c must still qualify for the resource.
    dp.getClusterConfig().setMaxPartitionsPerInstance(-1);
    dp.getIdealState(RES).setInstanceGroupTag("blue");
    for (String host : Arrays.asList("z1-a", "z2-b", "z4-d")) {
      dp.getInstanceConfigMap().get(host).addTag("blue");
    }
    AssignmentManager.discardStaleMoves(store, dp, cs, plans);
    Assert.assertEquals(plan.getReplicaMap(part).keySet(), setOf("z1-a", "z2-b", "z4-d"));
    dp.getInstanceConfigMap().get("z3-c").addTag("blue");
    AssignmentManager.discardStaleMoves(store, dp, cs, plans);
    Assert.assertEquals(plan.getReplicaMap(part).keySet(), setOf("z1-a", "z2-b"));
  }

  @Test
  public void testTemporaryPeerCannotBlockADifferentExpiredHome() throws Exception {
    // A still owns z1 during its delay. The temporary z1 copy cannot replace C in z3.
    List<InstanceConfig> nodes = hostList("z1-a", "z1-temp", "z2-b", "z3-c", "z4-spare");
    ResourceControllerDataProvider dp = buildClusterData(nodes, 1, 3, 2, true,
        setOf("z1-temp", "z2-b", "z4-spare"), 1);
    ResourceAssignment plan = assign("z1-a:ONLINE,z2-b:ONLINE,z3-c:ONLINE");
    CurrentStateOutput cs = currentStates(assign("z1-temp:ONLINE,z2-b:ONLINE"));
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, plan));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, plan));
    RebalanceAlgorithm algorithm = ConstraintBasedAlgorithmFactory.getInstance(
        dp.getClusterConfig().getGlobalRebalancePreference());
    WagedRebalancer reb = new WagedRebalancer(store, algorithm, Optional.empty());
    try {
      reb.setPartialRebalanceAsyncMode(true);
      ResourceAssignment result = reb.emergencyRebalance(dp, attachCapacity(dp, cs),
          setOf("z1-a", "z1-temp", "z2-b", "z4-spare"), cs, algorithm).get(RES);
      Assert.assertEquals(result.getReplicaMap(new Partition(RES + "_0")).keySet(),
          setOf("z1-a", "z2-b", "z4-spare"));
    } finally {
      reb.close();
    }
  }

  @Test
  public void testStuckPlanResetCannotPublishAnUncheckedPartial() {
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    Map<String, ResourceAssignment> saved = Collections.singletonMap(RES, rotatedPlan());
    store.persistBaseline(saved);
    store.persistBestPossibleAssignment(saved);
    AssignmentMetadataStore.PendingPartial pending = new AssignmentMetadataStore.PendingPartial(
        store.getBestPossibleVersion() + 1, setOf("z1-a"), saved, saved);
    Assert.assertTrue(store.cachePartial(Collections.singletonMap(RES, assign("z1-a:ONLINE")), pending));
    Map<String, Map<Partition, Map<String, String>>> reset = Collections.singletonMap(RES,
        Collections.singletonMap(new Partition(RES + "_1"), Collections.singletonMap("zone02-node1", "ONLINE")));
    Assert.assertFalse(store.overwritePartitionsIfUnchanged(reset, reset,
        store.getBaselineVersion(), store.getBestPossibleVersion()));
    Assert.assertSame(store.getPendingPartial(), pending);
    Assert.assertEquals(store.getBaseline(), saved);
  }

  @Test
  public void testRestartBeforeStuckPlanReset() throws Exception {
    ResourceControllerDataProvider dp = clusterData(buildZoneNodes(new int[]{1, 1, 1}), 3, 1, 1);
    dp.getClusterConfig().setPersistBestPossibleAssignment(true);
    ResourceAssignment last = threeHostReality();
    last.getRecord().getMapFields().forEach(dp.getIdealState(RES)::setInstanceStateMap);
    ResourceAssignment rotated = rotatedPlan();
    // The lists and both saved plans name someone else's pod. Only the last mapped states
    // agree with the other two participants. The first pod returns with no session record.
    rotated.getRecord().getMapFields().forEach((name, map) ->
        dp.getIdealState(RES).setPreferenceList(name, new ArrayList<>(map.keySet())));
    CurrentStateOutput current = new CurrentStateOutput();
    current.setCurrentState(RES, new Partition(RES + "_1"), "zone02-node1", "ONLINE");
    current.setCurrentState(RES, new Partition(RES + "_2"), "zone03-node1", "ONLINE");
    IdealState result = firstMapping(dp, rotated, rotated, current);
    Assert.assertEquals(result.getRecord().getMapFields(), last.getRecord().getMapFields());
    Assert.assertEquals(result.getPreferenceList(RES + "_0"), Collections.singletonList("zone01-node1"));
  }

  @Test
  public void testRotationRecoveryChecksOtherSlotClaims() throws Exception {
    ResourceControllerDataProvider dp = clusterData(buildZoneNodes(new int[]{1, 1, 1}), 3, 1, 1);
    dp.getClusterConfig().setPersistBestPossibleAssignment(true);
    ResourceAssignment last = threeHostReality();
    last.getRecord().getMapFields().forEach(dp.getIdealState(RES)::setInstanceStateMap);
    ResourceAssignment saved = assign("zone02-node1:ONLINE", "zone01-node1:ONLINE", "zone03-node1:ONLINE");
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, saved));
    AssignmentManager reader = new AssignmentManager(new RebalanceLatencyGauge("read", 1000));
    CurrentStateOutput current = new CurrentStateOutput();
    current.setCurrentState(RES, new Partition(RES + "_1"), "zone02-node1", "ONLINE");
    Assert.assertEquals(reader.getBestPossibleForDispatch(store, dp, current, setOf(RES)).get(RES), last);
    // A pending copy of a third partition already owns the apparently empty slot.
    current.setPendingMessage(RES, new Partition(RES + "_2"), "zone01-node1",
        pendingMessage(RES + "_2", "zone01-node1"));
    Assert.assertEquals(reader.getBestPossibleForDispatch(store, dp, current, setOf(RES)).get(RES), saved);
  }

  @Test
  public void testStuckPlanReseedResetsRotation() throws Exception {
    // Full cluster whose saved plan is a rotation of reality: no partition can bootstrap anywhere,
    // so with the flag on the plan becomes reality, and nothing moves either way.
    for (boolean reseed : new boolean[]{false, true}) {
      Map<String, ResourceAssignment> saved = runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1}),
          rotatedPlan(), rotatedPlan(), threeHostReality(), reseed, false);
      ResourceAssignment expected = reseed ? threeHostReality() : rotatedPlan();
      Assert.assertEquals(saved.get("bestPossible").getRecord().getMapFields(),
          expected.getRecord().getMapFields(), "reseed=" + reseed);
      Assert.assertEquals(saved.get("baseline").getRecord().getMapFields(),
          expected.getRecord().getMapFields(), "reseed=" + reseed);
    }
    // The same rotation where weight capacity has room but the partition-slot cap is full.
    List<InstanceConfig> roomy = buildZoneNodes(new int[]{1, 1, 1});
    roomy.forEach(n -> n.setInstanceCapacityMap(Collections.singletonMap(KEY, 100)));
    Assert.assertEquals(runWithSavedPlan(roomy, rotatedPlan(), rotatedPlan(), threeHostReality(), true, false)
        .get("bestPossible").getRecord().getMapFields(), threeHostReality().getRecord().getMapFields());
  }

  @Test
  public void testStuckPlanReseedWaitsWhileAnythingCanMove() throws Exception {
    // Nothing is reset while a transition is pending anywhere, or while a replica is in ERROR and
    // needs its own transitions first.
    Assert.assertEquals(runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1}), rotatedPlan(), rotatedPlan(),
        threeHostReality(), true, false, null, pendingMessage(RES + "_0", "zone01-node1"))
        .get("bestPossible").getRecord().getMapFields(), rotatedPlan().getRecord().getMapFields());
    ResourceAssignment withError = assign("zone01-node1:ERROR", "zone02-node1:ONLINE", "zone03-node1:ONLINE");
    Assert.assertEquals(runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1}), rotatedPlan(), rotatedPlan(),
        withError, true, false).get("bestPossible").getRecord().getMapFields(), rotatedPlan().getRecord().getMapFields());
    // A plan whose move has a free target is never reset, even while a throttle holds the move.
    ResourceAssignment moving = assign("zone04-node1:ONLINE", "zone02-node1:ONLINE", "zone03-node1:ONLINE");
    for (boolean throttled : new boolean[]{false, true}) {
      Assert.assertEquals(runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1, 1}), moving, moving,
          threeHostReality(), true, throttled).get("bestPossible").getReplicaMap(new Partition(RES + "_0"))
          .keySet(), Collections.singleton("zone04-node1"), "throttled=" + throttled);
    }
  }

  @Test
  public void testStuckPlanReseedRealignsOnlyFullCopies() throws Exception {
    // The mapping only tries the first missing host in preference order, so a free zone05 later in
    // partition 0's saved plan never unblocks it, and the plan is reset. Partition 2 already sits
    // where its plan says, but its baseline still names old hosts; that baseline is reset too, so it
    // cannot pull partition 2 away once a host frees up.
    ResourceAssignment pairs = assign("zone01-node1:ONLINE,zone02-node1:ONLINE",
        "zone03-node1:ONLINE,zone04-node1:ONLINE", "zone06-node1:ONLINE,zone07-node1:ONLINE");
    Map<String, ResourceAssignment> healed = runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1, 1, 1, 1, 1}),
        assign("zone03-node1:ONLINE,zone05-node1:ONLINE", "zone01-node1:ONLINE,zone02-node1:ONLINE",
            "zone06-node1:ONLINE,zone07-node1:ONLINE"),
        assign("zone03-node1:ONLINE,zone05-node1:ONLINE", "zone01-node1:ONLINE,zone02-node1:ONLINE",
            "zone01-node1:ONLINE,zone03-node1:ONLINE"), pairs, true, false);
    Assert.assertEquals(healed.get("bestPossible").getRecord().getMapFields(), pairs.getRecord().getMapFields());
    Assert.assertEquals(healed.get("baseline").getRecord().getMapFields(), pairs.getRecord().getMapFields());
    // Partition 1 is a copy short of its baseline while zone04 is down. Partition 0's rotation is
    // reset, but partition 1's baseline keeps its zone04 copy, so that copy comes back with zone04.
    Map<String, ResourceAssignment> shortOne = runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1, 1}),
        assign("zone02-node1:ONLINE,zone03-node1:ONLINE", "zone03-node1:ONLINE"),
        assign("zone02-node1:ONLINE,zone03-node1:ONLINE", "zone03-node1:ONLINE,zone04-node1:ONLINE"),
        assign("zone01-node1:ONLINE,zone02-node1:ONLINE", "zone03-node1:ONLINE"), true, false,
        setOf("zone01-node1", "zone02-node1", "zone03-node1"));
    Assert.assertEquals(shortOne.get("bestPossible").getReplicaMap(new Partition(RES + "_0")).keySet(),
        setOf("zone01-node1", "zone02-node1"));
    Assert.assertEquals(shortOne.get("baseline").getReplicaMap(new Partition(RES + "_1")).keySet(),
        setOf("zone03-node1", "zone04-node1"));
    // Partitions 0 and 1 hold each other's planned hosts and are reset. Partition 2 already sits on
    // its two live holders, but its baseline still has a third copy on zone09, which is down. That
    // baseline is kept, so the copy comes back with zone09.
    String p0 = "zone01-node1:ONLINE,zone02-node1:ONLINE,zone03-node1:ONLINE";
    String p1 = "zone04-node1:ONLINE,zone05-node1:ONLINE,zone06-node1:ONLINE";
    String p2 = "zone07-node1:ONLINE,zone08-node1:ONLINE";
    Map<String, ResourceAssignment> kept = runWithSavedPlan(buildZoneNodes(new int[]{1, 1, 1, 1, 1, 1, 1, 1, 1}),
        assign(p1, p0, p2), assign(p1, p0, p2 + ",zone09-node1:ONLINE"), assign(p0, p1, p2), true, false,
        setOf("zone01-node1", "zone02-node1", "zone03-node1", "zone04-node1", "zone05-node1",
            "zone06-node1", "zone07-node1", "zone08-node1"));
    Assert.assertEquals(kept.get("bestPossible").getReplicaMap(new Partition(RES + "_0")).keySet(),
        setOf("zone01-node1", "zone02-node1", "zone03-node1"));
    Assert.assertEquals(kept.get("baseline").getReplicaMap(new Partition(RES + "_2")).keySet(),
        setOf("zone07-node1", "zone08-node1", "zone09-node1"));
  }

  @Test
  public void testStuckPlanReseedResetsOncePerChange() throws Exception {
    // A partition stuck again with the same hosts and baseline is not reset twice, so the reset
    // cannot loop with a rebalance that undoes it. A new baseline, or a host that left and came
    // back, allows it again.
    List<InstanceConfig> nodes = buildZoneNodes(new int[]{1, 1, 1});
    ResourceControllerDataProvider dp = reseedClusterData(nodes, threeHostReality(), true, false, null);
    ResourceControllerDataProvider zone3Down = reseedClusterData(nodes, threeHostReality(), true, false,
        setOf("zone01-node1", "zone02-node1"));
    CurrentStateOutput cs = currentStates(threeHostReality());
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    WagedRebalancer rebalancer = newSyncRebalancer(dp, store);
    try {
      rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
      for (String change : new String[]{"baseline", "none", "baseline", "hosts"}) {
        if (change.equals("hosts")) {
          rebalancer.computeNewIdealStates(zone3Down, attachCapacity(zone3Down, cs), cs);
        }
        // Only "baseline" bumps the baseline version. The other steps put the rotation back
        // without one, the way a rebalance that undoes the reset would.
        if (change.equals("baseline")) {
          store.persistBaseline(Collections.singletonMap(RES, rotatedPlan()));
        } else {
          store._globalBaseline = Collections.singletonMap(RES, rotatedPlan());
        }
        store.persistBestPossibleAssignment(Collections.singletonMap(RES, rotatedPlan()));
        rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
        Assert.assertEquals(store.getBestPossibleAssignment().get(RES).getRecord().getMapFields(),
            (change.equals("none") ? rotatedPlan() : threeHostReality()).getRecord().getMapFields(), change);
      }
    } finally {
      rebalancer.close();
    }
  }

  @Test
  public void testStuckPlanReseedMetrics() throws Exception {
    // An EVACUATE or UNKNOWN host, even a down one holding nothing, holds every reset off. The gauge
    // reads 1 until the host is gone or the reset is turned off, and the counter adds the
    // partitions each reset rewrites.
    for (InstanceConstants.InstanceOperation operation : new InstanceConstants.InstanceOperation[]{
        InstanceConstants.InstanceOperation.EVACUATE, InstanceConstants.InstanceOperation.UNKNOWN}) {
      List<InstanceConfig> nodes = buildZoneNodes(new int[]{1, 1, 1, 1});
      nodes.get(3).setInstanceOperation(operation);
      Set<String> live = setOf("zone01-node1", "zone02-node1", "zone03-node1");
      ResourceControllerDataProvider held = reseedClusterData(nodes, threeHostReality(), true, false, live);
      ResourceControllerDataProvider off = reseedClusterData(nodes, threeHostReality(), false, false, live);
      ResourceControllerDataProvider clear =
          reseedClusterData(nodes.subList(0, 3), threeHostReality(), true, false, null);
      CurrentStateOutput cs = currentStates(threeHostReality());
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      WagedRebalancer rebalancer = newSyncRebalancer(held, store);
      ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestCluster");
      rebalancer.setClusterStatusMonitor(monitor);
      try {
        for (ResourceControllerDataProvider dp : Arrays.asList(held, clear, held, off)) {
          // A first pass settles the baseline, then the rotated plans go back in.
          rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
          store.persistBaseline(Collections.singletonMap(RES, rotatedPlan()));
          store.persistBestPossibleAssignment(Collections.singletonMap(RES, rotatedPlan()));
          long resets = monitor.getWagedStuckPlanReseedPartitionCounter();
          rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
          Assert.assertEquals(monitor.getWagedStuckPlanReseedHeldOffGauge(), dp == held ? 1L : 0L,
              operation.name());
          Assert.assertEquals(monitor.getWagedStuckPlanReseedPartitionCounter() - resets,
              dp == clear ? 3L : 0L, operation.name());
        }
      } finally {
        rebalancer.close();
      }
    }
  }

  @Test
  public void testStuckPlanReseedSkipsAStaleWrite() {
    // A baseline or best possible written after the reseed read its versions wins over the reset.
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, rotatedPlan()));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, rotatedPlan()));
    Map<String, Map<Partition, Map<String, String>>> reset = Collections.singletonMap(RES,
        Collections.singletonMap(new Partition(RES + "_0"),
            Collections.singletonMap("zone01-node1", "ONLINE")));
    int baseline = store.getBaselineVersion();
    int bestPossible = store.getBestPossibleVersion();
    Assert.assertFalse(
        store.overwritePartitionsIfUnchanged(reset, reset, baseline - 1, bestPossible));
    Assert.assertFalse(
        store.overwritePartitionsIfUnchanged(reset, reset, baseline, bestPossible - 1));
    Assert.assertEquals(store.getBaseline().get(RES).getRecord().getMapFields(),
        rotatedPlan().getRecord().getMapFields());
    Assert.assertTrue(store.overwritePartitionsIfUnchanged(reset, reset, baseline, bestPossible));
  }

  private static ResourceAssignment threeHostReality() {
    return assign("zone01-node1:ONLINE", "zone02-node1:ONLINE", "zone03-node1:ONLINE");
  }

  private static ResourceAssignment rotatedPlan() {
    return assign("zone02-node1:ONLINE", "zone03-node1:ONLINE", "zone01-node1:ONLINE");
  }

  private static Message pendingMessage(String partition, String host) {
    Message message = new Message(Message.MessageType.STATE_TRANSITION, "pending");
    message.setPartitionName(partition);
    message.setTgtName(host);
    message.setFromState("OFFLINE");
    message.setToState("ONLINE");
    return message;
  }

  // Runs two synchronous WAGED passes from a saved plan over the given current state and returns the
  // saved plan afterwards. Asserts no pass sends anything that takes a partition off its holder.
  private static Map<String, ResourceAssignment> runWithSavedPlan(List<InstanceConfig> nodes,
      ResourceAssignment savedPlan, ResourceAssignment savedBaseline, ResourceAssignment reality,
      boolean reseed, boolean throttled)
      throws Exception {
    return runWithSavedPlan(nodes, savedPlan, savedBaseline, reality, reseed, throttled, null);
  }

  private static Map<String, ResourceAssignment> runWithSavedPlan(List<InstanceConfig> nodes,
      ResourceAssignment savedPlan, ResourceAssignment savedBaseline, ResourceAssignment reality,
      boolean reseed, boolean throttled, Set<String> live, Message... pending)
      throws Exception {
    CurrentStateOutput cs = currentStates(reality, pending);
    ResourceControllerDataProvider dp = reseedClusterData(nodes, reality, reseed, throttled, live);
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, savedBaseline));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, savedPlan));
    WagedRebalancer rebalancer = newSyncRebalancer(dp, store);
    try {
      // A first pass settles the global baseline; the saved plans under test then go back in, so
      // the passes below run on them without a baseline recalculation.
      rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
      store.persistBaseline(Collections.singletonMap(RES, new ResourceAssignment(savedBaseline.getRecord())));
      store.persistBestPossibleAssignment(
          Collections.singletonMap(RES, new ResourceAssignment(savedPlan.getRecord())));
      for (int pass = 0; pass < 2; pass++) {
        assertHoldersKept(rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs).get(RES), reality);
      }
      return ImmutableMap.of("bestPossible", store.getBestPossibleAssignment().get(RES),
          "baseline", store.getBaseline().get(RES));
    } finally {
      rebalancer.close();
    }
  }

  private static ResourceControllerDataProvider reseedClusterData(List<InstanceConfig> nodes,
      ResourceAssignment reality, boolean reseed, boolean throttled, Set<String> live) {
    ResourceControllerDataProvider dp = buildClusterData(nodes, reality.getMappedPartitions().size(),
        reality.getReplicaMap(reality.getMappedPartitions().get(0)).size(), 1, true, live, 0);
    dp.getClusterConfig().setWagedStuckPlanReseedEnabled(reseed);
    if (throttled) {
      dp.getClusterConfig().setStateTransitionThrottleConfigs(Collections.singletonList(
          new StateTransitionThrottleConfig(StateTransitionThrottleConfig.RebalanceType.LOAD_BALANCE,
              StateTransitionThrottleConfig.ThrottleScope.PARTITION, 0)));
    }
    return dp;
  }

  // No pass may send anything that takes a partition off one of its holders.
  private static void assertHoldersKept(IdealState out, ResourceAssignment reality) {
    reality.getMappedPartitions().forEach(p -> reality.getReplicaMap(p).forEach((host, state) ->
        Assert.assertEquals(out.getInstanceStateMap(p.getPartitionName()).get(host), state, p + "@" + host)));
  }

  private static WagedRebalancer newSyncRebalancer(ResourceControllerDataProvider dp) {
    return newSyncRebalancer(dp, new MockAssignmentMetadataStore());
  }

  private static WagedRebalancer newSyncRebalancer(ResourceControllerDataProvider dp,
      MockAssignmentMetadataStore store) {
    WagedRebalancer rebalancer = new WagedRebalancer(store,
        ConstraintBasedAlgorithmFactory.getInstance(dp.getClusterConfig().getGlobalRebalancePreference()),
        Optional.empty());
    rebalancer.setGlobalRebalanceAsyncMode(false);
    rebalancer.setPartialRebalanceAsyncMode(false);
    return rebalancer;
  }

  private static Map<String, IdealState> computeWithSoleCopy(
      ResourceControllerDataProvider dp, String currentState) throws HelixRebalanceException {
    CurrentStateOutput cs = new CurrentStateOutput();
    cs.setCurrentState(RES, new Partition(RES + "_0"), "zone01-a", currentState);
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
    try {
      rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
      return rebalancer.computeNewIdealStates(dp, attachCapacity(dp, cs), cs);
    } finally { rebalancer.close(); }
  }

  private static IdealState buildIdealState(String name, int parts, int rf, int minActive, int maxPerNode, String tag) {
    IdealState is = new IdealState(name);
    is.setRebalanceMode(IdealState.RebalanceMode.FULL_AUTO);
    is.setRebalancerClassName(WagedRebalancer.class.getName());
    is.setReplicas(String.valueOf(rf));
    is.setMinActiveReplicas(minActive);
    is.setNumPartitions(parts);
    is.setStateModelDefRef("OnlineOffline");
    if (maxPerNode > 0) { is.setMaxPartitionsPerInstance(maxPerNode); }
    if (tag != null) { is.setInstanceGroupTag(tag); }
    IntStream.range(0, parts).forEach(i -> is.setPreferenceList(name + "_" + i, Collections.emptyList()));
    return is;
  }

  private static InstanceConfig buildNodeConfig(String name, String zone, int capacity, String... tags) {
    InstanceConfig cfg = new InstanceConfig(name);
    cfg.setDomain("zone=" + zone + ",instance=" + name);
    cfg.setInstanceEnabled(true);
    cfg.setInstanceCapacityMap(Collections.singletonMap(KEY, capacity));
    Arrays.asList(tags).forEach(cfg::addTag);
    return cfg;
  }

  private static List<InstanceConfig> buildZoneNodes(int[] zoneSizes) {
    List<InstanceConfig> configs = new ArrayList<>();
    IntStream.range(0, zoneSizes.length).forEach(z -> IntStream.rangeClosed(1, zoneSizes[z]).forEach(h ->
        configs.add(buildNodeConfig(String.format("zone%02d-node%d", z + 1, h), String.format("zone%02d", z + 1), 1))));
    return configs;
  }

  private static ResourceControllerDataProvider clusterData(List<InstanceConfig> nodes, int parts, int rf, int minAct) {
    return buildClusterData(nodes, parts, rf, minAct, true, null, 1);
  }

  private static ResourceControllerDataProvider buildClusterData(List<InstanceConfig> nodeConfigs, int parts, int rf,
      int minActive, boolean bestEffort, Set<String> liveSubset, int evennessWeight) {
    ResourceControllerDataProvider dp = new ResourceControllerDataProvider("TestCluster") {
      @Override public Map<String, Message> getMessages(String instance) { return Collections.emptyMap(); }

      @Override public Map<String, Long> getInstanceOfflineTimeMap() { return Collections.emptyMap(); }

      @Override
      public Set<HelixConstants.ChangeType> getRefreshedChangeTypes() {
        return EnumSet.of(HelixConstants.ChangeType.CLUSTER_CONFIG, HelixConstants.ChangeType.INSTANCE_CONFIG,
            HelixConstants.ChangeType.IDEAL_STATE, HelixConstants.ChangeType.RESOURCE_CONFIG,
            HelixConstants.ChangeType.LIVE_INSTANCE);
      }
    };
    dp.setAsyncTasksThreadPool(MoreExecutors.newDirectExecutorService());
    ClusterConfig config = new ClusterConfig("TestCluster");
    config.setTopology("/zone/instance");
    config.setFaultZoneType("zone");
    config.setTopologyAwareEnabled(true);
    config.setInstanceCapacityKeys(Collections.singletonList(KEY));
    config.setDefaultInstanceCapacityMap(Collections.singletonMap(KEY, 1));
    config.setDefaultPartitionWeightMap(Collections.singletonMap(KEY, 1));
    config.setGlobalRebalancePreference(ImmutableMap.of(ClusterConfig.GlobalRebalancePreferenceKey.EVENNESS,
        evennessWeight, ClusterConfig.GlobalRebalancePreferenceKey.LESS_MOVEMENT, 16));
    config.setWagedBestEffortPlacementEnabled(bestEffort);
    dp.setClusterConfig(config);
    Map<String, InstanceConfig> instanceConfigMap = new LinkedHashMap<>();
    List<LiveInstance> liveInstances = new ArrayList<>();
    nodeConfigs.forEach(c -> {
      instanceConfigMap.put(c.getInstanceName(), c);
      if (liveSubset == null || liveSubset.contains(c.getInstanceName())) {
        LiveInstance live = new LiveInstance(c.getInstanceName());
        live.setSessionId("session_" + c.getInstanceName());
        liveInstances.add(live);
      }
    });
    dp.setInstanceConfigMap(instanceConfigMap);
    dp.setLiveInstances(liveInstances);
    dp.setIdealStates(Collections.singletonList(buildIdealState(RES, parts, rf, minActive, 1, null)));
    dp.setResourceConfigMap(Collections.singletonMap(RES, new ResourceConfig(RES)));
    BuiltInStateModelDefinitions onlineOffline = BuiltInStateModelDefinitions.OnlineOffline;
    BuiltInStateModelDefinitions masterSlave = BuiltInStateModelDefinitions.MasterSlave;
    dp.setStateModelDefMap(ImmutableMap.of("OnlineOffline", onlineOffline.getStateModelDefinition(),
        "MasterSlave", masterSlave.getStateModelDefinition()));
    return dp;
  }
}
