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

  private static Message pendingMessage(String partition, String host) {
    Message message = new Message(Message.MessageType.STATE_TRANSITION, "pending");
    message.setPartitionName(partition);
    message.setTgtName(host);
    message.setFromState("OFFLINE");
    message.setToState("ONLINE");
    return message;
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
