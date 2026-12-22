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
import org.apache.helix.controller.rebalancer.waged.model.ClusterModelProvider;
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
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestWagedBestEffortPlacement {
  private static final String RES = "TestResource";
  private static final String KEY = "PARTITION_COUNT";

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
    WagedRebalancer rebalancer = newSyncRebalancer(dp);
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
  }

  @Test
  public void testShortBaselineDoesNotEvictAnotherPartitionsCopy() throws Exception {
    // The replacement in z2 cannot take partition 0. The baseline gave it z3's slot instead,
    // but partition 1 is already serving there. A short baseline is not a request to drop it.
    ResourceControllerDataProvider dp =
        swapClusterData("z2-new", InstanceConstants.InstanceOperation.UNKNOWN, false);
    ResourceAssignment baseline = assign("z2-holder:ONLINE,z3-n1:ONLINE", "z4-n1:ONLINE");
    ResourceAssignment serving = assign("z2-holder:ONLINE", "z3-n1:ONLINE,z4-n1:ONLINE");
    ResourceAssignment result = calc(dp, dp.getEnabledLiveInstances(), baseline, serving);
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
    WagedRebalancer rebalancer = new WagedRebalancer(store, ConstraintBasedAlgorithmFactory.getInstance(
        dp.getClusterConfig().getGlobalRebalancePreference()), Optional.empty());
    rebalancer.setGlobalRebalanceAsyncMode(false);
    rebalancer.setPartialRebalanceAsyncMode(false);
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

  private static CurrentStateOutput currentStates(ResourceAssignment assignment) {
    CurrentStateOutput cs = new CurrentStateOutput();
    assignment.getMappedPartitions().forEach(p -> assignment.getReplicaMap(p)
        .forEach((host, state) -> cs.setCurrentState(RES, p, host, state)));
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
    CurrentStateOutput cs = currentStateOf(threeHostReality());
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    WagedRebalancer rebalancer = newReseedRebalancer(store, dp);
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
      CurrentStateOutput cs = currentStateOf(threeHostReality());
      MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
      WagedRebalancer rebalancer = newReseedRebalancer(store, held);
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
    CurrentStateOutput cs = currentStateOf(reality, pending);
    ResourceControllerDataProvider dp = reseedClusterData(nodes, reality, reseed, throttled, live);
    MockAssignmentMetadataStore store = new MockAssignmentMetadataStore();
    store.persistBaseline(Collections.singletonMap(RES, savedBaseline));
    store.persistBestPossibleAssignment(Collections.singletonMap(RES, savedPlan));
    WagedRebalancer rebalancer = newReseedRebalancer(store, dp);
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

  private static CurrentStateOutput currentStateOf(ResourceAssignment reality, Message... pending) {
    CurrentStateOutput cs = new CurrentStateOutput();
    reality.getMappedPartitions().forEach(p -> reality.getReplicaMap(p)
        .forEach((host, state) -> cs.setCurrentState(RES, p, host, state)));
    for (Message message : pending) {
      cs.setPendingMessage(RES, new Partition(message.getPartitionName()), message.getTgtName(), message);
    }
    return cs;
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

  private static WagedRebalancer newReseedRebalancer(MockAssignmentMetadataStore store,
      ResourceControllerDataProvider dp) {
    WagedRebalancer rebalancer = new WagedRebalancer(store,
        ConstraintBasedAlgorithmFactory.getInstance(dp.getClusterConfig().getGlobalRebalancePreference()),
        Optional.empty());
    rebalancer.setGlobalRebalanceAsyncMode(false);
    rebalancer.setPartialRebalanceAsyncMode(false);
    return rebalancer;
  }

  // No pass may send anything that takes a partition off one of its holders.
  private static void assertHoldersKept(IdealState out, ResourceAssignment reality) {
    reality.getMappedPartitions().forEach(p -> reality.getReplicaMap(p).forEach((host, state) ->
        Assert.assertEquals(out.getInstanceStateMap(p.getPartitionName()).get(host), state, p + "@" + host)));
  }

  private static WagedRebalancer newSyncRebalancer(ResourceControllerDataProvider dp) {
    WagedRebalancer rebalancer = new WagedRebalancer(new MockAssignmentMetadataStore(),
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
