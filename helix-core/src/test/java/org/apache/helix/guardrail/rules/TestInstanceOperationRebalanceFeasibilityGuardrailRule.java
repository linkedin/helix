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

package org.apache.helix.guardrail.rules;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.PropertyKey;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.controller.rebalancer.waged.WagedRebalancer;
import org.apache.helix.guardrail.GuardrailContext;
import org.apache.helix.guardrail.ValidationResult;
import org.apache.helix.guardrail.Violation;
import org.apache.helix.guardrail.WagedAssignmentProvider;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.Partition;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.model.ResourceConfig;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link InstanceOperationRebalanceFeasibilityGuardrailRule}. Cluster state (cluster
 * config, the target instance config, WAGED ideal states, live instances) is supplied through a
 * mocked {@link HelixDataAccessor}; the WAGED what-if is supplied through a stubbed
 * {@link WagedAssignmentProvider} that returns controlled baseline/candidate assignments (or throws),
 * so the rule's diffing and short-circuit logic is exercised with no ZooKeeper and no rebalancer.
 */
public class TestInstanceOperationRebalanceFeasibilityGuardrailRule {
  private static final String CLUSTER = "testCluster";
  private static final String INSTANCE = "instance0";
  private static final String RESOURCE = "testResource";
  private static final PropertyKey.Builder BUILDER = new PropertyKey.Builder(CLUSTER);

  // A provider that must never be invoked: any call fails the test. Used to prove the rule
  // short-circuits before ever running the (expensive) WAGED what-if.
  private static final WagedAssignmentProvider PROVIDER_MUST_NOT_RUN =
      (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
        throw new AssertionError("WAGED what-if must not run on this path");
      };

  private final InstanceOperationRebalanceFeasibilityGuardrailRule rule =
      new InstanceOperationRebalanceFeasibilityGuardrailRule();

  // ---------------------------------------------------------------------------------------------
  // Short-circuit / not-applicable paths (no simulation).
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testNullInstanceNameIsFeasible() {
    GuardrailContext context = GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(mock(HelixDataAccessor.class))
        .proposedInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE)
        .wagedAssignmentProvider(PROVIDER_MUST_NOT_RUN)
        .build();
    Assert.assertTrue(rule.validate(context).isFeasible());
  }

  @Test
  public void testNullProposedOperationIsFeasible() {
    GuardrailContext context = GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(mock(HelixDataAccessor.class))
        .instanceName(INSTANCE)
        .wagedAssignmentProvider(PROVIDER_MUST_NOT_RUN)
        .build();
    Assert.assertTrue(rule.validate(context).isFeasible());
  }

  @Test
  public void testNullProviderIsFeasible() {
    // Not wired for simulation: certify feasible rather than block every setInstanceOperation.
    GuardrailContext context = GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(mock(HelixDataAccessor.class))
        .instanceName(INSTANCE)
        .proposedInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE)
        .build();
    Assert.assertTrue(rule.validate(context).isFeasible());
  }

  @Test
  public void testNullClusterConfigIsFeasible() {
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(null).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testGuardrailDisabledByDefaultShortCircuits() {
    // Flag left unset (default false): the rule returns feasible before reading the instance config
    // or running the what-if. Both are stubbed to fail so a regression that reaches them is caught.
    ClusterConfig clusterConfig = new ClusterConfig(CLUSTER);
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(assignableInstance(INSTANCE)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testMissingInstanceConfigIsFeasible() {
    ClusterConfig clusterConfig = enabledClusterConfig();
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(null).when(dataAccessor).getProperty(BUILDER.instanceConfig(INSTANCE));
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testCurrentAlreadyNonAssignableIsFeasible() {
    // The target already holds no assignable capacity (EVACUATE), so setting UNKNOWN removes none.
    // This is also the path that excludes SWAP_IN, which is only reachable from a non-assignable
    // (UNKNOWN) state.
    ClusterConfig clusterConfig = enabledClusterConfig();
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(instance(INSTANCE, InstanceConstants.InstanceOperation.EVACUATE)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.UNKNOWN, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testSwapInFromUnknownIsFeasible() {
    // SWAP_IN's only valid predecessor is UNKNOWN (non-assignable), so the rule short-circuits and
    // never simulates -- documenting the SWAP_IN exclusion as a like-for-like trade.
    ClusterConfig clusterConfig = enabledClusterConfig();
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(instance(INSTANCE, InstanceConstants.InstanceOperation.UNKNOWN)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.SWAP_IN, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testNonReducingTargetOpIsFeasible() {
    // DISABLE keeps the instance in the assignable pool, so the rule short-circuits before the
    // what-if: DISABLE is not a placement-feasibility concern.
    ClusterConfig clusterConfig = enabledClusterConfig();
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(assignableInstance(INSTANCE)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.DISABLE, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testNoWagedResourcesIsFeasible() {
    // A non-WAGED resource cannot be broken by this operation, and the rule returns feasible before
    // running the what-if.
    ClusterConfig clusterConfig = enabledClusterConfig();
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(assignableInstance(INSTANCE)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    doReturn(ImmutableList.of(new IdealState("nonWagedResource"))).when(dataAccessor)
        .getChildValues(BUILDER.idealStates(), true);
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @Test
  public void testAnyLiveInstanceWagedResourceIsExempt() {
    // An ANY_LIVEINSTANCE resource keeps exactly one replica per live instance, so removing an
    // instance is a by-design N->N-1 reduction, never a capacity deficit. The rule must exempt such
    // a resource; here it is the only WAGED resource, so after the exemption there is nothing to
    // simulate and the (expensive) provider must never run.
    ClusterConfig clusterConfig = enabledClusterConfig();
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(clusterConfig).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(assignableInstance(INSTANCE)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    doReturn(ImmutableList.of(anyLiveInstanceWagedIdealState(RESOURCE))).when(dataAccessor)
        .getChildValues(BUILDER.idealStates(), true);
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, PROVIDER_MUST_NOT_RUN))
        .isFeasible());
  }

  @DataProvider(name = "inactiveTargets")
  public Object[][] inactiveTargets() {
    // {target is live, target's current operation, proposed operation}
    return new Object[][] {
        {false, InstanceConstants.InstanceOperation.ENABLE,
            InstanceConstants.InstanceOperation.EVACUATE},
        {false, InstanceConstants.InstanceOperation.ENABLE,
            InstanceConstants.InstanceOperation.UNKNOWN},
        {true, InstanceConstants.InstanceOperation.DISABLE,
            InstanceConstants.InstanceOperation.UNKNOWN}};
  }

  /**
   * The what-if runs with delayed rebalance off, where WAGED places replicas only on live ENABLE
   * instances. A target that is down or DISABLE holds none in either run, so draining it is
   * certified without running the what-if.
   */
  @Test(dataProvider = "inactiveTargets")
  public void testInactiveTargetSkipsWhatIf(boolean live,
      InstanceConstants.InstanceOperation currentOp,
      InstanceConstants.InstanceOperation proposedOp) {
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(instance(INSTANCE, currentOp)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    doReturn(live ? ImmutableList.of(INSTANCE, "instance1") : ImmutableList.of("instance1"))
        .when(dataAccessor).getChildNames(BUILDER.liveInstances());
    Assert.assertTrue(
        rule.validate(context(dataAccessor, proposedOp, PROVIDER_MUST_NOT_RUN)).isFeasible());
  }

  @Test
  public void testEvacuateFeasibleWhenReplicasFitElsewhere() {
    // Every partition keeps the same replica count after the drain: the operation is safe.
    Map<String, ResourceAssignment> assignment = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(assignment, assignment)));
    Assert.assertTrue(result.isFeasible());
  }

  @Test
  public void testEvacuateInfeasibleWhenPartitionLosesReplicas() {
    // Baseline places 3 replicas for _0; after the drain only 2 fit -> a violation for _0 only.
    Map<String, ResourceAssignment> baseline = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(
            RESOURCE + "_0", ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE", "instance2", "SLAVE"),
            RESOURCE + "_1", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"))));
    Map<String, ResourceAssignment> candidate = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(
            RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"),
            RESOURCE + "_1", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(baseline, candidate)));

    Assert.assertFalse(result.isFeasible());
    List<Violation> violations = result.getViolations();
    Assert.assertEquals(violations.size(), 1);
    Violation violation = violations.get(0);
    Assert.assertEquals(violation.getRuleId(),
        InstanceOperationRebalanceFeasibilityGuardrailRule.RULE_ID);
    Assert.assertEquals(violation.getResourceName(), RESOURCE);
    Assert.assertEquals(violation.getPartitionName(), RESOURCE + "_0");
    Assert.assertTrue(violation.getMessage().contains("from 3 to 2"),
        "message should report the replica drop: " + violation.getMessage());
  }

  @Test
  public void testUnknownTreatedLikeEvacuate() {
    // UNKNOWN removes the instance from the assignable pool just like EVACUATE, so an under-placed
    // partition is flagged the same way.
    Map<String, ResourceAssignment> baseline = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"))));
    Map<String, ResourceAssignment> candidate = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.UNKNOWN, fixedProvider(baseline, candidate)));
    Assert.assertFalse(result.isFeasible());
    Assert.assertEquals(result.getViolations().get(0).getPartitionName(), RESOURCE + "_0");
  }

  @Test
  public void testBatchIsJudgedTogether() {
    // Draining either instance alone fits, draining both loses a replica: one what-if must drain
    // every target at once, so the pair is blocked even though each member passes on its own.
    Map<String, ResourceAssignment> fits = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"))));
    Map<String, ResourceAssignment> shortfall = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance2", "MASTER"))));
    WagedAssignmentProvider provider = (cfg, instanceConfigs, liveInstances, idealStates,
        resourceConfigs) -> instanceConfigs.stream().filter(ic -> !ic.isAssignable()).count() == 2
        ? shortfall : fits;
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(assignableInstance("instance1")).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig("instance1"));
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, provider)).isFeasible());

    ValidationResult result = rule.validate(GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(dataAccessor)
        .instanceNames(ImmutableList.of(INSTANCE, "instance1"))
        .proposedInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE)
        .wagedAssignmentProvider(provider)
        .build());
    Assert.assertFalse(result.isFeasible());
    Assert.assertTrue(result.getViolations().get(0).getMessage()
        .contains("on instances instance0, instance1 reduces"), result.getViolations().toString());
  }

  @DataProvider(name = "inactiveSwapIns")
  public Object[][] inactiveSwapIns() {
    // A new instance joins UNKNOWN; a DISABLE one is assignable but still adds no active capacity.
    return new Object[][] {{InstanceConstants.InstanceOperation.UNKNOWN},
        {InstanceConstants.InstanceOperation.DISABLE}};
  }

  @Test(dataProvider = "inactiveSwapIns")
  public void testSwapInEnabledInTheSameWriteAddsItsCapacity(
      InstanceConstants.InstanceOperation swapInOperation) {
    // The drained replica fits only on the swap-in, which joins the pool in the same write.
    Map<String, ResourceAssignment> full = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of(INSTANCE, "MASTER", "instance1", "SLAVE"))));
    Map<String, ResourceAssignment> swapped = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("swapIn", "MASTER", "instance1", "SLAVE"))));
    Map<String, ResourceAssignment> shortfall = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER"))));
    // As in the real what-if, only a live ENABLE instance takes replicas.
    WagedAssignmentProvider provider =
        (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
          boolean drained = instanceConfigs.stream()
              .anyMatch(ic -> INSTANCE.equals(ic.getInstanceName()) && !ic.isAssignable());
          boolean swappedIn = instanceConfigs.stream()
              .anyMatch(ic -> "swapIn".equals(ic.getInstanceName()) && ic.getInstanceEnabled());
          return !drained ? full : swappedIn ? swapped : shortfall;
        };
    HelixDataAccessor dataAccessor = simulationAccessor();
    InstanceConfig swapIn = instance("swapIn", swapInOperation);
    doReturn(swapIn).when(dataAccessor).getProperty(BUILDER.instanceConfig("swapIn"));
    doReturn(ImmutableList.of(assignableInstance(INSTANCE), assignableInstance("instance1"),
        swapIn)).when(dataAccessor).getChildValues(BUILDER.instanceConfigs(), true);
    doReturn(ImmutableList.of(INSTANCE, "instance1", "swapIn")).when(dataAccessor)
        .getChildNames(BUILDER.liveInstances());

    Assert.assertFalse(rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, provider)).isFeasible());
    Assert.assertTrue(rule.validate(GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(dataAccessor)
        .instanceName(INSTANCE)
        .proposedInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE)
        .wagedAssignmentProvider(provider)
        .swapInInstanceNames(ImmutableList.of("swapIn"))
        .build()).isFeasible());
  }

  @Test
  public void testBatchDrainsOnlyLiveEnabledTargets() {
    // instance0 is live and ENABLE; instance3 is down. Only instance0 is drained in the what-if, so
    // the verdict names it alone.
    Map<String, ResourceAssignment> baseline = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"))));
    Map<String, ResourceAssignment> candidate = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER"))));
    WagedAssignmentProvider provider =
        (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
          Assert.assertTrue(instanceConfigs.stream()
                  .filter(ic -> ic != null && "instance3".equals(ic.getInstanceName()))
                  .allMatch(InstanceConfig::isAssignable),
              "the down target must not be drained in either what-if run");
          return fixedProvider(baseline, candidate).computeTargetAssignment(cfg, instanceConfigs,
              liveInstances, idealStates, resourceConfigs);
        };
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(assignableInstance("instance3")).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig("instance3"));
    doReturn(ImmutableList.of(assignableInstance(INSTANCE), assignableInstance("instance1"),
        assignableInstance("instance2"), assignableInstance("instance3"))).when(dataAccessor)
        .getChildValues(BUILDER.instanceConfigs(), true);

    ValidationResult result = rule.validate(GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(dataAccessor)
        .instanceNames(ImmutableList.of(INSTANCE, "instance3"))
        .proposedInstanceOperation(InstanceConstants.InstanceOperation.EVACUATE)
        .wagedAssignmentProvider(provider)
        .build());
    Assert.assertFalse(result.isFeasible());
    Assert.assertTrue(result.getViolations().get(0).getMessage()
        .contains("on instance instance0 reduces"), result.getViolations().toString());
  }

  @Test
  public void testNoLiveInstancesStillRunsWhatIf() {
    // An empty live list cannot be told apart from a missing LIVEINSTANCES path, so the target is
    // not skipped as down and the what-if still decides.
    Map<String, ResourceAssignment> baseline = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"))));
    Map<String, ResourceAssignment> candidate = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(ImmutableList.of()).when(dataAccessor).getChildNames(BUILDER.liveInstances());
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(baseline, candidate)));
    Assert.assertFalse(result.isFeasible());
  }

  @Test
  public void testSkipAndWhatIfUseOneLiveInstanceRead() {
    // The live set is read once, so the what-if simulates the same live instances the skip judged
    // even if the set changes between reads.
    List<String> firstRead = ImmutableList.of(INSTANCE, "instance1", "instance2");
    Map<String, ResourceAssignment> assignment = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER"))));
    List<List<String>> simulatedLiveInstances = new ArrayList<>();
    WagedAssignmentProvider provider =
        (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
          simulatedLiveInstances.add(liveInstances);
          return assignment;
        };
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(firstRead, ImmutableList.of("instance1")).when(dataAccessor)
        .getChildNames(BUILDER.liveInstances());
    Assert.assertTrue(rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, provider))
        .isFeasible());
    Assert.assertEquals(simulatedLiveInstances, ImmutableList.of(firstRead, firstRead));
  }

  @Test
  public void testBaselineProviderThrowsFailsClosed() {
    HelixDataAccessor dataAccessor = simulationAccessor();
    WagedAssignmentProvider provider =
        (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
          throw new RuntimeException("cannot compute");
        };
    ValidationResult result = rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, provider));
    Assert.assertFalse(result.isFeasible());
    Assert.assertTrue(result.getViolations().get(0).getMessage().contains("baseline"),
        "should fail closed citing the missing baseline: "
            + result.getViolations().get(0).getMessage());
    Assert.assertTrue(result.getViolations().get(0).isIndeterminate());
  }

  @Test
  public void testCandidateProviderThrowsFailsClosed() {
    // Baseline succeeds but applying the operation makes WAGED unable to compute any assignment.
    Map<String, ResourceAssignment> baseline = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance0", "MASTER"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    WagedAssignmentProvider provider =
        (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
          boolean candidate = instanceConfigs.stream()
              .filter(ic -> ic != null && INSTANCE.equals(ic.getInstanceName())).findFirst()
              .map(ic -> !ic.isAssignable()).orElse(true);
          if (candidate) {
            throw new RuntimeException("CAPACITY_DEFICIT");
          }
          return baseline;
        };
    ValidationResult result = rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, provider));
    Assert.assertFalse(result.isFeasible());
    Assert.assertTrue(
        result.getViolations().get(0).getMessage().contains("unable to compute an assignment"),
        "should fail closed citing the uncomputable assignment: "
            + result.getViolations().get(0).getMessage());
    Assert.assertFalse(result.getViolations().get(0).isIndeterminate());
  }

  @Test
  public void testViolationsCappedAtMax() {
    // 150 partitions each lose a replica -> 10 enumerated violations + 1 trailing overflow summary.
    Map<String, Map<String, String>> baselineMap = new java.util.LinkedHashMap<>();
    Map<String, Map<String, String>> candidateMap = new java.util.LinkedHashMap<>();
    for (int i = 0; i < 150; i++) {
      baselineMap.put(RESOURCE + "_" + i,
          ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"));
      candidateMap.put(RESOURCE + "_" + i, ImmutableMap.of("instance1", "MASTER"));
    }
    Map<String, ResourceAssignment> baseline =
        ImmutableMap.of(RESOURCE, resourceAssignment(baselineMap));
    Map<String, ResourceAssignment> candidate =
        ImmutableMap.of(RESOURCE, resourceAssignment(candidateMap));
    HelixDataAccessor dataAccessor = simulationAccessor();
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(baseline, candidate)));

    Assert.assertFalse(result.isFeasible());
    List<Violation> violations = result.getViolations();
    Assert.assertEquals(violations.size(), 11);
    Violation overflow = violations.get(10);
    Assert.assertNull(overflow.getPartitionName());
    Assert.assertTrue(overflow.getMessage().contains("of 150"),
        "overflow summary should record the true total: " + overflow.getMessage());
  }

  // ---------------------------------------------------------------------------------------------
  // Drain-feasibility fast path.
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testFastPathFeasibleShortCircuitsWithoutRunningWhatIf() {
    // A FEASIBLE verdict from the accept-only drain fast path certifies the drain without the rule
    // ever running the (expensive) baseline/candidate what-if: computeTargetAssignment throws, so any
    // fall-through to the full what-if fails the test.
    HelixDataAccessor dataAccessor = simulationAccessor();
    int[] fastPathCalls = {0};
    WagedAssignmentProvider provider = new WagedAssignmentProvider() {
      @Override
      public Map<String, ResourceAssignment> computeTargetAssignment(ClusterConfig cfg,
          List<InstanceConfig> instanceConfigs, List<String> liveInstances,
          List<IdealState> idealStates, List<ResourceConfig> resourceConfigs) {
        throw new AssertionError(
            "the full what-if must not run once the fast path proves the drain feasible");
      }

      @Override
      public WagedAssignmentProvider.DrainFeasibility attemptDrainFeasibilityShortCircuit(
          ClusterConfig cfg, List<InstanceConfig> instanceConfigs, List<String> liveInstances,
          List<IdealState> idealStates, List<ResourceConfig> resourceConfigs,
          String drainedInstanceName) {
        fastPathCalls[0]++;
        Assert.assertEquals(drainedInstanceName, INSTANCE,
            "the rule must probe the drain of the instance under operation");
        return WagedAssignmentProvider.DrainFeasibility.FEASIBLE;
      }
    };
    ValidationResult result = rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, provider));
    Assert.assertEquals(fastPathCalls[0], 1, "the rule must attempt the drain fast path exactly once");
    Assert.assertTrue(result.isFeasible(),
        "a FEASIBLE fast-path verdict must certify the drain as feasible");
  }

  @Test
  public void testFastPathInconclusiveFallsBackToWhatIfAndBlocks() {
    // An INCONCLUSIVE fast-path verdict must not short-circuit: the rule falls back to the full
    // what-if, which here drops a replica for _0 and blocks.
    Map<String, ResourceAssignment> baseline = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE", "instance2", "SLAVE"))));
    Map<String, ResourceAssignment> candidate = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    int[] fastPathCalls = {0};
    WagedAssignmentProvider provider = new WagedAssignmentProvider() {
      @Override
      public Map<String, ResourceAssignment> computeTargetAssignment(ClusterConfig cfg,
          List<InstanceConfig> instanceConfigs, List<String> liveInstances,
          List<IdealState> idealStates, List<ResourceConfig> resourceConfigs) {
        boolean isCandidate = instanceConfigs.stream()
            .filter(ic -> ic != null && INSTANCE.equals(ic.getInstanceName())).findFirst()
            .map(ic -> !ic.isAssignable()).orElse(true);
        return isCandidate ? candidate : baseline;
      }

      @Override
      public WagedAssignmentProvider.DrainFeasibility attemptDrainFeasibilityShortCircuit(
          ClusterConfig cfg, List<InstanceConfig> instanceConfigs, List<String> liveInstances,
          List<IdealState> idealStates, List<ResourceConfig> resourceConfigs,
          String drainedInstanceName) {
        fastPathCalls[0]++;
        return WagedAssignmentProvider.DrainFeasibility.INCONCLUSIVE;
      }
    };
    ValidationResult result = rule.validate(
        context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE, provider));
    Assert.assertTrue(fastPathCalls[0] > 0, "the rule must attempt the fast path");
    Assert.assertFalse(result.isFeasible(),
        "an INCONCLUSIVE fast path must fall back to the full what-if, which blocks here");
    Assert.assertEquals(result.getViolations().get(0).getPartitionName(), RESOURCE + "_0");
  }

  // ---------------------------------------------------------------------------------------------
  // WAGED instance tag isolation: the what-if carries a clique it cannot place forward on its
  // previous assignment instead of failing, so the assignment can still name the target.
  // ---------------------------------------------------------------------------------------------

  @Test
  public void testIsolationCarriedAssignmentStillNamingTheTargetIsInfeasible() {
    // Draining instance0 leaves its clique unplaceable, so both simulations return the same carried
    // assignment, which still names instance0. Its replica must stop counting once instance0 leaves
    // the assignable pool.
    Map<String, ResourceAssignment> carried = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(
            RESOURCE + "_0", ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"),
            RESOURCE + "_1", ImmutableMap.of("instance1", "MASTER", "instance2", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(isolationClusterConfig(true)).when(dataAccessor)
        .getProperty(BUILDER.clusterConfig());
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(carried, carried)));

    Assert.assertFalse(result.isFeasible());
    Assert.assertEquals(result.getViolations().size(), 1);
    Violation violation = result.getViolations().get(0);
    Assert.assertEquals(violation.getPartitionName(), RESOURCE + "_0");
    Assert.assertTrue(violation.getMessage().contains("from 2 to 1"),
        "message should report the replica drop: " + violation.getMessage());
  }

  @Test
  public void testWithoutIsolationEveryNonDroppedReplicaCounts() {
    // With isolation off every non DROPPED entry counts, on any instance. The default mode never
    // returns this pair, since an unplaceable clique fails the what-if outright.
    Map<String, ResourceAssignment> carried = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(isolationClusterConfig(false)).when(dataAccessor)
        .getProperty(BUILDER.clusterConfig());
    Assert.assertTrue(rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(carried, carried)))
        .isFeasible());
  }

  @Test
  public void testIsolationIgnoresInstancesUnusableInBothSimulations() {
    // An instance already out of the assignable pool, or unknown to the simulation, counts in
    // neither simulation, so only instance0 and instance1 count before the drain.
    Map<String, ResourceAssignment> carried = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0", ImmutableMap.of("instance0", "MASTER", "instance1",
            "SLAVE", "instance3", "SLAVE", "unknown", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(isolationClusterConfig(true)).when(dataAccessor)
        .getProperty(BUILDER.clusterConfig());
    doReturn(ImmutableList.of(assignableInstance(INSTANCE), assignableInstance("instance1"),
        instance("instance3", InstanceConstants.InstanceOperation.EVACUATE))).when(dataAccessor)
        .getChildValues(BUILDER.instanceConfigs(), true);
    ValidationResult result = rule.validate(context(dataAccessor,
        InstanceConstants.InstanceOperation.EVACUATE, fixedProvider(carried, carried)));

    Assert.assertFalse(result.isFeasible());
    Assert.assertEquals(result.getViolations().size(), 1);
    Assert.assertTrue(result.getViolations().get(0).getMessage().contains("from 2 to 1"),
        "only instance0 and instance1 should count: " + result.getViolations().get(0).getMessage());
  }

  @DataProvider(name = "untaggedResources")
  public Object[][] untaggedResources() {
    return new Object[][] {{null}, {""}};
  }

  /**
   * With isolation on, a resource whose tag is the empty string can use every instance, like a
   * resource with no tag. Draining an instance that holds one of its carried replicas reports the
   * same single loss as for the resource with no tag.
   */
  @Test(dataProvider = "untaggedResources")
  public void testIsolationCountsAnEmptyTagLikeNoTag(String tag) {
    ValidationResult result = validateCarriedDrain(tag);
    Assert.assertFalse(result.isFeasible());
    Assert.assertEquals(result.getViolations().size(), 1);
    Violation violation = result.getViolations().get(0);
    Assert.assertEquals(violation.getResourceName(), RESOURCE);
    Assert.assertEquals(violation.getPartitionName(), RESOURCE + "_0");
    Assert.assertTrue(violation.getMessage().contains("from 2 to 1"),
        "message should report the replica drop: " + violation.getMessage());
    Assert.assertEquals(violation.getMessage(),
        validateCarriedDrain(null).getViolations().get(0).getMessage());
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers.
  // ---------------------------------------------------------------------------------------------

  // Evacuates the target with isolation on while both simulations return the same carried
  // assignment, which keeps a replica of the resource on the target.
  private ValidationResult validateCarriedDrain(String tag) {
    Map<String, ResourceAssignment> carried = ImmutableMap.of(RESOURCE, resourceAssignment(
        ImmutableMap.of(RESOURCE + "_0",
            ImmutableMap.of("instance0", "MASTER", "instance1", "SLAVE"))));
    HelixDataAccessor dataAccessor = simulationAccessor();
    doReturn(isolationClusterConfig(true)).when(dataAccessor)
        .getProperty(BUILDER.clusterConfig());
    IdealState idealState = wagedIdealState(RESOURCE);
    idealState.setInstanceGroupTag(tag);
    doReturn(ImmutableList.of(idealState)).when(dataAccessor)
        .getChildValues(BUILDER.idealStates(), true);
    return rule.validate(context(dataAccessor, InstanceConstants.InstanceOperation.EVACUATE,
        fixedProvider(carried, carried)));
  }

  private static ClusterConfig isolationClusterConfig(boolean isolation) {
    ClusterConfig clusterConfig = enabledClusterConfig();
    clusterConfig.setWagedInstanceTagIsolationEnabled(isolation);
    return clusterConfig;
  }

  private GuardrailContext context(HelixDataAccessor dataAccessor,
      InstanceConstants.InstanceOperation proposedOp, WagedAssignmentProvider provider) {
    return GuardrailContext.newBuilder(CLUSTER)
        .dataAccessor(dataAccessor)
        .instanceName(INSTANCE)
        .proposedInstanceOperation(proposedOp)
        .wagedAssignmentProvider(provider)
        .build();
  }

  // A fully-wired accessor for the simulation path: enabled cluster, an assignable target instance,
  // one WAGED resource, a couple of live instances, and a small assignable instance pool.
  private HelixDataAccessor simulationAccessor() {
    HelixDataAccessor dataAccessor = mock(HelixDataAccessor.class);
    when(dataAccessor.keyBuilder()).thenReturn(BUILDER);
    doReturn(enabledClusterConfig()).when(dataAccessor).getProperty(BUILDER.clusterConfig());
    doReturn(assignableInstance(INSTANCE)).when(dataAccessor)
        .getProperty(BUILDER.instanceConfig(INSTANCE));
    doReturn(ImmutableList.of(wagedIdealState(RESOURCE))).when(dataAccessor)
        .getChildValues(BUILDER.idealStates(), true);
    doReturn(ImmutableList.of()).when(dataAccessor).getChildValues(BUILDER.resourceConfigs(), true);
    doReturn(ImmutableList.of(assignableInstance(INSTANCE), assignableInstance("instance1"),
        assignableInstance("instance2"))).when(dataAccessor)
        .getChildValues(BUILDER.instanceConfigs(), true);
    doReturn(ImmutableList.of(INSTANCE, "instance1", "instance2")).when(dataAccessor)
        .getChildNames(BUILDER.liveInstances());
    return dataAccessor;
  }

  // Returns the baseline assignment while the target instance in the passed configs is still
  // assignable, and the candidate assignment once the rule has flipped it non-assignable.
  private static WagedAssignmentProvider fixedProvider(Map<String, ResourceAssignment> baseline,
      Map<String, ResourceAssignment> candidate) {
    return (cfg, instanceConfigs, liveInstances, idealStates, resourceConfigs) -> {
      boolean isCandidate = instanceConfigs.stream()
          .filter(ic -> ic != null && INSTANCE.equals(ic.getInstanceName())).findFirst()
          .map(ic -> !ic.isAssignable()).orElse(true);
      return isCandidate ? candidate : baseline;
    };
  }

  private static ClusterConfig enabledClusterConfig() {
    ClusterConfig clusterConfig = new ClusterConfig(CLUSTER);
    clusterConfig.setInstanceOperationRebalanceGuardrailEnabled(true);
    return clusterConfig;
  }

  private static InstanceConfig assignableInstance(String name) {
    // A default InstanceConfig is ENABLE, i.e. assignable.
    return new InstanceConfig(name);
  }

  private static InstanceConfig instance(String name,
      InstanceConstants.InstanceOperation operation) {
    InstanceConfig instanceConfig = new InstanceConfig(name);
    instanceConfig.setInstanceOperation(operation);
    return instanceConfig;
  }

  private static IdealState wagedIdealState(String resource) {
    IdealState idealState = new IdealState(resource);
    idealState.setRebalancerClassName(WagedRebalancer.class.getName());
    // isWagedEnabled requires FULL_AUTO in addition to the WAGED rebalancer class; real WAGED
    // resources are always FULL_AUTO.
    idealState.setRebalanceMode(IdealState.RebalanceMode.FULL_AUTO);
    return idealState;
  }

  private static IdealState anyLiveInstanceWagedIdealState(String resource) {
    IdealState idealState = wagedIdealState(resource);
    // "ANY_LIVEINSTANCE" is exactly what IdealState.getReplicas() returns for such resources.
    idealState.setReplicas("ANY_LIVEINSTANCE");
    return idealState;
  }

  private static ResourceAssignment resourceAssignment(Map<String, Map<String, String>> partitions) {
    ResourceAssignment resourceAssignment = new ResourceAssignment(RESOURCE);
    List<String> partitionNames = new ArrayList<>(partitions.keySet());
    for (String partitionName : partitionNames) {
      resourceAssignment.addReplicaMap(new Partition(partitionName), partitions.get(partitionName));
    }
    return resourceAssignment;
  }
}
