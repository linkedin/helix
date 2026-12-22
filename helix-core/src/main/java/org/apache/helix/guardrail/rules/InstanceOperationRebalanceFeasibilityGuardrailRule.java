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
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.helix.PropertyKey;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.guardrail.GuardrailContext;
import org.apache.helix.guardrail.GuardrailRule;
import org.apache.helix.guardrail.ReadOnlyDataAccessor;
import org.apache.helix.guardrail.ValidationResult;
import org.apache.helix.guardrail.WagedAssignmentProvider;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Guard rail that blocks a {@code setInstanceOperation} request when draining the target instance out
 * of the WAGED <em>assignable pool</em> would leave one or more partitions unable to place all their
 * replicas &mdash; i.e. the operation would cause a WAGED rebalance failure. Catching it before the ZK
 * write turns a silent, cluster-wide {@code CAPACITY_DEFICIT} into an actionable {@code 400}.
 * <p>
 * <b>Trigger.</b> WAGED only places replicas on instances where {@link InstanceConfig#isAssignable()}
 * is true, so an operation can newly break placement only when it moves the target <em>out</em> of the
 * pool (currently assignable, proposed not). The rule derives that from {@code isAssignable()} rather
 * than a hard-coded operation list, so it covers the capacity-reducing transitions
 * ({@code ENABLE|DISABLE -> EVACUATE|UNKNOWN}) and skips operations that keep or return the instance to
 * the pool ({@code ENABLE}, {@code DISABLE}, {@code SWAP_IN}) or act on an already non-assignable one.
 * It also skips a target that is down or {@code DISABLE}d. The what-if runs with delayed rebalance
 * off, where only live {@code ENABLE} instances are active and hold replicas, so such a target
 * holds none in either run and both runs place replicas on the same active instances: each
 * partition's placeable replica count, which is all this rule compares, is the same. Draining it
 * still changes WAGED's global baseline, which spans every assignable instance. In theory that
 * could make the candidate's baseline fail (for example {@code CAPACITY_DEFICIT}), which the full
 * what-if would report as a block and this skip certifies instead. That is very unlikely, because
 * the remaining assignable instances still include every active one.
 * <p>
 * <b>Check.</b> When the operation moves the target out of the pool, the rule delegates to the shared
 * {@link WagedRebalanceFeasibilityWhatIf}: it runs the read-only WAGED what-if (via the injected
 * {@link WagedAssignmentProvider}) twice &mdash; once on current state (baseline) and once with the
 * operation applied to a copy of the target's {@link InstanceConfig} (candidate) &mdash; and flags only
 * partitions whose placeable replica count drops between them, so a pre-existing deficit is never
 * blamed on this operation. Because the what-if runs the real {@code ReadOnlyWagedRebalancer}, the diff
 * already reflects WAGED's own hard constraints (capacity, replica-count, fault-zone); the rule adds no
 * separate capacity math of its own. A batch ({@link GuardrailContext#getInstanceNames()}) is judged
 * in one what-if with every target drained, so a set that only fails together is still blocked. A
 * swap-in enabled in the same write ({@link GuardrailContext#getSwapInInstanceNames()}) joins the
 * pool in the candidate run, so a drain that fits only on its swap-in passes.
 * <p>
 * <b>Behavior.</b> Opt-in via
 * {@link ClusterConfig#setInstanceOperationRebalanceGuardrailEnabled(boolean)}, disabled by default;
 * the disabled path returns before any simulation or ZK read, doubling as a kill switch. Because
 * draining a node is often operationally mandatory (failing hardware, decommission), the verdict is
 * overridable with {@code force=true}. It is best-effort admission control, not a serialized invariant:
 * computed from a snapshot (concurrent drains are not mutually serialized), it exempts
 * {@code ANY_LIVEINSTANCE} resources (their by-design N&rarr;N-1 reduction is not a deficit) and fails
 * closed with a force-able message if the baseline what-if itself cannot be computed.
 */
public class InstanceOperationRebalanceFeasibilityGuardrailRule implements GuardrailRule {
  public static final String RULE_ID = "INSTANCE_OPERATION_CAUSES_WAGED_UNPLACEABLE";
  private static final Logger LOG =
      LoggerFactory.getLogger(InstanceOperationRebalanceFeasibilityGuardrailRule.class);

  @Override
  public String getId() {
    return RULE_ID;
  }

  @Override
  public ValidationResult validate(GuardrailContext context) {
    Collection<String> instanceNames = context.getInstanceNames();
    InstanceConstants.InstanceOperation proposedOp = context.getProposedInstanceOperation();
    if (instanceNames.isEmpty() || proposedOp == null) {
      // Not an instance-operation mutation; nothing for this rule to certify.
      return ValidationResult.feasible();
    }

    WagedAssignmentProvider provider = context.getWagedAssignmentProvider();
    if (provider == null) {
      // No what-if seam was supplied, so this call is not wired for simulation. Certify feasible
      // rather than block every setInstanceOperation on a wiring gap; the endpoints that intend to
      // enforce this rule always inject a provider (covered by tests).
      return ValidationResult.feasible();
    }

    ReadOnlyDataAccessor dataAccessor = context.getDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    ClusterConfig clusterConfig = dataAccessor.getProperty(keyBuilder.clusterConfig());
    if (clusterConfig == null) {
      // No cluster config to simulate against; defer to downstream validation.
      return ValidationResult.feasible();
    }
    if (!clusterConfig.isInstanceOperationRebalanceGuardrailEnabled()) {
      // Opt-in guard rail, disabled by default. Returning here (before the WAGED what-if and the
      // fail-closed reads below) is also the kill switch: disabling the rule via ClusterConfig backs
      // it out for every caller with a single config change.
      return ValidationResult.feasible();
    }

    Map<String, InstanceConfig> currentConfigs = new LinkedHashMap<>();
    Map<String, InstanceConfig> candidateConfigs = new LinkedHashMap<>();
    for (String instanceName : instanceNames) {
      InstanceConfig currentConfig =
          dataAccessor.getProperty(keyBuilder.instanceConfig(instanceName));
      // A missing instance has no config to change (the write path rejects it), and one already
      // outside the assignable pool removes no capacity (covers SWAP_IN and any change out of an
      // already non-assignable state).
      if (currentConfig == null || !currentConfig.isAssignable()) {
        continue;
      }
      // Candidate config = the target with the proposed operation applied. Copy the ZNRecord so the
      // baseline config object is never mutated.
      InstanceConfig candidateConfig = new InstanceConfig(new ZNRecord(currentConfig.getRecord()));
      candidateConfig.setInstanceOperation(proposedOp);
      // An operation that keeps the instance in the assignable pool (ENABLE / DISABLE) relocates no
      // replicas, so WAGED placement feasibility is unchanged.
      if (!candidateConfig.isAssignable()) {
        currentConfigs.put(instanceName, currentConfig);
        candidateConfigs.put(instanceName, candidateConfig);
      }
    }
    if (candidateConfigs.isEmpty()) {
      return ValidationResult.feasible();
    }

    List<String> liveInstances = WagedRebalanceFeasibilityWhatIf.readLiveInstances(dataAccessor);
    List<String> inactiveTargets =
        removeTargetsOutsideSteadyStateActivePool(liveInstances, currentConfigs, candidateConfigs);
    if (!inactiveTargets.isEmpty()) {
      LOG.info("Skipped the WAGED what-if for operation {} on {} in cluster {}: down or DISABLE, "
              + "so outside the steady-state active pool in both the baseline and the candidate.",
          proposedOp, inactiveTargets, context.getClusterName());
      if (candidateConfigs.isEmpty()) {
        return ValidationResult.feasible();
      }
    }

    // A swap-in enabled in the same write brings its capacity into the pool, so the candidate run
    // can place the drained replicas there. It is enabled by ADMIN, as the write path does, which
    // clears whatever kept it out of the pool. Only an ENABLE instance is active in the what-if,
    // so a DISABLE swap-in still adds capacity.
    List<String> swapIns = new ArrayList<>();
    for (String swapIn : context.getSwapInInstanceNames()) {
      InstanceConfig currentConfig = dataAccessor.getProperty(keyBuilder.instanceConfig(swapIn));
      if (currentConfig == null || currentConfig.getInstanceEnabled()
          || candidateConfigs.containsKey(swapIn)) {
        continue;
      }
      InstanceConfig candidateConfig = new InstanceConfig(new ZNRecord(currentConfig.getRecord()));
      candidateConfig.setInstanceOperation(new InstanceConfig.InstanceOperation.Builder()
          .setOperation(InstanceConstants.InstanceOperation.ENABLE)
          .setSource(InstanceConstants.InstanceOperationSource.ADMIN).build());
      currentConfigs.put(swapIn, currentConfig);
      candidateConfigs.put(swapIn, candidateConfig);
      swapIns.add(swapIn);
    }

    // From here: the targets drain their capacity from the pool, and their swap-ins add theirs.
    // Simulate the fit.
    List<IdealState> wagedIdealStates =
        WagedRebalanceFeasibilityWhatIf.collectWagedIdealStates(dataAccessor);
    if (wagedIdealStates.isEmpty()) {
      // No WAGED resources: there is no WAGED global rebalance for this operation to break.
      return ValidationResult.feasible();
    }

    String mutation = "operation " + proposedOp
        + (swapIns.isEmpty() ? "" : " with swap-in " + String.join(", ", swapIns) + " enabled");
    return WagedRebalanceFeasibilityWhatIf.evaluate(context, clusterConfig, liveInstances,
        currentConfigs, candidateConfigs, wagedIdealStates, mutation,
        "Free up assignable capacity, or add instances to the assignable pool", RULE_ID, true);
  }

  // The what-if disables delayed rebalance, so WAGED's active pool is exactly the live instances
  // whose operation is ENABLE (getEnabledLiveInstances). A target outside it holds no replicas in
  // either run, so every partition's placeable replica count is the same (see the class Javadoc).
  // Removes such targets from both maps and returns their names. An empty live list cannot be told
  // apart from a missing LIVEINSTANCES path, so it keeps every target and the what-if decides.
  private static List<String> removeTargetsOutsideSteadyStateActivePool(
      List<String> liveInstanceNames, Map<String, InstanceConfig> currentConfigs,
      Map<String, InstanceConfig> candidateConfigs) {
    if (liveInstanceNames.isEmpty()) {
      return Collections.emptyList();
    }
    Set<String> liveInstances = new HashSet<>(liveInstanceNames);
    List<String> removed = new ArrayList<>();
    Iterator<Map.Entry<String, InstanceConfig>> iterator = currentConfigs.entrySet().iterator();
    while (iterator.hasNext()) {
      Map.Entry<String, InstanceConfig> entry = iterator.next();
      if (!liveInstances.contains(entry.getKey())
          || entry.getValue().getInstanceOperation().getOperation()
          != InstanceConstants.InstanceOperation.ENABLE) {
        removed.add(entry.getKey());
        candidateConfigs.remove(entry.getKey());
        iterator.remove();
      }
    }
    return removed;
  }
}
