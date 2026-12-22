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

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.stream.Collectors;

import org.apache.helix.HelixDefinedState;
import org.apache.helix.HelixManager;
import org.apache.helix.api.config.StateTransitionThrottleConfig;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.Partition;
import org.apache.helix.model.Resource;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.util.RebalanceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resets the stuck partitions of WAGED's saved BEST_POSSIBLE and BASELINE to their current state
 * when nothing in the cluster can move. See {@link
 * org.apache.helix.model.ClusterConfig.ClusterConfigProperty#WAGED_STUCK_PLAN_RESEED_ENABLED}.
 */
class StuckPlanReseeder {
  private static final Logger LOG = LoggerFactory.getLogger(StuckPlanReseeder.class);

  private final AssignmentMetadataStore _store;
  private final GlobalRebalanceRunner _globalRebalanceRunner;
  private final HelixManager _manager;
  private final IntConsumer _resetReporter;
  private final Consumer<Boolean> _heldOffReporter;
  // Partitions (resource/partition) reset while the enabled-live hosts and the saved baseline
  // stayed as they were after it, so a plan stuck again without a change is not reset twice.
  private volatile Set<String> _reseeded = Collections.emptySet();
  private volatile Set<String> _reseedHosts = Collections.emptySet();
  private volatile int _reseedBaselineVersion = -1;
  // The instances, by operation, that held the reset off in the last run, so the WARN is logged
  // only when they change.
  private volatile Map<String, Set<String>> _heldOffBy = Collections.emptyMap();

  /**
   * @param resetReporter   takes the number of partitions each reset rewrote
   * @param heldOffReporter takes, every run, whether an instance operation holds the reset off
   */
  StuckPlanReseeder(AssignmentMetadataStore store, GlobalRebalanceRunner globalRebalanceRunner,
      HelixManager manager, IntConsumer resetReporter, Consumer<Boolean> heldOffReporter) {
    _store = store;
    _globalRebalanceRunner = globalRebalanceRunner;
    _manager = manager;
    _resetReporter = resetReporter;
    _heldOffReporter = heldOffReporter;
  }

  // A new leadership term may reset every partition once more, and logs what holds it off again.
  void forgetResets() {
    _reseeded = Collections.emptySet();
    _heldOffBy = Collections.emptyMap();
  }

  // The reset is turned off, so nothing holds it off.
  void release() {
    _heldOffBy = Collections.emptyMap();
    _heldOffReporter.accept(false);
  }

  /**
   * @param baselineVersion     the BASELINE version read before this pipeline computed anything
   * @param bestPossibleVersion the BEST_POSSIBLE version this pipeline's targets came from
   */
  void reseed(ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
      Map<String, IdealState> idealStates, CurrentStateOutput currentStateOutput,
      int baselineVersion, int bestPossibleVersion) {
    // Enabled-live excludes DISABLE, EVACUATE, SWAP_IN and UNKNOWN hosts.
    Set<String> settled = clusterData.getEnabledLiveInstances();
    forgetResetsAfterChange(settled, baselineVersion);
    // Every run, so the held-off gauge and log stay current.
    boolean heldOff = reportHeldOff(clusterData);
    if (heldOff || !isQuiet(currentStateOutput)) {
      return;
    }
    Scan scan = new Scan(clusterData, resourceMap, currentStateOutput, settled);
    if (!scan.run(idealStates) || scan._stuck.isEmpty()
        || !write(scan, clusterData.getClusterName(), baselineVersion, bestPossibleVersion)) {
      return;
    }
    remember(scan._stuck, settled);
    _resetReporter.accept(scan._stuck.values().stream().mapToInt(Map::size).sum());
    LOG.warn("Reset BEST_POSSIBLE of {} in cluster {}, and BASELINE where it differed, to the "
            + "current state: no transition can carry out their plan and nothing else in the "
            + "cluster can move.",
        scan._stuck.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey,
            entry -> entry.getValue().size() + " partitions")), clusterData.getClusterName());
    if (_manager != null) {
      RebalanceUtil.scheduleOnDemandPipeline(clusterData.getClusterName(), 0L, false);
    }
  }

  // A partition stuck again with no host joining or leaving and no new baseline is left stuck, so
  // the reset can never feed a loop with the rebalance that undoes it.
  private void forgetResetsAfterChange(Set<String> settled, int baselineVersion) {
    if (baselineVersion != _reseedBaselineVersion || !settled.equals(_reseedHosts)) {
      _reseeded = Collections.emptySet();
    }
  }

  // Nothing in flight could still carry out a plan, and no baseline being computed would
  // overwrite the reset when it lands.
  private boolean isQuiet(CurrentStateOutput currentStateOutput) {
    return !_globalRebalanceRunner.isBaselineInFlight()
        && currentStateOutput.getPendingMessages().values().stream()
        .allMatch(byPartition -> byPartition.values().stream().allMatch(Map::isEmpty));
  }

  // A swap, an evacuation or an UNKNOWN instance can last for hours and holds the reset off for
  // the whole cluster until an operator or a dropped node ends it, so it is reported. A pending
  // message or a baseline in flight passes on its own and is not.
  private boolean reportHeldOff(ResourceControllerDataProvider clusterData) {
    Map<String, Set<String>> heldOffBy = new TreeMap<>();
    heldOffBy.put("SWAP_OUT",
        new TreeSet<>(clusterData.getSwapOutToSwapInInstancePairs().keySet()));
    heldOffBy.put("EVACUATE", new TreeSet<>(clusterData.getEvacuatingInstances()));
    heldOffBy.put("UNKNOWN", new TreeSet<>(clusterData.getUnknownInstances()));
    heldOffBy.values().removeIf(Set::isEmpty);
    if (heldOffBy.isEmpty() && !_heldOffBy.isEmpty()) {
      LOG.info("Stuck WAGED plan reset in cluster {} is no longer held off.",
          clusterData.getClusterName());
    } else if (!heldOffBy.isEmpty() && !heldOffBy.equals(_heldOffBy)) {
      LOG.warn("Stuck WAGED plan reset in cluster {} is held off until these instances finish "
          + "their operation or leave: {}", clusterData.getClusterName(), heldOffBy);
    }
    _heldOffBy = heldOffBy;
    _heldOffReporter.accept(!heldOffBy.isEmpty());
    return !heldOffBy.isEmpty();
  }

  // A stuck resource's partitions that already sit where their plan says get their BASELINE reset
  // too, so no stale baseline pulls them away once a host frees up. A controller that lost
  // leadership while computing must not write its view.
  private boolean write(Scan scan, String clusterName, int baselineVersion,
      int bestPossibleVersion) {
    Map<String, Map<Partition, Map<String, String>>> baseline = new HashMap<>();
    scan._stuck.forEach((resource, partitions) -> {
      baseline.put(resource,
          new HashMap<>(scan._aligned.getOrDefault(resource, Collections.emptyMap())));
      baseline.get(resource).putAll(partitions);
    });
    try {
      return (_manager == null || _manager.isLeader()) && _store.overwritePartitionsIfUnchanged(
          baseline, scan._stuck, baselineVersion, bestPossibleVersion);
    } catch (Exception e) {
      LOG.error("Failed to reset the stuck WAGED plan of {} in cluster {}.", scan._stuck.keySet(),
          clusterName, e);
      return false;
    }
  }

  private void remember(Map<String, Map<Partition, Map<String, String>>> stuck,
      Set<String> settled) {
    Set<String> reseeded = new HashSet<>(_reseeded);
    stuck.forEach((resource, partitions) -> partitions.keySet()
        .forEach(partition -> reseeded.add(resource + "/" + partition.getPartitionName())));
    _reseeded = reseeded;
    _reseedHosts = new HashSet<>(settled);
    _reseedBaselineVersion = _store.getBaselineVersion();
  }

  // True when the controller has nothing to send for the partition: no ERROR, every current
  // replica is in the target, and every target state is already reached, a replica missing from
  // the current state counting as the initial state.
  private static boolean isAtTarget(Map<String, String> holders, Map<String, String> target,
      String initialState) {
    if (holders.containsValue(HelixDefinedState.ERROR.name())
        || !target.keySet().containsAll(holders.keySet())) {
      return false;
    }
    return target.entrySet().stream()
        .allMatch(e -> e.getValue().equals(holders.getOrDefault(e.getKey(), initialState)));
  }

  private static void add(Map<String, Map<Partition, Map<String, String>>> byResource,
      String resource, Partition partition, Map<String, String> stateMap) {
    byResource.computeIfAbsent(resource, key -> new HashMap<>()).put(partition, stateMap);
  }

  // One pass over the resources: which partitions are stuck, and which already sit where their
  // plan says. Any partition that can still move makes the whole pass give up.
  private final class Scan {
    private final ResourceControllerDataProvider _clusterData;
    private final Map<String, Resource> _resourceMap;
    private final CurrentStateOutput _currentStateOutput;
    private final Set<String> _settled;
    private final Map<String, ResourceAssignment> _plans = _store.getBestPossibleAssignment();
    private final Map<String, ResourceAssignment> _baselines = _store.getBaseline();
    private final Map<String, Map<Partition, Map<String, String>>> _stuck = new HashMap<>();
    private final Map<String, Map<Partition, Map<String, String>>> _aligned = new HashMap<>();
    private WagedResourceWeightsProvider _weights;
    private WagedInstanceCapacity _capacity;

    Scan(ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
        CurrentStateOutput currentStateOutput, Set<String> settled) {
      _clusterData = clusterData;
      _resourceMap = resourceMap;
      _currentStateOutput = currentStateOutput;
      _settled = settled;
    }

    // False when something can still move, so nothing may be reset.
    boolean run(Map<String, IdealState> idealStates) {
      return idealStates.values().stream().allMatch(this::scanResource);
    }

    private boolean scanResource(IdealState idealState) {
      String resource = idealState.getResourceName();
      StateModelDefinition stateModel =
          _clusterData.getStateModelDef(idealState.getStateModelDefRef());
      ResourceAssignment plan = _plans.get(resource);
      Map<Partition, Map<String, String>> current =
          _currentStateOutput.getCurrentStateMap(resource);
      if (stateModel == null || plan == null || !current.keySet().stream()
          .allMatch(p -> idealState.getPartitionSet().contains(p.getPartitionName()))) {
        return false;
      }
      return idealState.getPartitionSet().stream().allMatch(partitionName -> scanPartition(
          idealState, new Partition(partitionName), stateModel.getInitialState(), plan,
          current.getOrDefault(new Partition(partitionName), Collections.emptyMap())));
    }

    private boolean scanPartition(IdealState idealState, Partition partition, String initialState,
        ResourceAssignment plan, Map<String, String> holders) {
      String resource = idealState.getResourceName();
      String partitionName = partition.getPartitionName();
      Map<String, String> target = idealState.getInstanceStateMap(partitionName);
      List<String> preference = idealState.getPreferenceList(partitionName);
      List<String> preferred = preference == null ? Collections.emptyList() : preference;
      // Only replicas that all serve are kept as they are; ERROR and initial-state ones need their
      // own transitions first.
      if (!isAtTarget(holders, target == null ? Collections.emptyMap() : target, initialState)
          || holders.containsValue(initialState) || !_settled.containsAll(holders.keySet())
          || !_settled.containsAll(preferred)) {
        return false;
      }
      Set<String> planned = plan.getReplicaMap(partition).keySet();
      List<String> missing = preferred.stream().filter(host -> !holders.containsKey(host))
          .collect(Collectors.toList());
      if (missing.isEmpty()) {
        if (hasSameCopies(resource, partition, holders, planned)
            && planned.equals(holders.keySet())) {
          add(_aligned, resource, partition, plan.getReplicaMap(partition));
        }
        return true;
      }
      // The targets must come from the saved plan, and the mapping only tries the first missing
      // hosts in preference order, one more than the replicas it is short of.
      int tried = preferred.size() + StateTransitionThrottleConfig.DEFAULT_NUM_TRANSIT_REPLICAS
          - holders.size();
      if (tried <= 0 || !new HashSet<>(preferred).equals(planned) || canTakeAny(resource,
          partitionName, missing.subList(0, Math.min(tried, missing.size())))) {
        return false;
      }
      if (hasSameCopies(resource, partition, holders, planned)
          && !_reseeded.contains(resource + "/" + partitionName)) {
        add(_stuck, resource, partition, new HashMap<>(holders));
      }
      return true;
    }

    // Only a plan that places the copies the hosts hold elsewhere is reset; one short of a copy in
    // either plan keeps it, so the copy comes back once a host frees up.
    private boolean hasSameCopies(String resource, Partition partition,
        Map<String, String> holders, Set<String> planned) {
      ResourceAssignment baseline = _baselines.get(resource);
      return holders.size() == planned.size() && baseline != null
          && baseline.getReplicaMap(partition).size() == planned.size();
    }

    // The mapping's own gate, slot cap included, on what each host can still take given what it
    // holds now rather than the map this pipeline already charged. Only a host that refuses
    // matters, so the capacity an admit takes is never given back.
    private boolean canTakeAny(String resource, String partitionName, List<String> hosts) {
      if (_capacity == null) {
        _weights = new WagedResourceWeightsProvider(_clusterData);
        _capacity = new WagedInstanceCapacity(_clusterData);
        _capacity.process(_clusterData, _currentStateOutput, _resourceMap, _weights);
      }
      Map<String, Integer> weight = _weights.getPartitionWeights(resource, partitionName);
      Map<String, Integer> required = weight == null ? Collections.emptyMap() : weight;
      return hosts.stream().anyMatch(host ->
          _capacity.checkAndReduceInstanceCapacity(host, resource, partitionName, required));
    }
  }
}
