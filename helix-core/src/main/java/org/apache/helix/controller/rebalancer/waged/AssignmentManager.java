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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.apache.helix.HelixDefinedState;
import org.apache.helix.HelixRebalanceException;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.rebalancer.util.DelayedRebalanceUtil;
import org.apache.helix.controller.rebalancer.waged.model.AssignableNode;
import org.apache.helix.controller.rebalancer.waged.model.ClusterContext;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModel;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.model.ClusterTopologyConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.Partition;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.monitoring.metrics.model.LatencyMetric;


/**
 * A manager class for fetching assignment from metadata store.
 */
class AssignmentManager {
  private final LatencyMetric _stateReadLatency;

  public AssignmentManager(LatencyMetric stateReadLatency) {
    _stateReadLatency = stateReadLatency;
  }

  Map<String, ResourceAssignment> getLastPublishedAssignment(AssignmentMetadataStore store,
      Set<String> resources) throws HelixRebalanceException {
    if (store == null) {
      return Collections.emptyMap();
    }
    synchronized (store) {
      AssignmentMetadataStore.PendingPartial pending = store.getPendingPartial();
      if (pending == null) {
        return getBestPossibleAssignment(store, new CurrentStateOutput(), resources);
      }
      Map<String, ResourceAssignment> published = new HashMap<>(pending.input);
      published.keySet().retainAll(resources);
      return published;
    }
  }

  // Validate a cached partial result before dispatch. Never select a
  // destination here. Only the normal partial run can replace a stale proposal.
  Map<String, ResourceAssignment> getBestPossibleForDispatch(AssignmentMetadataStore store,
      ResourceControllerDataProvider data, CurrentStateOutput current, Set<String> resources)
      throws HelixRebalanceException {
    if (store == null || !data.getClusterConfig().isWagedBestEffortPlacementEnabled()) {
      return getBestPossibleAssignment(store, current, resources);
    }
    Map<String, ResourceAssignment> result;
    AssignmentMetadataStore.PendingPartial pending;
    synchronized (store) {
      result = getBestPossibleAssignment(store, current, resources);
      pending = store.getPendingPartial();
    }
    if (pending == null) {
      return result;
    }
    Set<String> live = data.getEnabledLiveInstances();
    boolean joined = !pending.live.containsAll(live);
    Map<String, String> liveIds = new HashMap<>();
    Set<String> arrivals = new HashSet<>();
    if (joined) {
      String key = ClusterTopologyConfig.createFromClusterConfig(data.getClusterConfig()).getEndNodeType();
      data.getAssignableInstanceConfigMap().forEach((host, config) -> {
        if (live.contains(host)) {
          String id = config.getLogicalId(key);
          liveIds.put(host, id);
          if (!pending.live.contains(host)) {
            arrivals.add(id);
          }
        }
      });
    }
    boolean singleSlot = data.getClusterConfig().getMaxPartitionsPerInstance() == 1;
    Set<String> occupied = singleSlot ? occupiedSlots(current, resources) : Collections.emptySet();
    result.forEach((resource, plan) -> {
      IdealState ideal = data.getIdealState(resource);
      if (!singleSlot && ideal.getMaxPartitionsPerInstance() != 1) {
        return;
      }
      ResourceAssignment previous = pending.input.getOrDefault(resource, new ResourceAssignment(resource));
      Set<String> busy = singleSlot ? occupied : occupiedSlots(current, Collections.singleton(resource));
      // A host can join or a later global run can replace the baseline while the
      // previous pass's async partial result is waiting for dispatch.
      ResourceAssignment baseline = store.getCachedBaseline(resource);
      boolean changed = joined || (baseline != null && !baseline.equals(pending.baseline.get(resource)));
      // The last slot needed for MIN matters just as much as the last slot for full
      // replication. An unsent baseline choice can strand it in the wrong zone.
      long partitions = ideal.getPartitionSet().size();
      int replicas = ideal.getReplicaCount(live.size());
      int minimum = DelayedRebalanceUtil.getMinActiveReplica(ideal, replicas);
      boolean retry = changed && (live.size() >= partitions * replicas || (live.size() >= partitions * minimum
          && ideal.getPartitionSet().stream()
              .anyMatch(name -> plan.getReplicaMap(new Partition(name)).size() < minimum)));
      for (Partition part : plan.getMappedPartitions()) {
        Map<String, String> prior = previous.getReplicaMap(part);
        Map<String, String> proposed = plan.getReplicaMap(part);
        if (prior.keySet().containsAll(proposed.keySet())) {
          continue;
        }
        String name = part.getPartitionName();
        Set<String> homes = new HashSet<>(previous.getRecord().getListFields()
            .getOrDefault(name, Collections.emptyList()));
        homes.addAll(plan.getRecord().getListFields().getOrDefault(name, Collections.emptyList()));
        // An unsent replacement is not a commitment. If a disk came back, let
        // partial choose again, without discarding a recovery on that disk.
        boolean returned = !Collections.disjoint(homes, arrivals);
        boolean reconsider = changed && proposed.entrySet().containsAll(prior.entrySet())
            && (homes.isEmpty() || returned);
        Map<String, String> kept = new HashMap<>(proposed);
        for (String host : proposed.keySet()) {
          if (prior.containsKey(host) || !live.contains(host)
              || current.getCurrentState(resource, part, host) != null
              || current.getPendingMessage(resource, part, host) != null) {
            continue;
          }
          boolean offBaseline = baseline != null && !baseline.getReplicaMap(part).containsKey(host);
          if (busy.contains(host) || (reconsider && (returned || retry || offBaseline)
              && !homes.contains(liveIds.get(host)))) {
            kept.remove(host);
          }
        }
        plan.addReplicaMap(part, kept);
      }
    });
    return result;
  }

  private static Set<String> occupiedSlots(CurrentStateOutput current, Set<String> resources) {
    Set<String> busy = new HashSet<>();
    for (String resource : resources) {
      current.getCurrentStateMap(resource).values().forEach(states -> busy.addAll(states.keySet()));
      current.getPendingMessageMap(resource).values().forEach(messages -> busy.addAll(messages.keySet()));
    }
    return busy;
  }

  // Older short plans have no disk hints. If the baseline agrees with every surviving
  // placement, reserve the returning slot until partial runs. Never add a placement.
  static void reserveReturningSlots(AssignmentMetadataStore store, ClusterModel model,
      Map<String, ResourceAssignment> previous) {
    ClusterContext context = model.getContext();
    if (store == null || !context.isBestEffortPlacementEnabled()) {
      return;
    }
    previous.forEach((resource, plan) -> {
      if (!plan.getRecord().getListFields().isEmpty()) {
        return;
      }
      ResourceAssignment baseline = store.getCachedBaseline(resource);
      if (baseline == null || plan.getMappedPartitions().stream().anyMatch(partition ->
          !baseline.getReplicaMap(partition).keySet()
              .containsAll(plan.getReplicaMap(partition).keySet()))) {
        return;
      }
      ResourceAssignment logicalPlan = context.getBestPossibleAssignment().get(resource);
      for (Partition partition : plan.getMappedPartitions()) {
        Map<String, String> placed = plan.getReplicaMap(partition);
        for (String host : baseline.getReplicaMap(partition).keySet()) {
          AssignableNode node = model.getAssignableNodes().get(host);
          if (node != null && !placed.containsKey(host)
              && context.isEnabledLiveLogicalId(node.getLogicalId())) {
            logicalPlan.getRecord().getListFields()
                .computeIfAbsent(partition.getPartitionName(), key -> new ArrayList<>())
                .add(node.getLogicalId());
          }
        }
      }
    });
  }

  // BEST_POSSIBLE map fields contain placements only. List fields remember which
  // logical IDs have data, even when a clean session has no CURRENTSTATE.
  static void rememberMissingHomes(ResourceControllerDataProvider data, ClusterModel model,
      CurrentStateOutput current, Map<String, ResourceAssignment> next) {
    ClusterContext context = model.getContext();
    Map<String, ResourceAssignment> previous = context.getBestPossibleAssignment();
    if (!context.isBestEffortPlacementEnabled() || previous.isEmpty()) {
      return;
    }
    Set<String> live = data.getEnabledLiveInstances();
    if (live.size() == data.getAssignableInstances().size() && previous.values().stream()
        .allMatch(plan -> plan.getRecord().getListFields().isEmpty())) {
      return;
    }
    String idKey =
        ClusterTopologyConfig.createFromClusterConfig(data.getClusterConfig()).getEndNodeType();
    boolean persisted = data.getClusterConfig().isPersistBestPossibleAssignment()
        || data.getClusterConfig().isPersistIntermediateAssignment();
    // Only offline and disabled instances keep a claim, not evacuated or removed ones.
    Map<String, String> offlineIds = new HashMap<>();
    data.getAssignableInstanceConfigMap().forEach((host, config) -> {
      if (!live.contains(host)) {
        offlineIds.put(host, config.getLogicalId(idKey));
      }
    });
    Set<String> missing = new HashSet<>(offlineIds.values());
    Set<String> unreported = new HashSet<>(missing);
    for (AssignableNode node : model.getAssignableNodes().values()) {
      if (!context.hasCommitment(node)) {
        unreported.add(node.getLogicalId());
      }
    }
    previous.forEach((resource, old) -> {
      IdealState desired = data.getIdealState(resource);
      int replicas = desired.getReplicaCount(live.size());
      String initial = data.getStateModelDef(desired.getStateModelDefRef()).getInitialState();
      ResourceAssignment plan = next.get(resource);
      for (String name : desired.getPartitionSet()) {
        Partition partition = new Partition(name);
        Map<String, String> placed =
            plan == null ? Collections.emptyMap() : plan.getReplicaMap(partition);
        // A replacement in the plan is not a replacement on disk yet.
        if (placed.size() >= replicas && current.getPendingMessageMap(resource, partition).isEmpty()
            && current.getCurrentStateMap(resource, partition).entrySet()
                .containsAll(placed.entrySet())) {
          continue;
        }
        // Even a home still in the plan during the delay needs its claim: on
        // a clean restart its empty CURRENTSTATE looks like an unsent bootstrap.
        Set<String> homes = new TreeSet<>(old.getReplicaMap(partition).keySet());
        homes.retainAll(missing);
        homes.addAll(old.getRecord().getListFields().getOrDefault(name, Collections.emptyList()));
        homes.retainAll(unreported);
        // A temporary bootstrap can lose its session before even its pending
        // message is observed. The last published target is a disk hint only.
        Map<String, String> last = desired.getInstanceStateMap(name);
        if (persisted && last != null && desired.getPreferenceList(name) != null) {
          for (String host : desired.getPreferenceList(name)) {
            if (offlineIds.containsKey(host) && isActiveState(last.get(host), initial)) {
              homes.add(offlineIds.get(host));
            }
          }
        }
        // A temporary MIN copy can finish and lose its session before the
        // next pipeline sees ONLINE. Remember it from the pending message too.
        extraCopies(current, resource, partition, placed).forEach((host, state) -> {
          AssignableNode node = model.getAssignableNodes().get(host);
          if (node != null && isActiveState(state, initial)) {
            homes.add(node.getLogicalId());
          }
        });
        placed.forEach((host, state) -> {
          AssignableNode node = model.getAssignableNodes().get(host);
          String id = node.getLogicalId();
          if (!context.hasCommitment(node) && context.isRecoveryHome(resource, name, id)) {
            homes.add(id);
          }
        });
        if (!homes.isEmpty()) {
          next.computeIfAbsent(resource, ResourceAssignment::new).getRecord()
              .setListField(name, new ArrayList<>(homes));
        }
      }
    });
  }

  static Map<String, String> extraCopies(CurrentStateOutput current, String resource,
      Partition partition, Map<String, String> placed) {
    Map<String, String> extra = new HashMap<>(current.getCurrentStateMap(resource, partition));
    extra.putAll(current.getPendingStateMap(resource, partition));
    extra.keySet().removeAll(placed.keySet());
    return extra;
  }

  static boolean isActiveState(String state, String initial) {
    return state != null && !initial.equals(state) && !HelixDefinedState.ERROR.name().equals(state)
        && !HelixDefinedState.DROPPED.name().equals(state);
  }

  /**
   * @param assignmentMetadataStore
   * @param currentStateOutput
   * @param resources
   * @return The current baseline assignment. If record does not exist in the
   *         assignmentMetadataStore, return the current state assignment.
   * @throws HelixRebalanceException
   */
  public Map<String, ResourceAssignment> getBaselineAssignment(AssignmentMetadataStore assignmentMetadataStore,
      CurrentStateOutput currentStateOutput, Set<String> resources) throws HelixRebalanceException {
    Map<String, ResourceAssignment> currentBaseline = new HashMap<>();
    if (assignmentMetadataStore != null) {
      try {
        _stateReadLatency.startMeasuringLatency();
        currentBaseline = new HashMap<>(assignmentMetadataStore.getBaseline());
        _stateReadLatency.endMeasuringLatency();
      } catch (Exception ex) {
        throw new HelixRebalanceException(
            "Failed to get the current baseline assignment because of unexpected error.",
            HelixRebalanceException.Type.INVALID_REBALANCER_STATUS,
            HelixRebalanceException.FailureCategory.METADATA_STORE_IO, ex);
      }
    }
    currentBaseline.keySet().retainAll(resources);

    // For resources without baseline, fall back to current state  assignments
    Set<String> missingResources = new HashSet<>(resources);
    missingResources.removeAll(currentBaseline.keySet());
    currentBaseline.putAll(currentStateOutput.getAssignment(missingResources));

    return currentBaseline;
  }

  /**
   * @param assignmentMetadataStore
   * @param currentStateOutput
   * @param resources
   * @return The current best possible assignment. If record does not exist in the
   *         assignmentMetadataStore, return the current state assignment.
   * @throws HelixRebalanceException
   */
  public Map<String, ResourceAssignment> getBestPossibleAssignment(
      AssignmentMetadataStore assignmentMetadataStore, CurrentStateOutput currentStateOutput,
      Set<String> resources) throws HelixRebalanceException {
    Map<String, ResourceAssignment> currentBestAssignment = new HashMap<>();
    if (assignmentMetadataStore != null) {
      try {
        _stateReadLatency.startMeasuringLatency();
        currentBestAssignment =
            assignmentMetadataStore.getBestPossibleAssignment().entrySet().stream().collect(
                Collectors.toMap(Map.Entry::getKey,
                    entry -> new ResourceAssignment(entry.getValue().getRecord())));
        _stateReadLatency.endMeasuringLatency();
      } catch (Exception ex) {
        throw new HelixRebalanceException(
            "Failed to get the current best possible assignment because of unexpected error.",
            HelixRebalanceException.Type.INVALID_REBALANCER_STATUS,
            HelixRebalanceException.FailureCategory.METADATA_STORE_IO, ex);
      }
    }
    currentBestAssignment.keySet().retainAll(resources);

    // For resources without best possible states, fall back to current state  assignments
    Set<String> missingResources = new HashSet<>(resources);
    missingResources.removeAll(currentBestAssignment.keySet());
    currentBestAssignment.putAll(currentStateOutput.getAssignment(missingResources));

    return currentBestAssignment;
  }
}
