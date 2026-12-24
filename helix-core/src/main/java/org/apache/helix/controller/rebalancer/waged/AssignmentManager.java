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
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.helix.HelixDefinedState;
import org.apache.helix.HelixRebalanceException;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.rebalancer.util.DelayedRebalanceUtil;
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
