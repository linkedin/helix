package org.apache.helix.controller.rebalancer.waged.model;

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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import org.apache.helix.HelixException;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.Partition;
import org.apache.helix.model.ResourceAssignment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * This class tracks the rebalance-related global cluster status.
 */
public class ClusterContext {
  private static final Logger LOG = LoggerFactory.getLogger(ClusterContext.class.getName());
  // The estimations below are only reset by scopeEstimates, before anything is placed.
  // This estimation helps to ensure global partition count evenness
  private int _estimatedMaxPartitionCount;
  // This estimation helps to ensure global top state replica count evenness
  private int _estimatedMaxTopStateCount;
  // This estimation helps to ensure per-resource partition count evenness
  private final Map<String, Integer> _estimatedMaxPartitionByResource = new HashMap<>();
  // This estimation helps to ensure global resource usage evenness.
  private float _estimatedMaxUtilization;
  // This estimation helps to ensure global resource top state usage evenness.
  private float _estimatedTopStateMaxUtilization;

  // map{zoneName : map{resourceName : set(partitionNames)}}
  private Map<String, Map<String, Set<String>>> _assignmentForFaultZoneMap = new HashMap<>();
  // Records about the previous assignment
  // <ResourceName, ResourceAssignment contains the baseline assignment>
  private final Map<String, ResourceAssignment> _baselineAssignment;
  // <ResourceName, ResourceAssignment contains the best possible assignment>
  private final Map<String, ResourceAssignment> _bestPossibleAssignment;
  // Memoized per-(resource, partition) instance->state views derived from the immutable
  // _baselineAssignment and _bestPossibleAssignment fields. These lookups are invariant for the
  // whole rebalance run, so caching them avoids recomputing the same map (and allocating a throwaway
  // Partition key) for every candidate node while scoring a replica. Keyed: resource -> partition -> map.
  private final Map<String, Map<String, Map<String, String>>> _baselineAssignmentStateMapCache =
      new ConcurrentHashMap<>();
  private final Map<String, Map<String, Map<String, String>>> _bestPossibleAssignmentStateMapCache =
      new ConcurrentHashMap<>();
  // Estimate remaining capacity after assignment. Used to compute score when sorting replicas.
  private final Map<String, Long> _estimateUtilizationMap;
  // Cluster total capacity. Used to compute score when sorting replicas.
  private final Map<String, Long> _clusterCapacityMap;
  private final List<String> _preferredScoringKeys;
  // The capacity keys on which the top state usage is scored, when they are configured separately
  // from the preferred scoring keys; null otherwise.
  private final List<String> _topStateScoringKeys;
  // The steepness of the top state usage score, or -1 when not configured.
  private final double _topStateScoringAlpha;
  private final String _clusterName;
  // True when the WAGED algorithm should isolate a rebalance failure to the failing
  // instance-group-tag group and every group connected to it through shared nodes, instead of
  // failing the whole rebalance. Read from the cluster config, default false.
  private final boolean _instanceTagIsolationEnabled;
  // True when WAGED_BEST_EFFORT_PLACEMENT_ENABLED is set on ClusterConfig; places all feasible
  // replicas instead of failing on capacity deficits or missing candidates. Default false.
  private final boolean _bestEffortPlacementEnabled;
  // Logical IDs of currently enabled and live instances. Populated in best-effort mode so 1-hop
  // relocation outside the baseline never moves a replica onto a disabled or offline node.
  private Set<String> _enabledLiveLogicalIds;
  // Current and in-flight copies, as instanceName -> resourceName -> partitionNames.
  private Map<String, Map<String, Set<String>>> _liveDataByInstance = Collections.emptyMap();
  private boolean _baselineWithCurrentState;
  // Logical ID -> resources with unconfirmed homes. Only serving models reserve slots.
  private Map<String, Set<String>> _reservedHomes;
  private final Map<String, String> _resourceInstanceGroupTags = new HashMap<>();
  // The replicas the totals below are summed over. Kept only when instance tag isolation is on and
  // a capacity key is short, so the deficit can be split across the groups that own them.
  private final Set<AssignableReplica> _managedReplicas;
  /**
   * Construct the cluster context based on the current instance status.
   * @param replicaSet All the partition replicas that are managed by the rebalancer
   * @param nodeSet All the active nodes that are managed by the rebalancer
   */
  ClusterContext(Set<AssignableReplica> replicaSet, Set<AssignableNode> nodeSet,
                 Map<String, ResourceAssignment> baselineAssignment, Map<String, ResourceAssignment> bestPossibleAssignment) {
    this(replicaSet, nodeSet, baselineAssignment, bestPossibleAssignment, null);
  }

  ClusterContext(Set<AssignableReplica> replicaSet, Set<AssignableNode> nodeSet,
                 Map<String, ResourceAssignment> baselineAssignment, Map<String, ResourceAssignment> bestPossibleAssignment,
                 ClusterConfig clusterConfig) {
    int instanceCount = nodeSet.size();
    int totalReplicas = 0;
    int totalTopStateReplicas = 0;
    Map<String, Long> totalUsage = new HashMap<>();
    Map<String, Long> totalTopStateUsage = new HashMap<>();
    Map<String, Long> totalCapacity = new HashMap<>();
    List<String> preferredScoringKeys =
        Optional.ofNullable(clusterConfig).map(ClusterConfig::getPreferredScoringKeys).orElse(null);
    List<String> topStateScoringKeys =
        Optional.ofNullable(clusterConfig).map(ClusterConfig::getTopStateScoringKeys).orElse(null);
    _topStateScoringAlpha = Optional.ofNullable(clusterConfig)
        .map(ClusterConfig::getTopStateScoringAlpha).orElse(-1d);
    _clusterName = Optional.ofNullable(clusterConfig).map(ClusterConfig::getClusterName).orElse(null);
    _bestEffortPlacementEnabled = Optional.ofNullable(clusterConfig)
        .map(ClusterConfig::isWagedBestEffortPlacementEnabled)
        .orElse(ClusterConfig.DEFAULT_WAGED_BEST_EFFORT_PLACEMENT_ENABLED);
    // Best-effort placement handles deficits and missing candidates at replica granularity, so it
    // takes precedence over whole-clique skipping in WAGED_INSTANCE_TAG_ISOLATION_ENABLED.
    _instanceTagIsolationEnabled = !_bestEffortPlacementEnabled
        && Optional.ofNullable(clusterConfig)
            .map(ClusterConfig::isWagedInstanceTagIsolationEnabled)
            .orElse(ClusterConfig.DEFAULT_WAGED_INSTANCE_TAG_ISOLATION_ENABLED);

    for (Map.Entry<String, List<AssignableReplica>> entry : replicaSet.stream()
        .collect(Collectors.groupingBy(AssignableReplica::getResourceName))
        .entrySet()) {
      int replicas = entry.getValue().size();
      totalReplicas += replicas;
      if (_instanceTagIsolationEnabled) {
        _resourceInstanceGroupTags.put(entry.getKey(),
            entry.getValue().get(0).getResourceInstanceGroupTag());
      }

      int replicaCnt = Math.max(1, estimateAvgReplicaCount(replicas, instanceCount));
      _estimatedMaxPartitionByResource.put(entry.getKey(), replicaCnt);

      for (AssignableReplica replica : entry.getValue()) {
        if (replica.isReplicaTopState()) {
          totalTopStateReplicas += 1;
          replica.getCapacity().forEach(
              (key, value) -> totalTopStateUsage.compute(key, (k, v) -> (v == null) ? (long) value : (v + value)));
        }
        replica.getCapacity().forEach(
            (key, value) -> totalUsage.compute(key, (k, v) -> (v == null) ? (long) value : (v + value)));
      }
    }
    nodeSet.forEach(node -> node.getMaxCapacity().forEach(
        (key, value) -> totalCapacity.compute(key, (k, v) -> (v == null) ? (long) value : (v + value))));
    _preferredScoringKeys =
        getValidScoringKeys("PREFERRED_SCORING_KEYS", preferredScoringKeys, totalCapacity.keySet());
    _topStateScoringKeys =
        getValidScoringKeys("TOP_STATE_SCORING_KEYS", topStateScoringKeys, totalCapacity.keySet());

    // TODO: these variables correspond to one constraint each, and may become unnecessary if the
    // constraints are not used. A better design is to make them pluggable.
    if (totalCapacity.isEmpty()) {
      // If no capacity is configured, we treat the cluster as fully utilized.
      _estimatedMaxUtilization = 1f;
      _estimatedTopStateMaxUtilization = 1f;
      _estimateUtilizationMap = Collections.emptyMap();
      _clusterCapacityMap = Collections.emptyMap();
    } else {
      _estimatedMaxUtilization = estimateMaxUtilization(totalCapacity, totalUsage, _preferredScoringKeys);
      _estimatedTopStateMaxUtilization = estimateMaxUtilization(totalCapacity, totalTopStateUsage,
          _topStateScoringKeys != null ? _topStateScoringKeys : _preferredScoringKeys);
      _estimateUtilizationMap = estimateUtilization(totalCapacity, totalUsage);
      _clusterCapacityMap = Collections.unmodifiableMap(totalCapacity);
    }
    _managedReplicas = _instanceTagIsolationEnabled
        && _estimateUtilizationMap.values().stream().anyMatch(left -> left < 0)
        ? Collections.unmodifiableSet(replicaSet) : Collections.<AssignableReplica>emptySet();
    LOG.info("clusterName: {}, preferredScoringKeys: {}, topStateScoringKeys: {}, "
            + "topStateScoringAlpha: {}, estimatedMaxUtilization: {}, "
            + "estimatedTopStateMaxUtilization: {}",
        _clusterName, _preferredScoringKeys, _topStateScoringKeys, _topStateScoringAlpha,
        _estimatedMaxUtilization, _estimatedTopStateMaxUtilization);
    _estimatedMaxPartitionCount = estimateAvgReplicaCount(totalReplicas, instanceCount);
    _estimatedMaxTopStateCount = estimateAvgReplicaCount(totalTopStateReplicas, instanceCount);
    _baselineAssignment = baselineAssignment;
    _bestPossibleAssignment = bestPossibleAssignment;
  }


  /**
   * Get List of preferred scoring keys if set.
   *
   * @return PreferredScoringKeys which is used in computation of evenness score, without the keys
   *         that are not capacity keys of the cluster; null if none is set or left
   */
  public List<String> getPreferredScoringKeys() {
    return _preferredScoringKeys;
  }

  /**
   * Get the capacity keys on which the top state usage evenness is scored, if they are configured
   * separately from the preferred scoring keys.
   *
   * @return the configured top state scoring keys, without the keys that are not capacity keys of
   *         the cluster, or null if none is set or left; the top state usage is then scored on
   *         {@link #getPreferredScoringKeys()}
   */
  public List<String> getTopStateScoringKeys() {
    return _topStateScoringKeys;
  }

  /**
   * Keeps the scoring keys that are capacity keys of the cluster. The configured keys are not
   * checked against the capacity keys when they are written, and a capacity key can be removed
   * later; an unknown key would make the usage estimates and scores fail on every rebalance.
   *
   * @return the keys that are capacity keys, or null if none is set or left
   */
  private List<String> getValidScoringKeys(String setting, List<String> keys,
      Set<String> capacityKeys) {
    if (keys == null || keys.isEmpty()) {
      return null;
    }
    if (capacityKeys.isEmpty()) {
      // No capacity is configured, so there is nothing to score on or to check against.
      return keys;
    }
    List<String> validKeys =
        keys.stream().filter(capacityKeys::contains).collect(Collectors.toList());
    if (validKeys.size() < keys.size()) {
      LOG.warn("Ignoring the {} {} of cluster {}: they are not capacity keys of the cluster {}.",
          setting, keys.stream().filter(key -> !capacityKeys.contains(key))
              .collect(Collectors.toList()), _clusterName, capacityKeys);
    }
    return validKeys.isEmpty() ? null : validKeys;
  }

  /**
   * Get the steepness (sigmoid alpha) of the top state usage evenness score, if configured.
   *
   * @return the configured steepness, or -1 if not set (the default steepness applies)
   */
  public double getTopStateScoringAlpha() {
    return _topStateScoringAlpha;
  }

  /**
   * @return true if the WAGED algorithm should isolate a rebalance failure to the failing
   *         instance-group-tag group and every group connected to it through shared nodes,
   *         rebalancing the rest of the cluster. Default false.
   */
  public boolean isInstanceTagIsolationEnabled() {
    return _instanceTagIsolationEnabled;
  }

  public boolean isBestEffortPlacementEnabled() {
    return _bestEffortPlacementEnabled;
  }

  void setEnabledLiveLogicalIds(Set<String> enabledLiveLogicalIds) {
    _enabledLiveLogicalIds = enabledLiveLogicalIds;
  }

  public boolean isEnabledLiveLogicalId(String id) {
    return _enabledLiveLogicalIds == null || _enabledLiveLogicalIds.contains(id);
  }

  void setLiveDataByInstance(Map<String, Map<String, Set<String>>> liveDataByInstance,
      boolean respectCurrentSlots) {
    _liveDataByInstance = liveDataByInstance;
    _baselineWithCurrentState = !respectCurrentSlots;
    if (respectCurrentSlots) {
      _reservedHomes = new HashMap<>();
      getBestPossibleAssignment().forEach((resource, plan) -> {
        for (List<String> homes : plan.getRecord().getListFields().values()) {
          for (String id : homes) {
            _reservedHomes.computeIfAbsent(id, key -> new HashSet<>()).add(resource);
          }
        }
      });
    }
  }

  /**
   * @return true if the node's instance, by name and not by logical ID, holds the replica's
   *         partition or is already bootstrapping it. Always false outside best-effort mode.
   */
  public boolean holdsLiveData(AssignableNode node, AssignableReplica replica) {
    return _liveDataByInstance.getOrDefault(node.getInstanceName(), Collections.emptyMap())
        .getOrDefault(replica.getResourceName(), Collections.emptySet())
        .contains(replica.getPartitionName());
  }

  public boolean hasCommitment(AssignableNode node) {
    return _liveDataByInstance.containsKey(node.getInstanceName());
  }

  public void reserveTemporarySlots(Map<String, Set<String>> slots) {
    slots.forEach((id, resources) ->
        _reservedHomes.computeIfAbsent(id, key -> new HashSet<>()).addAll(resources));
  }

  // On a single-slot host, a plan for a different partition cannot be dispatched
  // until the old copy is gone. Two such plans can wait on each other forever.
  public boolean slotHeldByOtherPartition(AssignableNode node, AssignableReplica replica) {
    boolean singleSlot = node.getMaxPartition() == 1;
    if (_reservedHomes == null
        || (!singleSlot && replica.getResourceMaxPartitionsPerInstance() != 1)) {
      return false;
    }
    String resource = replica.getResourceName();
    // A delayed host can retain its own slot, not take a new one while offline.
    if (!isEnabledLiveLogicalId(node.getLogicalId())) {
      return !getBestPossibleAssignmentStateMap(resource, replica.getPartitionName())
          .containsKey(node.getLogicalId());
    }
    Map<String, Set<String>> occupied = _liveDataByInstance.get(node.getInstanceName());
    if (occupied != null) {
      return (singleSlot || occupied.containsKey(resource)) && !holdsLiveData(node, replica);
    }
    Set<String> homes = _reservedHomes.get(node.getLogicalId());
    return homes != null && (singleSlot || homes.contains(resource))
        && !isRecoveryHome(resource, replica.getPartitionName(), node.getLogicalId());
  }

  public boolean isRecoveryHome(String resource, String partition, String id) {
    ResourceAssignment plan = getBestPossibleAssignment().get(resource);
    return plan != null && plan.getRecord().getListFields()
        .getOrDefault(partition, Collections.emptyList()).contains(id);
  }

  public boolean canRelocate(AssignableNode node, AssignableReplica replica) {
    String resource = replica.getResourceName();
    String partition = replica.getPartitionName();
    String id = node.getLogicalId();
    // Only a current-state snapshot can disprove an old baseline preference.
    return !holdsLiveData(node, replica) && !isRecoveryHome(resource, partition, id)
        && ((_baselineWithCurrentState && isEnabledLiveLogicalId(id))
            || !getBestPossibleAssignmentStateMap(resource, partition).containsKey(id));
  }

  /**
   * Resource tags for the full model, including resources whose replicas are already allocated.
   * Kept only while instance tag isolation is enabled, and empty otherwise.
   */
  public Map<String, String> getResourceInstanceGroupTags() {
    return Collections.unmodifiableMap(_resourceInstanceGroupTags);
  }

  /**
   * Every replica the cluster wide totals are summed over, including ones on nodes outside the
   * model. Empty unless instance tag isolation is on and a capacity key is short.
   */
  public Set<AssignableReplica> getManagedReplicas() {
    return _managedReplicas;
  }

  /**
   * Resets the scoring estimations to what the constructor computes for a cluster made of the
   * given replica and node totals alone. Instance tag isolation calls it before anything is placed,
   * once it skips the groups behind a capacity deficit, so they do not change how the rest is
   * scored.
   */
  public void scopeEstimates(Map<String, Long> usage, Map<String, Long> topStateUsage,
      Map<String, Long> capacity, Map<String, Integer> replicasByResource, int topStateReplicas,
      int nodes) {
    int replicas = 0;
    for (Map.Entry<String, Integer> entry : replicasByResource.entrySet()) {
      replicas += entry.getValue();
      _estimatedMaxPartitionByResource.put(entry.getKey(),
          Math.max(1, estimateAvgReplicaCount(entry.getValue(), nodes)));
    }
    if (!capacity.isEmpty()) {
      _estimatedMaxUtilization = estimateMaxUtilization(capacity, usage, _preferredScoringKeys);
      _estimatedTopStateMaxUtilization = estimateMaxUtilization(capacity, topStateUsage,
          _topStateScoringKeys != null ? _topStateScoringKeys : _preferredScoringKeys);
    }
    _estimatedMaxPartitionCount = estimateAvgReplicaCount(replicas, nodes);
    _estimatedMaxTopStateCount = estimateAvgReplicaCount(topStateReplicas, nodes);
  }

  public Map<String, ResourceAssignment> getBaselineAssignment() {
    return _baselineAssignment == null || _baselineAssignment.isEmpty() ? Collections.emptyMap() : _baselineAssignment;
  }

  public Map<String, ResourceAssignment> getBestPossibleAssignment() {
    return _bestPossibleAssignment == null || _bestPossibleAssignment.isEmpty() ? Collections.emptyMap()
        : _bestPossibleAssignment;
  }

  /**
   * Returns the (instanceName -> state) map for the given partition from the baseline assignment.
   * The result is memoized for the lifetime of this {@link ClusterContext} because the baseline
   * assignment does not change during a rebalance run. This lets partition-movement soft
   * constraints avoid recomputing the same lookup once per candidate node.
   * @return an unmodifiable instance-to-state map, or {@link Collections#emptyMap()} if the resource
   *         or partition is absent from the baseline assignment.
   */
  public Map<String, String> getBaselineAssignmentStateMap(String resourceName,
      String partitionName) {
    return getCachedAssignmentStateMap(_baselineAssignmentStateMapCache, getBaselineAssignment(),
        resourceName, partitionName);
  }

  /**
   * Returns the (instanceName -> state) map for the given partition from the best possible
   * assignment. The result is memoized for the lifetime of this {@link ClusterContext} because the
   * best possible assignment does not change during a rebalance run. This lets partition-movement
   * soft constraints avoid recomputing the same lookup once per candidate node.
   * @return an unmodifiable instance-to-state map, or {@link Collections#emptyMap()} if the resource
   *         or partition is absent from the best possible assignment.
   */
  public Map<String, String> getBestPossibleAssignmentStateMap(String resourceName,
      String partitionName) {
    return getCachedAssignmentStateMap(_bestPossibleAssignmentStateMapCache,
        getBestPossibleAssignment(), resourceName, partitionName);
  }

  private static Map<String, String> getCachedAssignmentStateMap(
      Map<String, Map<String, Map<String, String>>> cache,
      Map<String, ResourceAssignment> assignment, String resourceName, String partitionName) {
    ResourceAssignment resourceAssignment = assignment.get(resourceName);
    if (resourceAssignment == null) {
      return Collections.emptyMap();
    }
    return Collections.unmodifiableMap(
        cache.computeIfAbsent(resourceName, key -> new ConcurrentHashMap<>())
            .computeIfAbsent(partitionName,
                key -> resourceAssignment.getReplicaMap(new Partition(key))));
  }

  public Map<String, Map<String, Set<String>>> getAssignmentForFaultZoneMap() {
    return _assignmentForFaultZoneMap;
  }

  public int getEstimatedMaxPartitionCount() {
    return _estimatedMaxPartitionCount;
  }

  public int getEstimatedMaxPartitionByResource(String resourceName) {
    // Best effort may trim a resource's replicas to none, so a lookup must never throw there.
    return _bestEffortPlacementEnabled
        ? _estimatedMaxPartitionByResource.getOrDefault(resourceName, 1)
        : _estimatedMaxPartitionByResource.get(resourceName);
  }

  public int getEstimatedMaxTopStateCount() {
    return _estimatedMaxTopStateCount;
  }

  public float getEstimatedMaxUtilization() {
    return _estimatedMaxUtilization;
  }

  public float getEstimatedTopStateMaxUtilization() {
    return _estimatedTopStateMaxUtilization;
  }

  public Map<String, Long> getEstimateUtilizationMap() {
    return _estimateUtilizationMap;
  }

  public Map<String, Long> getClusterCapacityMap() {
    return _clusterCapacityMap;
  }

  public String getClusterName() {
    return _clusterName;
  }

  public Set<String> getPartitionsForResourceAndFaultZone(String resourceName, String faultZoneId) {
    return _assignmentForFaultZoneMap.getOrDefault(faultZoneId, Collections.emptyMap())
        .getOrDefault(resourceName, Collections.emptySet());
  }

  void addPartitionToFaultZone(String faultZoneId, String resourceName, String partition) {
    if (!_assignmentForFaultZoneMap.computeIfAbsent(faultZoneId, k -> new HashMap<>())
        .computeIfAbsent(resourceName, k -> new HashSet<>())
        .add(partition)) {
      throw new HelixException(
          String.format("Resource %s already has a replica from partition %s in fault zone %s", resourceName, partition,
              faultZoneId));
    }
  }

  boolean removePartitionFromFaultZone(String faultZoneId, String resourceName, String partition) {
    return _assignmentForFaultZoneMap.getOrDefault(faultZoneId, Collections.emptyMap())
        .getOrDefault(resourceName, Collections.emptySet())
        .remove(partition);
  }

  void setAssignmentForFaultZoneMap(Map<String, Map<String, Set<String>>> assignmentForFaultZoneMap) {
    _assignmentForFaultZoneMap = assignmentForFaultZoneMap;
  }

  private static int estimateAvgReplicaCount(int replicaCount, int instanceCount) {
    // Use the floor to ensure evenness.
    // Note if we calculate estimation based on ceil, we might have some low usage participants.
    // For example, if the evaluation is between 1 and 2. While we use 2, many participants will be
    // allocated with 2 partitions. And the other participants only has 0 partitions. Otherwise,
    // if we use 1, most participant will have 1 partition assigned and several participant has 2
    // partitions. The later scenario is what we want to achieve.
    return (int) Math.floor((float) replicaCount / instanceCount);
  }

  /**
   * Estimates the max utilization number from all capacity categories and their usages.
   * If the list of preferredScoringKeys is specified then max utilization number is computed based op the
   * specified capacity category (keys) in the list only.
   *
   * For example, if totalCapacity is {CPU: 0.6, MEM: 0.7, DISK: 0.9}, totalUsage is {CPU: 0.1, MEM: 0.2, DISK: 0.3},
   * preferredScoringKeys: [ CPU ]. Then this call shall return 0.16. If preferredScoringKeys
   * is not specified, this call returns 0.33 which would be the max utilization for the DISK.
   *
   * @param totalCapacity        Sum total of max capacity of all active nodes managed by a rebalancer
   * @param totalUsage           Sum total of capacity usage of all partition replicas that are managed by the rebalancer
   * @param preferredScoringKeys if provided, the max utilization will be calculated based on
   *                             the supplied keys only, else across all capacity categories.
   * @return The max utilization number from the specified capacity categories.
   */

  private static float estimateMaxUtilization(Map<String, Long> totalCapacity,
                                              Map<String, Long> totalUsage,
                                              List<String> preferredScoringKeys) {
    float estimatedMaxUsage = 0;
    Set<String> capacityKeySet = totalCapacity.keySet();
    if (preferredScoringKeys != null && preferredScoringKeys.size() != 0 && capacityKeySet.contains(preferredScoringKeys.get(0))) {
      capacityKeySet = preferredScoringKeys.stream().collect(Collectors.toSet());
    }
    for (String capacityKey : capacityKeySet) {
      long maxCapacity = totalCapacity.get(capacityKey);
      long usage = totalUsage.getOrDefault(capacityKey, 0L);
      float utilization = (maxCapacity == 0) ? 1 : (float) usage / maxCapacity;
      estimatedMaxUsage = Math.max(estimatedMaxUsage, utilization);
    }

    return estimatedMaxUsage;
  }

  private static Map<String, Long> estimateUtilization(Map<String, Long> totalCapacity,
      Map<String, Long> totalUsage) {
    Map<String, Long> estimateUtilization = new HashMap<>();
    for (String capacityKey : totalCapacity.keySet()) {
      long maxCapacity = totalCapacity.get(capacityKey);
      long usage = totalUsage.getOrDefault(capacityKey, 0L);
      estimateUtilization.put(capacityKey, maxCapacity - usage);
    }

    return Collections.unmodifiableMap(estimateUtilization);
  }

}
