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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.apache.helix.HelixDefinedState;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.controller.rebalancer.util.WagedValidationUtil;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.util.InstanceValidationUtil;

/**
 * Computes the predefined stats for a layout of a cluster. Counts, health and movement cover every
 * simulated resource. Capacity-weighted loads cover WAGED resources, the ones WAGED's capacity model
 * accounts for: weights and capacities are resolved with the same WAGED code the rebalancer uses, and
 * utilization is load divided by the instance's capacity. Everything is measured over serving
 * instances (enabled, live, assignable), including instances with no load.
 */
public final class StatsCollector {
  public static final List<String> DEFAULT_STATS_SUFFIXES = Collections.unmodifiableList(
      java.util.Arrays.asList("skew.top", "skew.all", "maxUtil.top", "maxUtil.all"));

  private final ClusterState _state;
  private final ClusterConfig _clusterConfig;
  private final List<String> _keys;
  private final String _focusKey;
  private final Map<String, IdealState> _idealStates;
  private final Map<String, IdealState> _wagedIdealStates;
  private final Map<String, ResourceConfig> _resourceConfigs;
  private final Map<String, StateModelDefinition> _models;
  private final Map<String, Map<String, Map<String, Integer>>> _weights = new HashMap<>();
  private final Map<String, Set<String>> _inactiveStates = new HashMap<>();

  public StatsCollector(ClusterState state, String focusKey) {
    _state = state;
    _clusterConfig = state.getClusterConfig();
    _keys = _clusterConfig.getInstanceCapacityKeys() == null ? new ArrayList<>()
        : new ArrayList<>(_clusterConfig.getInstanceCapacityKeys());
    _focusKey = focusKey != null && _keys.contains(focusKey) ? focusKey
        : (_keys.isEmpty() ? null : _keys.get(0));
    _idealStates = state.getSimulatedIdealStates();
    _wagedIdealStates = state.getWagedIdealStates();
    _resourceConfigs = state.getResourceConfigs();
    _models = state.getStateModelDefs();
  }

  public List<String> keys() {
    return _keys;
  }

  public String focusKey() {
    return _focusKey;
  }

  /** @return partition weights of a WAGED resource, resolved per partition as WAGED does */
  private Map<String, Map<String, Integer>> weights(String resource) {
    return _weights.computeIfAbsent(resource, r -> {
      IdealState idealState = _wagedIdealStates.get(r);
      if (idealState == null) {
        return Collections.emptyMap();
      }
      ResourceConfig resourceConfig = _resourceConfigs.get(r);
      Map<String, Map<String, Integer>> capacityMap;
      try {
        capacityMap = resourceConfig == null ? new HashMap<>() : resourceConfig.getPartitionCapacityMap();
      } catch (IOException e) {
        throw new IllegalArgumentException("Invalid partition weights of " + r, e);
      }
      Map<String, Map<String, Integer>> result = new HashMap<>();
      for (String partition : idealState.getPartitionSet()) {
        Map<String, Integer> weight = WagedValidationUtil.validateAndGetPartitionCapacity(partition,
            resourceConfig, capacityMap, _clusterConfig);
        weight.keySet().retainAll(_keys);
        result.put(partition, weight);
      }
      return result;
    });
  }

  private Map<String, Integer> weight(String resource, String partition) {
    Map<String, Integer> weight = weights(resource).get(partition);
    return weight == null ? Collections.emptyMap() : weight;
  }

  /** @return true if a replica in this state holds data and serves requests */
  private boolean hosting(StateModelDefinition model, String state) {
    if (state == null || "DROPPED".equals(state) || "ERROR".equals(state)) {
      return false;
    }
    return model == null || !state.equals(model.getInitialState());
  }

  /** @return the highest-priority state that serves: Helix's top state, unless a model lists DROPPED or ERROR first */
  private String topState(String resource) {
    IdealState idealState = _idealStates.get(resource);
    StateModelDefinition model = idealState == null ? null : _models.get(idealState.getStateModelDefRef());
    if (model == null) {
      return null;
    }
    for (String state : model.getStatesPriorityList()) {
      if (!HelixDefinedState.DROPPED.name().equals(state) && !HelixDefinedState.ERROR.name().equals(state)) {
        return state;
      }
    }
    return null;
  }

  /**
   * @return the states that do not count as active replicas of the resource: those outside its
   *         ACTIVE_STATES_FOR_MIN_ACTIVE_REPLICA_CHECK when set, else DROPPED, ERROR and the initial state
   */
  private Set<String> inactiveStates(String resource, StateModelDefinition model) {
    return _inactiveStates.computeIfAbsent(resource,
        r -> InstanceValidationUtil.getUnhealthyStates(_resourceConfigs.get(r), model));
  }

  /** Per-instance loads for the layout. */
  public Map<String, NodeStats> nodes(Map<String, Map<String, Map<String, String>>> layout) {
    Map<String, NodeStats> nodes = new TreeMap<>();
    Set<String> live = _state.getLiveInstances().keySet();
    String faultZoneType = _clusterConfig.getFaultZoneType();
    for (InstanceConfig config : _state.getInstanceConfigs().values()) {
      NodeStats node = new NodeStats();
      node.instance = config.getInstanceName();
      node.enabled = config.getInstanceEnabled();
      node.live = live.contains(node.instance);
      node.assignable = config.isAssignable();
      node.serving = node.enabled && node.live && node.assignable;
      // getInstanceEnabled() is true for ENABLE only; an EVACUATE instance still serves its replicas.
      InstanceConstants.InstanceOperation operation = config.getInstanceOperation().getOperation();
      node.routable = node.live && operation != InstanceConstants.InstanceOperation.DISABLE
          && !InstanceConstants.UNROUTABLE_INSTANCE_OPERATIONS.contains(operation);
      Map<String, String> domain = config.getDomainAsMap();
      node.zone = faultZoneType != null && domain.containsKey(faultZoneType) ? domain.get(faultZoneType)
          : config.getRecord().getSimpleField("ZONE_ID");
      try {
        Map<String, Integer> capacity =
            WagedValidationUtil.validateAndGetInstanceCapacity(_clusterConfig, config);
        capacity.keySet().retainAll(_keys);
        node.capacity.putAll(capacity);
      } catch (RuntimeException e) {
        // Leave capacity empty; such an instance cannot take WAGED replicas.
      }
      for (String key : _keys) {
        node.topLoad.put(key, 0L);
        node.allLoad.put(key, 0L);
      }
      nodes.put(node.instance, node);
    }
    if (layout == null) {
      return nodes;
    }
    layout.forEach((resource, partitions) -> {
      if (!_idealStates.containsKey(resource)) {
        return;
      }
      StateModelDefinition model = _models.get(_idealStates.get(resource).getStateModelDefRef());
      String top = topState(resource);
      partitions.forEach((partition, replicas) -> {
        Map<String, Integer> weight = weight(resource, partition);
        replicas.forEach((instance, state) -> {
          NodeStats node = nodes.get(instance);
          if (node == null || !hosting(model, state)) {
            return;
          }
          node.replicaCount++;
          boolean isTop = state.equals(top);
          if (isTop) {
            node.topCount++;
          }
          weight.forEach((key, value) -> {
            node.allLoad.merge(key, (long) value, Long::sum);
            if (isTop) {
              node.topLoad.merge(key, (long) value, Long::sum);
            }
          });
          if (isTop && _focusKey != null && _wagedIdealStates.containsKey(resource)) {
            node.topByResource.merge(resource, (long) weight.getOrDefault(_focusKey, 0), Long::sum);
          }
        });
      });
    });
    return nodes;
  }

  /**
   * @param layout the layout to measure
   * @param previous the layout of the previous round, for movement stats; may be null
   * @param baseline the WAGED baseline, for drift; may be null
   * @return stat name to value (Number or String); undefined values are omitted
   */
  public Map<String, Object> stats(Map<String, Map<String, Map<String, String>>> layout,
      Map<String, Map<String, Map<String, String>>> previous,
      Map<String, Map<String, Map<String, String>>> baseline, Map<String, NodeStats> nodes) {
    Map<String, Object> stats = new LinkedHashMap<>();
    List<NodeStats> serving = new ArrayList<>();
    for (NodeStats node : nodes.values()) {
      if (node.serving) {
        serving.add(node);
      }
    }
    stats.put("nodes.serving", serving.size());
    stats.put("nodes.total", nodes.size());
    Map<String, Double> topUtilByKey = new LinkedHashMap<>();
    for (String key : _keys) {
      putSkew(stats, "top", key, serving, true);
      putSkew(stats, "all", key, serving, false);
      long capacity = serving.stream().mapToLong(n -> n.capacity.getOrDefault(key, 0)).sum();
      long top = serving.stream().mapToLong(n -> n.topLoad.getOrDefault(key, 0L)).sum();
      long all = serving.stream().mapToLong(n -> n.allLoad.getOrDefault(key, 0L)).sum();
      stats.put("capacity." + key, capacity);
      stats.put("load.top." + key, top);
      stats.put("load.all." + key, all);
      stats.put("required.all." + key, required(key));
      if (capacity > 0) {
        double topUtil = 100.0 * top / capacity;
        topUtilByKey.put(key, topUtil);
        stats.put("util.top." + key, round(topUtil));
        stats.put("util.all." + key, round(100.0 * all / capacity));
        stats.put("util.required." + key, round(100.0 * required(key) / capacity));
      }
    }
    Double focusUtil = _focusKey == null ? null : topUtilByKey.get(_focusKey);
    for (String key : _keys) {
      if (focusUtil != null && focusUtil > 0 && topUtilByKey.containsKey(key)) {
        stats.put("exposure." + key, round(topUtilByKey.get(key) / focusUtil));
      }
    }
    putCountSkew(stats, "skew.topCount", serving, true);
    putCountSkew(stats, "skew.replicaCount", serving, false);
    putYardstick(stats, serving, topUtilByKey);
    if (_focusKey != null) {
      Double floor = Floor.topStateFloor(layout, serving, this, _focusKey);
      if (floor != null) {
        stats.put("floor.top." + _focusKey, round(floor));
      }
      NodeStats peak = null;
      for (NodeStats node : serving) {
        if (peak == null || node.topUtil(_focusKey) > peak.topUtil(_focusKey)) {
          peak = node;
        }
      }
      if (peak != null) {
        stats.put("peak.top." + _focusKey, peak.instance);
      }
    }
    putHealth(stats, layout, nodes);
    if (previous != null) {
      putMoves(stats, previous, layout);
    }
    if (baseline != null && !baseline.isEmpty()) {
      stats.put("drift.baseline", round(drift(layout, baseline)));
    }
    return stats;
  }

  /**
   * @return the capacity the WAGED replicas require on the key, per instance group tag of their
   *         resources ("" for resources without a tag)
   */
  public Map<String, Long> requiredByTag(String key) {
    Map<String, Long> result = new TreeMap<>();
    int liveCount = _state.getLiveInstances().size();
    for (Map.Entry<String, IdealState> entry : _wagedIdealStates.entrySet()) {
      String tag = entry.getValue().getInstanceGroupTag() == null ? "" : entry.getValue().getInstanceGroupTag();
      int replicas = entry.getValue().getReplicaCount(liveCount);
      for (Map<String, Integer> weight : weights(entry.getKey()).values()) {
        result.merge(tag, (long) weight.getOrDefault(key, 0) * replicas, Long::sum);
      }
    }
    return result;
  }

  private long required(String key) {
    long total = 0;
    int liveCount = _state.getLiveInstances().size();
    for (Map.Entry<String, IdealState> entry : _wagedIdealStates.entrySet()) {
      int replicas = entry.getValue().getReplicaCount(liveCount);
      for (Map<String, Integer> weight : weights(entry.getKey()).values()) {
        total += (long) weight.getOrDefault(key, 0) * replicas;
      }
    }
    return total;
  }

  private void putSkew(Map<String, Object> stats, String scope, String key, List<NodeStats> serving,
      boolean top) {
    if (serving.isEmpty()) {
      return;
    }
    double sum = 0;
    double max = 0;
    double sumSq = 0;
    for (NodeStats node : serving) {
      double util = top ? node.topUtil(key) : node.allUtil(key);
      sum += util;
      sumSq += util * util;
      max = Math.max(max, util);
    }
    double mean = sum / serving.size();
    if (mean > 0) {
      stats.put("skew." + scope + "." + key, round(max / mean));
      double variance = Math.max(0, sumSq / serving.size() - mean * mean);
      stats.put("cv." + scope + "." + key, round(Math.sqrt(variance) / mean));
    }
    stats.put("maxUtil." + scope + "." + key, round(100 * max));
  }

  private static void putCountSkew(Map<String, Object> stats, String name, List<NodeStats> serving,
      boolean top) {
    if (serving.isEmpty()) {
      return;
    }
    double sum = 0;
    int max = 0;
    for (NodeStats node : serving) {
      int count = top ? node.topCount : node.replicaCount;
      sum += count;
      max = Math.max(max, count);
    }
    if (sum > 0) {
      stats.put(name, round(max / (sum / serving.size())));
    }
  }

  /**
   * The TopState constraint reads, per instance, the highest top-state utilization over the scoring
   * keys, against the cluster's highest top-state utilization. Counts instances below the mean on
   * the focus key that this reading puts at or above target.
   */
  private void putYardstick(Map<String, Object> stats, List<NodeStats> serving,
      Map<String, Double> topUtilByKey) {
    // As WAGED's top-state constraint: its own scoring keys when set, else the preferred scoring keys,
    // used only when the first is a capacity key.
    List<String> scoringKeys = new ArrayList<>(_keys);
    List<String> preferred = _clusterConfig.getTopStateScoringKeys();
    if (preferred == null || preferred.isEmpty()) {
      preferred = _clusterConfig.getPreferredScoringKeys();
    }
    if (preferred != null && !preferred.isEmpty() && _keys.contains(preferred.get(0))) {
      scoringKeys = new ArrayList<>(preferred);
    }
    String targetKey = null;
    double target = 0;
    for (String key : scoringKeys) {
      Double util = topUtilByKey.get(key);
      if (util != null && util > target) {
        target = util;
        targetKey = key;
      }
    }
    if (targetKey == null || _focusKey == null || serving.isEmpty()) {
      return;
    }
    stats.put("yardstick.targetKey", targetKey);
    double meanFocus = serving.stream().mapToDouble(n -> n.topUtil(_focusKey)).average().orElse(0);
    int cold = 0;
    int misrated = 0;
    for (NodeStats node : serving) {
      if (node.topUtil(_focusKey) >= meanFocus) {
        continue;
      }
      cold++;
      double reading = 0;
      for (String key : scoringKeys) {
        reading = Math.max(reading, node.topUtil(key));
      }
      if (reading * 100 / target >= 1.0) {
        misrated++;
      }
    }
    stats.put("yardstick.misrated", misrated);
    if (cold > 0) {
      stats.put("yardstick.misratedShare", round(misrated / (double) cold));
    }
  }

  private void putHealth(Map<String, Object> stats, Map<String, Map<String, Map<String, String>>> layout,
      Map<String, NodeStats> nodes) {
    int overCapacity = 0;
    for (NodeStats node : nodes.values()) {
      for (String key : _keys) {
        Integer cap = node.capacity.get(key);
        if (cap != null && node.allLoad.getOrDefault(key, 0L) > cap) {
          overCapacity++;
          break;
        }
      }
    }
    stats.put("violations.capacity", overCapacity);
    Map<String, java.util.Set<String>> problems = healthProblems(layout, nodes);
    stats.put("missingTopState", problems.get("missingTopState").size());
    stats.put("underReplicated", problems.get("underReplicated").size());
  }

  /** @return serving instances carrying the resource's instance group tag if it has one */
  private int servingInstances(IdealState idealState, Map<String, NodeStats> nodes) {
    String tag = idealState.getInstanceGroupTag();
    int count = 0;
    for (NodeStats node : nodes.values()) {
      InstanceConfig config = _state.getInstanceConfig(node.instance);
      if (node.serving && (tag == null || (config != null && config.containsTag(tag)))) {
        count++;
      }
    }
    return count;
  }

  /** @return instances in the cluster, live or not, carrying the resource's instance group tag if it has one */
  private int hostingInstances(IdealState idealState, Map<String, Integer> byTag) {
    String tag = idealState.getInstanceGroupTag();
    return byTag.computeIfAbsent(tag == null ? "" : tag, t -> (int) _state.getInstanceConfigs().values().stream()
        .filter(config -> tag == null || config.containsTag(tag)).count());
  }

  /**
   * @return for "missingTopState" and "underReplicated", the partitions ("resource/partition") with that
   *         problem: no top-state replica, or fewer hosting replicas than wanted, on routable instances
   */
  public Map<String, java.util.Set<String>> healthProblems(Map<String, Map<String, Map<String, String>>> layout,
      Map<String, NodeStats> nodes) {
    java.util.Set<String> missingTop = new java.util.TreeSet<>();
    java.util.Set<String> underReplicated = new java.util.TreeSet<>();
    int liveCount = _state.getLiveInstances().size();
    Map<String, Integer> byTag = new HashMap<>();
    for (Map.Entry<String, IdealState> entry : _idealStates.entrySet()) {
      if (!entry.getValue().isEnabled()) {
        // The controller keeps a disabled resource's replicas in the initial state on purpose.
        continue;
      }
      String resource = entry.getKey();
      StateModelDefinition model = _models.get(entry.getValue().getStateModelDefRef());
      String top = topState(resource);
      Set<String> inactive = inactiveStates(resource, model);
      // As many active replicas as configured (ANY_LIVEINSTANCE: one per serving instance with the resource's
      // tag), but no more than the instances that could hold the resource, live or not, so replicas lost
      // with dead or disabled instances still count as missing; and at least one: a partition no instance
      // can hold is under-replicated, as it is missing its top state.
      IdealState idealState = entry.getValue();
      boolean anyLive = IdealState.IdealStateConstants.ANY_LIVEINSTANCE.name().equals(idealState.getReplicas());
      int replicas = anyLive ? servingInstances(idealState, nodes) : idealState.getReplicaCount(liveCount);
      int wanted = !anyLive && replicas <= 0 ? 0
          : Math.max(1, anyLive ? replicas : Math.min(replicas, hostingInstances(idealState, byTag)));
      Map<String, Map<String, String>> partitions =
          layout == null ? Collections.emptyMap() : layout.getOrDefault(resource, Collections.emptyMap());
      for (String partition : entry.getValue().getPartitionSet()) {
        Map<String, String> replicaMap = partitions.getOrDefault(partition, Collections.emptyMap());
        int activeCount = 0;
        boolean hasTop = false;
        for (Map.Entry<String, String> replica : replicaMap.entrySet()) {
          NodeStats node = nodes.get(replica.getKey());
          if (node != null && node.routable && hosting(model, replica.getValue())) {
            hasTop |= replica.getValue().equals(top);
            if (!inactive.contains(replica.getValue())) {
              activeCount++;
            }
          }
        }
        if (!hasTop && top != null) {
          missingTop.add(resource + "/" + partition);
        }
        if (activeCount < wanted) {
          underReplicated.add(resource + "/" + partition);
        }
      }
    }
    Map<String, java.util.Set<String>> problems = new LinkedHashMap<>();
    problems.put("missingTopState", missingTop);
    problems.put("underReplicated", underReplicated);
    return problems;
  }

  private void putMoves(Map<String, Object> stats, Map<String, Map<String, Map<String, String>>> previous,
      Map<String, Map<String, Map<String, String>>> current) {
    long replicasMoved = 0;
    long topMoves = 0;
    long kept = 0;
    long roleSwap = 0;
    long toNonHolder = 0;
    for (Map.Entry<String, Map<String, Map<String, String>>> resource : current.entrySet()) {
      if (!_idealStates.containsKey(resource.getKey())) {
        continue;
      }
      StateModelDefinition model = _models.get(_idealStates.get(resource.getKey()).getStateModelDefRef());
      String top = topState(resource.getKey());
      Map<String, Map<String, String>> before =
          previous.getOrDefault(resource.getKey(), Collections.emptyMap());
      for (Map.Entry<String, Map<String, String>> partition : resource.getValue().entrySet()) {
        Map<String, String> now = partition.getValue();
        Map<String, String> then = before.getOrDefault(partition.getKey(), Collections.emptyMap());
        Set<String> holdersBefore = new HashSet<>();
        Set<String> topBefore = new HashSet<>();
        for (Map.Entry<String, String> replica : then.entrySet()) {
          if (hosting(model, replica.getValue())) {
            holdersBefore.add(replica.getKey());
            if (replica.getValue().equals(top)) {
              topBefore.add(replica.getKey());
            }
          }
        }
        // Sets, not one instance per partition: some state models (OnlineOffline) have several top-state
        // replicas per partition. Each top-state replica now is kept, a role swap, or new to its instance.
        for (Map.Entry<String, String> replica : now.entrySet()) {
          if (!hosting(model, replica.getValue())) {
            continue;
          }
          String instance = replica.getKey();
          if (!holdersBefore.contains(instance)) {
            replicasMoved++;
          }
          if (!replica.getValue().equals(top)) {
            continue;
          }
          if (topBefore.contains(instance)) {
            kept++;
          } else {
            topMoves++;
            if (holdersBefore.contains(instance)) {
              roleSwap++;
            } else {
              toNonHolder++;
            }
          }
        }
      }
    }
    stats.put("moves.replicas", replicasMoved);
    stats.put("moves.topState", topMoves);
    stats.put("moves.kept", kept);
    stats.put("moves.roleSwap", roleSwap);
    stats.put("moves.toNonHolder", toNonHolder);
  }

  private double drift(Map<String, Map<String, Map<String, String>>> layout,
      Map<String, Map<String, Map<String, String>>> baseline) {
    long total = 0;
    long differ = 0;
    for (Map.Entry<String, Map<String, Map<String, String>>> resource : layout.entrySet()) {
      if (!_wagedIdealStates.containsKey(resource.getKey())) {
        continue;
      }
      StateModelDefinition model = _models.get(_idealStates.get(resource.getKey()).getStateModelDefRef());
      Map<String, Map<String, String>> base = baseline.getOrDefault(resource.getKey(), Collections.emptyMap());
      for (Map.Entry<String, Map<String, String>> partition : resource.getValue().entrySet()) {
        Map<String, String> basePartition = base.getOrDefault(partition.getKey(), Collections.emptyMap());
        for (Map.Entry<String, String> replica : partition.getValue().entrySet()) {
          if (!hosting(model, replica.getValue())) {
            continue;
          }
          total++;
          if (!replica.getValue().equals(basePartition.get(replica.getKey()))) {
            differ++;
          }
        }
      }
    }
    return total == 0 ? 0 : differ / (double) total;
  }

  /** @return weights of the top-state replicas the instances host on {@code key}, for the floor */
  List<Long> topWeights(Map<String, Map<String, Map<String, String>>> layout, String key, Set<String> instances) {
    List<Long> result = new ArrayList<>();
    if (layout == null) {
      return result;
    }
    layout.forEach((resource, partitions) -> {
      if (!_wagedIdealStates.containsKey(resource)) {
        return;
      }
      String top = topState(resource);
      partitions.forEach((partition, replicas) -> replicas.forEach((instance, state) -> {
        if (state.equals(top) && instances.contains(instance)) {
          result.add((long) weight(resource, partition).getOrDefault(key, 0));
        }
      }));
    });
    return result;
  }

  static double round(double value) {
    return Math.round(value * 1000) / 1000.0;
  }
}
