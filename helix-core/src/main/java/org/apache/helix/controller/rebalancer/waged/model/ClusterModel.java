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
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.helix.HelixException;

/**
 * This class wraps the required input for the rebalance algorithm.
 */
public class ClusterModel {
  /**
   * The rebalance scope (phase) that produced this cluster model. It lets downstream consumers --
   * e.g. the rebalance algorithm's blocking-snapshot reporter -- attribute a computation to the
   * phase it belongs to, so a reversible metric can be scoped to a single writer instead of being
   * clobbered by a different phase's concurrent computation (baseline and partial run on separate
   * executors).
   */
  public enum RebalanceScopeType {
    // Cover the difference between the current assignment and the Baseline assignment only.
    PARTIAL,
    // Cover all replicas that need relocation based on the cluster changes.
    GLOBAL_BASELINE,
    // Cover only replicas that are assigned to downed instances.
    EMERGENCY,
    // A temporary overwrite for partition replicas on a downed instance still within the delayed
    // window but missing minActiveReplicas.
    DELAYED_REBALANCE_OVERWRITES
  }

  private final ClusterContext _clusterContext;
  // Map to track all the assignable replications. <Resource Name, Set<Replicas>>
  private final Map<String, Set<AssignableReplica>> _assignableReplicaMap;
  // The index to find the replication information with a certain state. <Resource, <Key(resource_partition_state), Replica>>
  // Note that the identical replicas are deduped in the index.
  private final Map<String, Map<String, AssignableReplica>> _assignableReplicaIndex;
  private final Map<String, AssignableNode> _assignableNodeMap;
  private final Set<String> _assignableNodeLogicalIds;
  private final Map<String, Set<String>> _assignableLogicalIdsByInstanceTag;
  private final Map<String, Set<AssignableNode>> _nodesByFaultZone;
  // The rebalance scope that produced this model. Used to route per-run reversible metrics to a
  // single owning phase. Never null.
  private final RebalanceScopeType _rebalanceScopeType;

  /**
   * @param clusterContext         The initialized cluster context.
   * @param assignableReplicas     The replicas to be assigned.
   *                               Note that the replicas in this list shall not be included while initializing the context and assignable nodes.
   * @param assignableNodes        The active instances.
   * @param rebalanceScopeType     The rebalance scope (phase) that produced this model.
   */
  ClusterModel(ClusterContext clusterContext, Set<AssignableReplica> assignableReplicas,
      Set<AssignableNode> assignableNodes, RebalanceScopeType rebalanceScopeType) {
    _clusterContext = clusterContext;
    _rebalanceScopeType = rebalanceScopeType;

    // Save all the to be assigned replication
    _assignableReplicaMap = assignableReplicas.stream()
        .collect(Collectors.groupingBy(AssignableReplica::getResourceName, Collectors.toSet()));

    // Index all the replicas to be assigned. Dedup the replica if two instances have the same resource/partition/state
    _assignableReplicaIndex = assignableReplicas.stream().collect(Collectors
        .groupingBy(AssignableReplica::getResourceName, Collectors
            .toMap(AssignableReplica::toString, replica -> replica,
                (oldValue, newValue) -> oldValue)));

    _assignableNodeMap = assignableNodes.parallelStream()
        .collect(Collectors.toMap(AssignableNode::getInstanceName, node -> node));
    _assignableNodeLogicalIds =
        assignableNodes.parallelStream().map(AssignableNode::getLogicalId)
            .collect(Collectors.toSet());

    // Index all the instances by their instance tags and fault zones
    _assignableLogicalIdsByInstanceTag = new HashMap<>();
    _nodesByFaultZone = new HashMap<>();
    assignableNodes.forEach(node -> {
      node.getInstanceTags().forEach(tag -> {
        _assignableLogicalIdsByInstanceTag.computeIfAbsent(tag, key -> new HashSet<>())
            .add(node.getLogicalId());
      });
      if (node.hasFaultZone()) {
        _nodesByFaultZone.computeIfAbsent(node.getFaultZone(), key -> new HashSet<>()).add(node);
      }
    });
  }

  public ClusterContext getContext() {
    return _clusterContext;
  }

  /**
   * @return the rebalance scope (phase) that produced this cluster model. Never null.
   */
  public RebalanceScopeType getRebalanceScopeType() {
    return _rebalanceScopeType;
  }

  public Map<String, AssignableNode> getAssignableNodes() {
    return _assignableNodeMap;
  }

  public Set<String> getAssignableLogicalIds() {
    return _assignableNodeLogicalIds;
  }

  /**
   * Get the assignable nodes for the given instance tag.
   * If the instance tag is null, return all the assignable nodes.
   *
   * @param instanceTag The instance tag.
   * @return The set of assignable logical IDs.
   */
  public Set<String> getAssignableNodesForInstanceGroupTag(String instanceTag) {
    if (instanceTag == null) {
      return getAssignableLogicalIds();
    }
    return _assignableLogicalIdsByInstanceTag.getOrDefault(instanceTag, getAssignableLogicalIds());
  }

  public Map<String, Set<AssignableReplica>> getAssignableReplicaMap() {
    return _assignableReplicaMap;
  }

  /**
   * Assign the given replica to the specified instance and record the assignment in the cluster model.
   * The cluster usage information will be updated accordingly.
   *
   * @param resourceName
   * @param partitionName
   * @param state
   * @param instanceName
   */
  public void assign(String resourceName, String partitionName, String state, String instanceName) {
    AssignableNode node = locateAssignableNode(instanceName);
    AssignableReplica replica = locateAssignableReplica(resourceName, partitionName, state);

    node.assign(replica);
    _clusterContext.addPartitionToFaultZone(node.getFaultZone(), resourceName, partitionName);
  }

  /**
   * Revert the proposed assignment from the cluster model.
   * The cluster usage information will be updated accordingly.
   *
   * @param resourceName
   * @param partitionName
   * @param state
   * @param instanceName
   */
  public void release(String resourceName, String partitionName, String state,
      String instanceName) {
    AssignableNode node = locateAssignableNode(instanceName);
    AssignableReplica replica = locateAssignableReplica(resourceName, partitionName, state);

    node.release(replica);
    _clusterContext.removePartitionFromFaultZone(node.getFaultZone(), resourceName, partitionName);
  }

  /**
   * Assigns an existing {@link AssignableReplica} reference (e.g. a pre-allocated or previously
   * placed victim replica during speculative single-hop relocation) to {@code node} and updates
   * fault-zone occupancy without looking up the replica in {@code _assignableReplicaMap}.
   */
  public void assign(AssignableNode node, AssignableReplica replica) {
    locateAssignableNode(node.getInstanceName());
    node.assign(replica);
    if (node.hasFaultZone() && !_clusterContext
        .getPartitionsForResourceAndFaultZone(replica.getResourceName(), node.getFaultZone())
        .contains(replica.getPartitionName())) {
      _clusterContext.addPartitionToFaultZone(node.getFaultZone(), replica.getResourceName(),
          replica.getPartitionName());
    }
  }

  /**
   * Releases an existing {@link AssignableReplica} reference from {@code node} (used during
   * speculative single-hop relocation) while preserving the fault zone's partition marker if
   * another node in the same zone still hosts a copy of that partition.
   */
  public void release(AssignableNode node, AssignableReplica replica) {
    locateAssignableNode(node.getInstanceName());
    node.release(replica);
    if (node.hasFaultZone() && !zoneStillHoldsPartition(node.getFaultZone(),
        replica.getResourceName(), replica.getPartitionName())) {
      _clusterContext.removePartitionFromFaultZone(node.getFaultZone(), replica.getResourceName(),
          replica.getPartitionName());
    }
  }

  /**
   * Moves a replica kept on {@code node} back to the replicas to be assigned.
   */
  void requeue(AssignableNode node, AssignableReplica replica) {
    release(node, replica);
    _assignableReplicaMap.computeIfAbsent(replica.getResourceName(), key -> new HashSet<>())
        .add(replica);
    _assignableReplicaIndex.computeIfAbsent(replica.getResourceName(), key -> new HashMap<>())
        .putIfAbsent(replica.toString(), replica);
  }

  private boolean zoneStillHoldsPartition(String zoneName, String resourceName,
      String partitionName) {
    Set<AssignableNode> zoneNodes = _nodesByFaultZone.get(zoneName);
    return zoneNodes != null && zoneNodes.size() > 1 && zoneNodes.stream()
        .anyMatch(peerNode -> peerNode.getAssignedPartitionsByResource(resourceName)
            .contains(partitionName));
  }

  private AssignableNode locateAssignableNode(String instanceName) {
    AssignableNode node = _assignableNodeMap.get(instanceName);
    if (node == null) {
      throw new HelixException("Cannot find the instance: " + instanceName);
    }
    return node;
  }

  private AssignableReplica locateAssignableReplica(String resourceName, String partitionName,
      String state) {
    AssignableReplica sampleReplica =
        _assignableReplicaIndex.getOrDefault(resourceName, Collections.emptyMap())
            .get(AssignableReplica.generateReplicaKey(resourceName, partitionName, state));
    if (sampleReplica == null) {
      throw new HelixException(String
          .format("Cannot find the replication with resource name %s, partition name %s, state %s.",
              resourceName, partitionName, state));
    }
    return sampleReplica;
  }
}
