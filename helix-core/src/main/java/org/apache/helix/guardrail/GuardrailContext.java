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

package org.apache.helix.guardrail;

import java.util.Collection;
import java.util.Collections;
import java.util.List;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.ResourceConfig;

/**
 * Immutable bundle of everything a {@link GuardrailRule} needs to evaluate a proposed mutation.
 * <p>
 * The context is intentionally small: it carries the cluster name, a narrow read-only view of
 * cluster state ({@link ReadOnlyDataAccessor}) for the target cluster, and the target instance name
 * for instance-scoped operations. When rules need the actual object a mutation would write (rather
 * than only current cluster state read through the accessor), that <em>proposed</em> object is
 * supplied here as well; {@code proposedResourceConfig} and {@code proposedIdealState} are the first
 * such fields. New object types (e.g. a proposed instance config) are added the same way, through
 * the {@link Builder}, without breaking existing rules.
 */
public class GuardrailContext {
  private final String clusterName;
  private final ReadOnlyDataAccessor dataAccessor;
  private final String instanceName;
  private final String resourceName;
  private final Collection<String> instanceNames;
  private final ResourceConfig proposedResourceConfig;
  private final IdealState proposedIdealState;
  private final InstanceConstants.InstanceOperation proposedInstanceOperation;
  private final WagedAssignmentProvider wagedAssignmentProvider;
  private final InstanceConfig proposedInstanceConfig;
  private final List<String> proposedRemovedInstanceTags;
  private final ClusterConfig currentClusterConfig;
  private final ClusterConfig proposedClusterConfig;
  private final MinActiveReplicaChecker minActiveReplicaChecker;
  private final boolean wagedEnableForAllResources;
  private final Collection<String> swapInInstanceNames;

  private GuardrailContext(Builder builder) {
    this.clusterName = builder.clusterName;
    this.dataAccessor = builder.dataAccessor;
    this.instanceName = builder.instanceName;
    this.resourceName = builder.resourceName;
    this.instanceNames = builder.instanceNames;
    this.proposedResourceConfig = builder.proposedResourceConfig;
    this.proposedIdealState = builder.proposedIdealState;
    this.proposedInstanceOperation = builder.proposedInstanceOperation;
    this.wagedAssignmentProvider = builder.wagedAssignmentProvider;
    this.proposedInstanceConfig = builder.proposedInstanceConfig;
    this.proposedRemovedInstanceTags = builder.proposedRemovedInstanceTags;
    this.currentClusterConfig = builder.currentClusterConfig;
    this.proposedClusterConfig = builder.proposedClusterConfig;
    this.minActiveReplicaChecker = builder.minActiveReplicaChecker;
    this.wagedEnableForAllResources = builder.wagedEnableForAllResources;
    this.swapInInstanceNames = builder.swapInInstanceNames;
  }

  public String getClusterName() {
    return clusterName;
  }

  public ReadOnlyDataAccessor getDataAccessor() {
    return dataAccessor;
  }

  /** The instance targeted by an instance-scoped mutation, or {@code null} if not applicable. */
  public String getInstanceName() {
    return instanceName;
  }

  /** The resource targeted by a resource-scoped mutation, or {@code null} if not applicable. */
  public String getResourceName() {
    return resourceName;
  }

  /**
   * Every instance a batched mutation targets, judged together; defaults to the single
   * {@link #getInstanceName()}, or empty when there is none. Only rules that read this method
   * support a batch.
   */
  public Collection<String> getInstanceNames() {
    if (instanceNames != null) {
      return instanceNames;
    }
    return instanceName == null ? Collections.emptyList()
        : Collections.singletonList(instanceName);
  }

  /**
   * The resource config a mutation proposes to write, or {@code null} if the operation is not
   * resource-scoped. Rules read the to-be-written weights/settings from here rather than from ZK,
   * since the object does not exist in ZK yet at pre-validation time.
   */
  public ResourceConfig getProposedResourceConfig() {
    return proposedResourceConfig;
  }

  /**
   * The ideal state a mutation proposes to write, or {@code null} if the operation is not
   * resource-scoped. Rules read the resource's structure (e.g. its partition count / names) from
   * here rather than from ZK, since the object does not exist in ZK yet at pre-validation time. Note
   * that a freshly-proposed ideal state has no computed assignment yet: its partition <em>count</em>
   * ({@link IdealState#getNumPartitions()}) is set, but its per-partition preference lists are still
   * empty, so {@link IdealState#getPartitionSet()} may be empty at this point.
   */
  public IdealState getProposedIdealState() {
    return proposedIdealState;
  }

  /**
   * The instance operation a mutation proposes to set on {@link #getInstanceName()}, or {@code null}
   * if the operation is not an instance-operation change. Rules read the to-be-written operation from
   * here (rather than from ZK) since the change has not been applied yet at pre-validation time.
   */
  public InstanceConstants.InstanceOperation getProposedInstanceOperation() {
    return proposedInstanceOperation;
  }

  /**
   * A read-only seam for computing a WAGED what-if assignment, or {@code null} if the endpoint did
   * not supply one. Rules that need to simulate a rebalance (rather than only read current state)
   * call through this so that ZooKeeper-connection plumbing stays in the REST layer and the rule
   * remains a pure, unit-testable function. See {@link WagedAssignmentProvider}.
   */
  public WagedAssignmentProvider getWagedAssignmentProvider() {
    return wagedAssignmentProvider;
  }

  /**
   * The instance config delta a mutation proposes to merge into the target instance, or {@code null}
   * if the operation is not instance-config-scoped. This carries only the fields the caller is
   * changing (e.g. a reduced capacity map); rules combine it with the existing config read through
   * the accessor to reason about the post-merge state that would be written.
   */
  public InstanceConfig getProposedInstanceConfig() {
    return proposedInstanceConfig;
  }

  /**
   * The instance tags a mutation proposes to remove from {@link #getInstanceName()}, or {@code null}
   * if the operation is not a tag removal. Rules read the to-be-removed tags from here (rather than
   * from ZK) since the change has not been applied yet at pre-validation time; a WAGED resource
   * pinned to a removed tag (via {@code INSTANCE_GROUP_TAG}) can only place replicas on instances
   * still carrying that tag.
   */
  public List<String> getProposedRemovedInstanceTags() {
    return proposedRemovedInstanceTags;
  }

  /** The stored snapshot used by a version-checked cluster-config write, or null if absent. */
  public ClusterConfig getCurrentClusterConfig() {
    return currentClusterConfig;
  }

  /** The complete post-update cluster config, not a delta; null for other mutation types. */
  public ClusterConfig getProposedClusterConfig() {
    return proposedClusterConfig;
  }

  /**
   * A read-only seam for evaluating whether an instance can stop serving its partitions without
   * pushing any of them below {@code minActiveReplicas}, or {@code null} if the endpoint did not
   * supply one. Rules call through this so the {@link org.apache.helix.HelixDataAccessor} the
   * underlying check needs stays in the REST layer and the rule remains a pure, unit-testable
   * function. See {@link MinActiveReplicaChecker}.
   */
  public MinActiveReplicaChecker getMinActiveReplicaChecker() {
    return minActiveReplicaChecker;
  }

  /**
   * Whether the mutation proposes to enable WAGED rebalancing for every resource in the cluster (the
   * bulk {@code enableWagedRebalanceForAllResources} command) rather than a single resource. Like the
   * single-resource flip and the resource-add paths this newly subjects resources to the WAGED
   * capacity model, so the capacity-key guard rail must run; but because it targets the whole cluster
   * the resulting verdict names no single resource. {@code false} for every other mutation type.
   */
  public boolean isWagedEnableForAllResources() {
    return wagedEnableForAllResources;
  }

  /**
   * The swap-ins an instance-operation change enables in the same write as its
   * {@link #getInstanceNames()}, so their capacity counts toward placing what those leave behind;
   * empty when there are none.
   */
  public Collection<String> getSwapInInstanceNames() {
    return swapInInstanceNames == null ? Collections.emptyList() : swapInInstanceNames;
  }

  public static Builder newBuilder(String clusterName) {
    return new Builder(clusterName);
  }

  public static final class Builder {
    private final String clusterName;
    private ReadOnlyDataAccessor dataAccessor;
    private String instanceName;
    private String resourceName;
    private Collection<String> instanceNames;
    private ResourceConfig proposedResourceConfig;
    private IdealState proposedIdealState;
    private InstanceConstants.InstanceOperation proposedInstanceOperation;
    private WagedAssignmentProvider wagedAssignmentProvider;
    private InstanceConfig proposedInstanceConfig;
    private List<String> proposedRemovedInstanceTags;
    private ClusterConfig currentClusterConfig;
    private ClusterConfig proposedClusterConfig;
    private MinActiveReplicaChecker minActiveReplicaChecker;
    private boolean wagedEnableForAllResources;
    private Collection<String> swapInInstanceNames;

    private Builder(String clusterName) {
      this.clusterName = clusterName;
    }

    public Builder dataAccessor(HelixDataAccessor dataAccessor) {
      this.dataAccessor = ReadOnlyDataAccessor.of(dataAccessor);
      return this;
    }

    public Builder instanceName(String instanceName) {
      this.instanceName = instanceName;
      return this;
    }

    public Builder resourceName(String resourceName) {
      this.resourceName = resourceName;
      return this;
    }

    public Builder instanceNames(Collection<String> instanceNames) {
      this.instanceNames = instanceNames;
      return this;
    }

    public Builder proposedResourceConfig(ResourceConfig proposedResourceConfig) {
      this.proposedResourceConfig = proposedResourceConfig;
      return this;
    }

    public Builder proposedIdealState(IdealState proposedIdealState) {
      this.proposedIdealState = proposedIdealState;
      return this;
    }

    public Builder proposedInstanceOperation(
        InstanceConstants.InstanceOperation proposedInstanceOperation) {
      this.proposedInstanceOperation = proposedInstanceOperation;
      return this;
    }

    public Builder wagedAssignmentProvider(WagedAssignmentProvider wagedAssignmentProvider) {
      this.wagedAssignmentProvider = wagedAssignmentProvider;
      return this;
    }

    public Builder proposedInstanceConfig(InstanceConfig proposedInstanceConfig) {
      this.proposedInstanceConfig = proposedInstanceConfig;
      return this;
    }

    public Builder proposedRemovedInstanceTags(List<String> proposedRemovedInstanceTags) {
      this.proposedRemovedInstanceTags = proposedRemovedInstanceTags;
      return this;
    }

    public Builder currentClusterConfig(ClusterConfig currentClusterConfig) {
      this.currentClusterConfig = currentClusterConfig;
      return this;
    }

    public Builder proposedClusterConfig(ClusterConfig proposedClusterConfig) {
      this.proposedClusterConfig = proposedClusterConfig;
      return this;
    }

    public Builder minActiveReplicaChecker(MinActiveReplicaChecker minActiveReplicaChecker) {
      this.minActiveReplicaChecker = minActiveReplicaChecker;
      return this;
    }

    public Builder wagedEnableForAllResources(boolean wagedEnableForAllResources) {
      this.wagedEnableForAllResources = wagedEnableForAllResources;
      return this;
    }

    public Builder swapInInstanceNames(Collection<String> swapInInstanceNames) {
      this.swapInInstanceNames = swapInInstanceNames;
      return this;
    }

    public GuardrailContext build() {
      return new GuardrailContext(this);
    }
  }
}
