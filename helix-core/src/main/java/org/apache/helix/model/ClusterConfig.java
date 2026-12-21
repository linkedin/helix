package org.apache.helix.model;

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
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.apache.helix.HelixException;
import org.apache.helix.HelixProperty;
import org.apache.helix.api.config.HelixConfigProperty;
import org.apache.helix.api.config.StateTransitionThrottleConfig;
import org.apache.helix.api.config.StateTransitionTimeoutConfig;
import org.apache.helix.api.config.ViewClusterSourceConfig;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cluster configurations
 */
public class ClusterConfig extends HelixProperty {
  private static final Logger logger = LoggerFactory.getLogger(ClusterConfig.class.getName());

  /**
   * Configurable characteristics of a cluster.
   * NOTE: Do NOT use this field name directly, use its corresponding getter/setter in the
   * ClusterConfig.
   */
  public enum ClusterConfigProperty {
    PERSIST_BEST_POSSIBLE_ASSIGNMENT,
    PERSIST_INTERMEDIATE_ASSIGNMENT,
    TOPOLOGY, // cluster topology definition, for example, "/zone/rack/host/instance"
    FAULT_ZONE_TYPE, // the type in which isolation should be applied on when Helix places the
    // replicas from same partition.
    TOPOLOGY_AWARE_ENABLED, // whether topology aware rebalance is enabled.
    DELAY_REBALANCE_ENABLED, // whether the delayed rebalaning is enabled.
    DELAY_REBALANCE_TIME, // delayed time in ms that the delay time Helix should hold until
    // rebalancing.
    STATE_TRANSITION_THROTTLE_CONFIGS,
    STATE_TRANSITION_CANCELLATION_ENABLED,
    MISS_TOP_STATE_DURATION_THRESHOLD,
    TOP_STATE_HANDOFF_DURATION_THRESHOLD,
    PARTITION_RECOVERY_DURATION_THRESHOLD,
    RESOURCE_PRIORITY_FIELD,
    REBALANCE_TIMER_PERIOD,
    // Time in ms after which a non-empty controller event queue that has not completed a pipeline
    // run is treated as a wedged ("zombie leader") controller by ControllerPipelineStalledGauge.
    CONTROLLER_PIPELINE_STALL_THRESHOLD_MS,
    // How often in ms the leader controller deletes instance subtrees left without an
    // InstanceConfig by a failed dropInstance. 0 or negative turns it off.
    INSTANCE_GARBAGE_COLLECTION_INTERVAL_MS,
    MAX_CONCURRENT_TASK_PER_INSTANCE,

    // The following concerns maintenance mode
    MAX_PARTITIONS_PER_INSTANCE,
    // The following two include offline AND disabled instances
    // TODO: At some point we should rename this to something like MAX_INSTANCES_UNABLE_TO_TAKE_ACCEPT_REPLICAS
    //     to make it clear that it includes both offline and non-assignable instances
    MAX_OFFLINE_INSTANCES_ALLOWED,
    NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT, // For auto-exiting maintenance mode
    // Percentage-based alternatives for maintenance mode thresholds (0-100).
    // When both absolute and percentage are set, the stricter (lower effective count) wins.
    MAX_OFFLINE_INSTANCES_ALLOWED_PERCENTAGE,
    NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT_PERCENTAGE,

    // Instance-operation maintenance budget. Instances carrying a valid
    // INSTANCE_OPERATION_MAINTENANCE_UNTIL_MS marker on their InstanceConfig are excluded
    // from the MAX_OFFLINE_INSTANCES_ALLOWED count while the marker has not expired.
    //
    // The two fields below define the cap on simultaneous markers. They are mutually
    // exclusive: setters reject writing one while the other is already set. -1 means the
    // cap is not configured.
    INSTANCE_OPERATION_MAINTENANCE_BUDGET,
    INSTANCE_OPERATION_MAINTENANCE_BUDGET_PERCENTAGE,
    // Fallback TTL (in millis) applied by the instance-operation maintenance write path
    // when the caller omits expiresAtMillis. When unset (-1), callers must always supply an
    // explicit expiresAtMillis; otherwise the write is rejected.
    DEFAULT_INSTANCE_OPERATION_MAINTENANCE_DURATION_MS,

    TARGET_EXTERNALVIEW_ENABLED,

    // Compute and publish convergence reports off the controller pipeline thread
    CONVERGENCE_MONITORING_ENABLED,
    // Restrict load balance to downward transitions when the number of error partitions exceeds
    // this threshold. Recovery partitions are not counted.
    ERROR_OR_RECOVERY_PARTITION_THRESHOLD_FOR_LOAD_BALANCE,

    // Auto-pause: the controller pauses itself when configured dependency-failure signals breach.
    // OFF (default) | LOG_ONLY | ENFORCE. Trigger and rule definitions are map fields named
    // AUTO_PAUSE_TRIGGER.<name> and AUTO_PAUSE_RULE.<name>.
    AUTO_PAUSE_MODE,

    VIEW_CLUSTER, // Set to "true" to indicate this is a view cluster
    VIEW_CLUSTER_SOURCES, // Map field, key is the name of source cluster, value is
    // ViewClusterSourceConfig JSON string
    VIEW_CLUSTER_REFRESH_PERIOD, // In second
    // Specifies job types and used for quota allocation
    QUOTA_TYPES,

    /**
     * Configurable characteristics of the WAGED rebalancer.
     * TODO: Split the WAGED rebalancer configuration items to the other config file.
     */
    // The required instance capacity keys for resource partition assignment calculation.
    INSTANCE_CAPACITY_KEYS,
    // The default instance capacity if no capacity is configured in the Instance Config node.
    DEFAULT_INSTANCE_CAPACITY_MAP,
    // The default partition weights if no weight is configured in the Resource Config node.
    DEFAULT_PARTITION_WEIGHT_MAP,
    // Opt-in toggle for the helix-rest PartitionWeightCapacityGuardrailRule, which pre-validates an
    // addWagedResource request and rejects a resource whose partition weight exceeds the largest
    // single instance capacity (making it permanently unplaceable). Disabled by default so enabling
    // it is a deliberate per-cluster decision; it can be turned off again with a single ClusterConfig
    // change (no client change or helix-rest redeploy) to back out a false positive.
    PARTITION_WEIGHT_GUARDRAIL_ENABLED,
    // Opt-in toggle for the helix-rest InstanceOperationRebalanceFeasibilityGuardrailRule, which
    // pre-validates a setInstanceOperation request: if moving the target instance out of the WAGED
    // assignable pool (e.g. EVACUATE / UNKNOWN) would leave one or more partitions unable to place
    // all their replicas on the remaining assignable instances, the operation is rejected before it
    // is written to ZooKeeper. Disabled by default so enabling it is a deliberate per-cluster
    // decision; it can be turned off again with a single ClusterConfig change (no client change or
    // helix-rest redeploy) to back out a false positive.
    INSTANCE_OPERATION_REBALANCE_GUARDRAIL_ENABLED,
    // Opt-in toggle for the helix-rest InstanceCapacityHeadroomGuardrailRule, which pre-validates an
    // updateInstanceConfig that lowers an instance's capacity and rejects it when the cluster's total
    // remaining capacity in some dimension would fall below the capacity already committed to WAGED
    // resources (leaving partitions unplaceable). Disabled by default so enabling it is a deliberate
    // per-cluster decision, and it can be turned off again with a single ClusterConfig change (no
    // client change or helix-rest redeploy) to back out a false positive.
    INSTANCE_CAPACITY_HEADROOM_GUARDRAIL_ENABLED,
    // Opt-in toggle for the helix-rest InstanceTagRebalanceFeasibilityGuardrailRule, which pre-validates
    // a removeInstanceTag request: removing a tag that a WAGED resource is pinned to (via
    // INSTANCE_GROUP_TAG) shrinks that resource's assignable pool, so if it would leave partitions
    // unable to place all their replicas the removal is rejected before the ZooKeeper write. Disabled by
    // default so enabling it is a deliberate per-cluster decision; it can be turned off again with a
    // single ClusterConfig change (no client change or helix-rest redeploy) to back out a false positive.
    INSTANCE_TAG_REBALANCE_GUARDRAIL_ENABLED,
    // The preference of the rebalance result.
    // EVENNESS - Evenness of the resource utilization, partition, and top state distribution.
    // LESS_MOVEMENT - the tendency of keeping the current assignment instead of moving the partition for optimal assignment.
    // TOP_STATE_EVENNESS - an additional multiplier for the evenness of the top state usage only.
    REBALANCE_PREFERENCE,
    // Specify if the WAGED rebalancer should asynchronously perform the global rebalance, which is
    // in general slower than the partial rebalance.
    // Note that asynchronous global rebalance calculation will reduce the controller rebalance
    // delay. But it may cause more partition movements. This is because the partial rebalance will
    // be performed with a stale baseline. The rebalance result would be an intermediate one and
    // could be changed again when a new baseline is calculated.
    // For more details, please refer to
    // https://github.com/apache/helix/wiki/Weight-aware-Globally-Evenly-distributed-Rebalancer#rebalance-coordinator
    //
    // Default to be true.
    GLOBAL_REBALANCE_ASYNC_MODE,

    /**
     * Enable instance-tag (a.k.a. "clique") isolation inside the WAGED rebalance algorithm.
     *
     * WAGED is a global rebalancer: it evaluates every replica of every WAGED managed resource in a
     * single pass and aborts the whole pass as soon as one replica cannot be placed. In a cluster
     * that is carved into disjoint cliques (each instance carries one instance tag, and each
     * resource is pinned to exactly one tag through INSTANCE_GROUP_TAG), that means one unplaceable
     * clique freezes the rebalance of every other clique, including the ones that are perfectly
     * healthy.
     *
     * When this is enabled the algorithm still builds one global cluster model and still walks the
     * one globally sorted replica list, so nothing about how a placement is chosen changes. Besides
     * the capacity check described below, the only difference is what happens when a replica cannot
     * be placed: instead of aborting the whole cluster's rebalance, the algorithm releases
     * everything it already placed for that replica's isolation group and for every group
     * connected to it through shared nodes (see below), skips the rest of them, and carries on
     * with the other groups. The isolation group is the resource's instance group tag, so every
     * resource sharing a tag is carried over together: rolling back only the broken resource would
     * free capacity that its healthy siblings would immediately consume, and the emitted result
     * (recalculated siblings plus the carried over broken resource) could overcommit the clique's
     * nodes. Skipped resources keep their previous assignment, or are left out when they have
     * none, so the assignment metadata store never holds a half assigned resource.
     *
     * A group is never isolated alone: it is carried over together with every group it shares a
     * node with, followed transitively, so nothing still being calculated can take the capacity
     * the carried groups free. Disjoint cliques, the case this mode targets, form one such block
     * each, and an instance carrying two clique tags joins those two cliques into one block. An
     * untagged resource can go anywhere, so a calculation that includes it pulls every group it
     * meets into one cluster wide block, and a failure there fails that calculation exactly as the
     * default mode does. The baseline, the emergency rebalance and the delayed rebalance overwrite
     * include a newly added untagged resource from the start, although the last two place none of
     * its replicas. The partial rebalance leaves out a resource the baseline does not hold yet, as
     * the default mode does, so the new resource merges the groups there only once the baseline
     * places it. The mode is therefore never worse than the default one.
     *
     * Isolation only acts once the default mode would already have failed, so as long as nothing
     * has failed the assignment is exactly the same as when this is disabled, for any topology,
     * not only for cleanly partitioned ones. After a baseline fails or skips a group, the next
     * baseline also recalculates the resources it could not settle, which the default mode leaves
     * as they were, so from then on the two modes can differ even in a rebalance in which nothing
     * fails. If such a resource fails again and takes with it a change the default mode would
     * apply, the baseline is recalculated without it, so a retry never blocks that change.
     *
     * The cluster wide capacity check that runs before any placement is tag blind, so one wildly
     * oversubscribed clique can drag it negative while every other clique still fits on its own
     * nodes. When this is enabled that deficit is attributed to the cliques that cannot hold their
     * own replicas on their own nodes, which are then carried over like any other failed group,
     * and the check is re-evaluated on what is left. A genuine cluster wide shortfall still fails
     * the whole rebalance.
     *
     * Default to be false, which gives the all-or-nothing global behavior.
     */
    WAGED_INSTANCE_TAG_ISOLATION_ENABLED,

    // The target size of task thread pools for each participant. If participants specify their
    // individual pool sizes in their InstanceConfig's, this value will NOT be used; if participants
    // don't specify their individual pool sizes, this value will be used for all participants; if
    // none of participants or the cluster define pool sizes,
    // TaskConstants.DEFAULT_TASK_THREAD_POOL_SIZE will be used to create pool sizes.
    GLOBAL_TARGET_TASK_THREAD_POOL_SIZE,

    // The last time when the on-demand rebalance is triggered.
    LAST_ON_DEMAND_REBALANCE_TIMESTAMP,

    // List of Preferred scoring keys used in evenness score computation
    PREFERRED_SCORING_KEYS,
    // How long offline nodes will stay in the cluster before they are automatically purged, in milliseconds
    PARTICIPANT_DEREGISTRATION_TIMEOUT,

    // For a super (grand) cluster: the REPLICAS written for each managed cluster when it is
    // activated into this cluster (1 leader + standbys). Unset uses the default of 3.
    SUPERCLUSTER_REPLICAS,

    // If enabled, all downward transitions from TopState (e.g., MASTER→SLAVE or LEADER→STANDBY)
    // are classified as RECOVERY_REBALANCE instead of LOAD_BALANCE.
    ENABLE_RECOVERY_REBALANCE_FOR_TOPSTATE_DOWNWARD_TRANSITION,

    // Enable availability-aware cross-resource prioritization for state transitions.
    // When enabled, messages are prioritized based on availability impact score across all resources,
    // rather than processing resources in priority order.
    AVAILABILITY_AWARE_PRIORITIZATION_ENABLED,

    // Enable the refactored IntermediateStateCalcStage (V2) which uses a strategy pattern
    // for message ordering and extracted throttle logic. When disabled (default), the original
    // IntermediateStateCalcStage (V1) is used for backward compatibility.
    INTERMEDIATE_STATE_CALC_STAGE_V2_ENABLED,

    // Optional capacity keys on which the WAGED rebalancer scores the evenness of the top state
    // usage. When set, they replace PREFERRED_SCORING_KEYS for that score only; the other usage
    // scores keep PREFERRED_SCORING_KEYS. When not set, the top state usage is scored like the
    // other usage scores.
    TOP_STATE_SCORING_KEYS,

    // Optional steepness (sigmoid alpha) of the WAGED top state usage evenness score. The default
    // (44) spends almost all of the score between 0.93x and 1.07x of the estimated usage, so the
    // instances further above it score about the same; a smaller value keeps them ranked.
    TOP_STATE_SCORING_ALPHA,
  }

  public enum GlobalRebalancePreferenceKey {
    // EVENNESS and LESS_MOVEMENT must be both specified
    EVENNESS,
    LESS_MOVEMENT,
    FORCE_BASELINE_CONVERGE,
    // Optional. An integer multiplier, from 0 to 1000, on the weight of the top state utilization
    // evenness constraint, on top of EVENNESS, so that the top state (e.g. leader) load can be
    // balanced harder than the other evenness goals. The default 1 keeps the configured weight,
    // and 0 turns the constraint off. A higher value moves more top states. The first global
    // rebalance after raising it can hand off many of them at once, and move some replicas, to
    // undo the existing skew; later rebalances, e.g. when an instance leaves or comes back, also
    // move more top states than with the default.
    TOP_STATE_EVENNESS,
  }

  private final static int DEFAULT_MAX_CONCURRENT_TASK_PER_INSTANCE = 40;
  // -1 means unset; the controller uses an effective error-partition threshold of 1.
  private final static int DEFAULT_ERROR_OR_RECOVERY_PARTITION_THRESHOLD_FOR_LOAD_BALANCE = -1;
  private static final String IDEAL_STATE_RULE_PREFIX = "IdealStateRule!";

  public final static String TASK_QUOTA_RATIO_NOT_SET = "-1";

  public static final long OFFLINE_DURATION_FOR_PURGE_NOT_SET = -1L;

  // Default preference for all the aspects should be the same to ensure balanced setup.
  public final static Map<GlobalRebalancePreferenceKey, Integer>
      DEFAULT_GLOBAL_REBALANCE_PREFERENCE =
      ImmutableMap.<GlobalRebalancePreferenceKey, Integer>builder()
          .put(GlobalRebalancePreferenceKey.EVENNESS, 1)
          .put(GlobalRebalancePreferenceKey.LESS_MOVEMENT, 1)
          .put(GlobalRebalancePreferenceKey.FORCE_BASELINE_CONVERGE, 0)
          .put(GlobalRebalancePreferenceKey.TOP_STATE_EVENNESS, 1).build();
  private final static int MAX_REBALANCE_PREFERENCE = 1000;
  private final static int MIN_REBALANCE_PREFERENCE = 0;
  public final static boolean DEFAULT_GLOBAL_REBALANCE_ASYNC_MODE_ENABLED = true;
  public final static boolean DEFAULT_WAGED_INSTANCE_TAG_ISOLATION_ENABLED = false;
  public final static boolean DEFAULT_PARTIAL_REBALANCE_ASYNC_MODE_ENABLED = true;
  private static final int GLOBAL_TARGET_TASK_THREAD_POOL_SIZE_NOT_SET = -1;
  private final static int DEFAULT_VIEW_CLUSTER_REFRESH_PERIOD = 30;
  private final static long DEFAULT_LAST_ON_DEMAND_REBALANCE_TIMESTAMP = -1L;
  private final static long DEFAULT_TOP_STATE_HANDOFF_DURATION_THRESHOLD = 300000L; // 5 minutes
  // Default for CONTROLLER_PIPELINE_STALL_THRESHOLD_MS when unset.
  private final static long DEFAULT_CONTROLLER_PIPELINE_STALL_THRESHOLD_MS = 300000L; // 5 minutes
  private final static long DEFAULT_PARTITION_RECOVERY_DURATION_THRESHOLD = 300000L; // 5 minutes
  public final static long DEFAULT_INSTANCE_GARBAGE_COLLECTION_INTERVAL_MS = 60 * 1000L;

  /**
   * Instantiate for a specific cluster
   * @param cluster the cluster identifier
   */
  public ClusterConfig(String cluster) {
    super(cluster);
  }

  /**
   * Instantiate with a pre-populated record
   * @param record a ZNRecord corresponding to a cluster configuration
   */
  public ClusterConfig(ZNRecord record) {
    super(record);
  }

  public void setViewCluster() {
    _record.setBooleanField(ClusterConfigProperty.VIEW_CLUSTER.name(), true);
  }

  /**
   * Whether this cluster is a ViewCluster
   * @return
   */
  public boolean isViewCluster() {
    return _record
        .getBooleanField(ClusterConfigProperty.VIEW_CLUSTER.name(), false);
  }

  /**
   * Set a list of ViewClusterSourceConfig to ClusterConfig. Current source config will be
   * overwritten
   * @param sourceConfigList
   */
  public void setViewClusterSourceConfigs(List<ViewClusterSourceConfig> sourceConfigList) {
    List<String> sourceConfigs = new ArrayList<>();
    for (ViewClusterSourceConfig config : sourceConfigList) {
      try {
        sourceConfigs.add(config.toJson());
      } catch (IOException e) {
        throw new IllegalArgumentException("Invalid source config. Error: " + e.toString());
      }
    }
    _record.setListField(ClusterConfigProperty.VIEW_CLUSTER_SOURCES.name(), sourceConfigs);
  }

  /**
   * Set task quota type with the ratio of this quota.
   * @param quotaType  String
   * @param quotaRatio int
   */
  public void setTaskQuotaRatio(String quotaType, int quotaRatio) {
    if (_record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()) == null) {
      _record.setMapField(ClusterConfigProperty.QUOTA_TYPES.name(), new HashMap<String, String>());
    }
    _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name())
        .put(quotaType, Integer.toString(quotaRatio));
  }

  /**
   * Set task quota type with the ratio of this quota. Quota ratio must be a String that is
   * parse-able into an int.
   * @param quotaType  String
   * @param quotaRatio String
   */
  public void setTaskQuotaRatio(String quotaType, String quotaRatio) {
    if (_record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()) == null) {
      _record.setMapField(ClusterConfigProperty.QUOTA_TYPES.name(), new HashMap<String, String>());
    }
    _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()).put(quotaType, quotaRatio);
  }

  /**
   * Remove task quota with the given quota type.
   * @param quotaType
   */
  public void removeTaskQuotaRatio(String quotaType) {
    if (_record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()) != null) {
      _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()).remove(quotaType);
    }
  }

  /**
   * Given quota type, return ratio of the quota. If quota type does not exist, return "0"
   * @param quotaType quota type
   * @return ratio of quota type
   */
  public String getTaskQuotaRatio(String quotaType) {
    if (_record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()) == null
        || _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()).get(quotaType) == null) {
      return TASK_QUOTA_RATIO_NOT_SET;
    }

    return _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()).get(quotaType);
  }

  /**
   * Get all task quota and their ratios
   * @return a task quota -> quota ratio mapping
   */
  public Map<String, String> getTaskQuotaRatioMap() {
    return _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name());
  }

  /**
   * Resets all quota-related information in this ClusterConfig.
   */
  public void resetTaskQuotaRatioMap() {
    if (_record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()) != null) {
      _record.getMapField(ClusterConfigProperty.QUOTA_TYPES.name()).clear();
    }
  }

  /**
   * Set view cluster max refresh period
   * @param refreshPeriod refresh period in second
   */
  public void setViewClusterRefreshPeriod(int refreshPeriod) {
    _record.setIntField(ClusterConfigProperty.VIEW_CLUSTER_REFRESH_PERIOD.name(),
        refreshPeriod);
  }

  public List<ViewClusterSourceConfig> getViewClusterSourceConfigs() {
    List<ViewClusterSourceConfig> sourceConfigList = new ArrayList<>();
    for (String configJSON : _record
        .getListField(ClusterConfigProperty.VIEW_CLUSTER_SOURCES.name())) {
      ViewClusterSourceConfig config = ViewClusterSourceConfig.fromJson(configJSON);
      sourceConfigList.add(config);
    }
    return sourceConfigList;
  }

  public int getViewClusterRefershPeriod() {
    return _record.getIntField(ClusterConfigProperty.VIEW_CLUSTER_REFRESH_PERIOD.name(),
        DEFAULT_VIEW_CLUSTER_REFRESH_PERIOD);
  }

  /**
   * Whether to persist best possible assignment in a resource's idealstate.
   * @return
   */
  public Boolean isPersistBestPossibleAssignment() {
    return _record
        .getBooleanField(ClusterConfigProperty.PERSIST_BEST_POSSIBLE_ASSIGNMENT.toString(), false);
  }

  /**
   * Enable/Disable persist best possible assignment in a resource's idealstate.
   * CAUTION: if both {@link #setPersistBestPossibleAssignment(Boolean)} and
   * {@link #setPersistIntermediateAssignment(Boolean)}
   * are set to true, the IntermediateAssignment will be persisted into IdealState's map field.
   * By default, it is DISABLED if not set.
   * @return
   */
  public void setPersistBestPossibleAssignment(Boolean enable) {
    if (enable == null) {
      _record.getSimpleFields()
          .remove(ClusterConfigProperty.PERSIST_BEST_POSSIBLE_ASSIGNMENT.toString());
    } else {
      _record.setBooleanField(ClusterConfigProperty.PERSIST_BEST_POSSIBLE_ASSIGNMENT.toString(),
          enable);
    }
  }

  /**
   * Whether to persist IntermediateAssignment in a resource's idealstate.
   * @return
   */
  public Boolean isPersistIntermediateAssignment() {
    return _record
        .getBooleanField(ClusterConfigProperty.PERSIST_INTERMEDIATE_ASSIGNMENT.toString(), false);
  }

  /**
   * Enable/Disable persist IntermediateAssignment in a resource's idealstate.
   * CAUTION: if both {@link #setPersistBestPossibleAssignment(Boolean)} and
   * {@link #setPersistIntermediateAssignment(Boolean)}
   * are set to true, the IntermediateAssignment will be persisted into IdealState's map field.
   * By default, it is DISABLED if not set.
   * @return
   */
  public void setPersistIntermediateAssignment(Boolean enable) {
    if (enable == null) {
      _record.getSimpleFields()
          .remove(ClusterConfigProperty.PERSIST_INTERMEDIATE_ASSIGNMENT.toString());
    } else {
      _record.setBooleanField(ClusterConfigProperty.PERSIST_INTERMEDIATE_ASSIGNMENT.toString(),
          enable);
    }
  }

  /**
   * Enable/disable topology aware rebalacning. If enabled, both {@link #setTopology(String)} and
   * {@link #setFaultZoneType(String)} should be set.
   * By default, this is DISABLED if not set.
   * @param enabled
   */
  public void setTopologyAwareEnabled(boolean enabled) {
    _record.setBooleanField(ClusterConfigProperty.TOPOLOGY_AWARE_ENABLED.name(), enabled);
  }

  /**
   * Whether topology aware rebalance is enabled for this cluster.
   * By default, it is DISABLED.
   * @return
   */
  public boolean isTopologyAwareEnabled() {
    return _record.getBooleanField(ClusterConfigProperty.TOPOLOGY_AWARE_ENABLED.name(), false);
  }

  /**
   * Set cluster topology, this is used for topology-aware rebalancer.
   * @param topology
   */
  public void setTopology(String topology) {
    _record.setSimpleField(ClusterConfigProperty.TOPOLOGY.name(), topology);
  }

  /**
   * Get cluster topology.
   * @return
   */
  public String getTopology() {
    return _record.getSimpleField(ClusterConfigProperty.TOPOLOGY.name());
  }

  /**
   * Set cluster fault zone type, this should be set combined with {@link #setTopology(String)}.
   * @param faultZoneType
   */
  public void setFaultZoneType(String faultZoneType) {
    _record.setSimpleField(ClusterConfigProperty.FAULT_ZONE_TYPE.name(), faultZoneType);
  }

  /**
   * Get cluster fault zone type.
   * @return
   */
  public String getFaultZoneType() {
    return _record.getSimpleField(ClusterConfigProperty.FAULT_ZONE_TYPE.name());
  }

  /**
   * Set the delayed rebalance time, this applies only when {@link #isDelayRebalaceEnabled()} is
   * true.
   * @param milliseconds
   */
  public void setRebalanceDelayTime(long milliseconds) {
    _record.setLongField(ClusterConfigProperty.DELAY_REBALANCE_TIME.name(), milliseconds);
  }

  public long getRebalanceDelayTime() {
    return _record.getLongField(ClusterConfigProperty.DELAY_REBALANCE_TIME.name(), -1);
  }

  /**
   * Disable/enable delay rebalance.
   * By default, this is ENABLED if not set.
   * @param enabled
   */
  public void setDelayRebalaceEnabled(boolean enabled) {
    _record.setBooleanField(ClusterConfigProperty.DELAY_REBALANCE_ENABLED.name(), enabled);
  }

  /**
   * Whether Delay rebalance is enabled for this cluster.
   * @return
   */
  public boolean isDelayRebalaceEnabled() {
    return _record.getBooleanField(ClusterConfigProperty.DELAY_REBALANCE_ENABLED.name(), true);
  }

  /**
   * Enable/Disable state transition cancellation for the cluster
   * @param enable
   */
  public void stateTransitionCancelEnabled(Boolean enable) {
    if (enable == null) {
      _record.getSimpleFields()
          .remove(ClusterConfigProperty.STATE_TRANSITION_CANCELLATION_ENABLED.name());
    } else {
      _record.setBooleanField(ClusterConfigProperty.STATE_TRANSITION_CANCELLATION_ENABLED.name(),
          enable);
    }
  }

  /**
   * Set the maximum number of partitions that an instance can serve in this cluster.
   * @param maxPartitionsPerInstance the maximum number of partitions supported
   */
  public void setMaxPartitionsPerInstance(int maxPartitionsPerInstance) {
    _record.setIntField(ClusterConfigProperty.MAX_PARTITIONS_PER_INSTANCE.name(),
        maxPartitionsPerInstance);
  }

  /**
   * Get the maximum number of partitions an instance can serve in this cluster.
   * @return the partition capacity of an instance for this resource, or Integer.MAX_VALUE
   */
  public int getMaxPartitionsPerInstance() {
    return _record.getIntField(ClusterConfigProperty.MAX_PARTITIONS_PER_INSTANCE.name(), -1);
  }

  /**
   * Set the max offline instances allowed for the cluster. If number of pff-line or disabled
   * instances
   * in the cluster reach this limit, Helix will pause the cluster.
   * @param maxOfflineInstancesAllowed
   */
  public void setMaxOfflineInstancesAllowed(int maxOfflineInstancesAllowed) {
    _record.setIntField(ClusterConfigProperty.MAX_OFFLINE_INSTANCES_ALLOWED.name(),
        maxOfflineInstancesAllowed);
  }

  /**
   * Get the max offline instances allowed for the cluster.
   * @return
   */
  public int getMaxOfflineInstancesAllowed() {
    return _record.getIntField(ClusterConfigProperty.MAX_OFFLINE_INSTANCES_ALLOWED.name(), -1);
  }

  /**
   * Set the absolute cap on the number of instances that may simultaneously carry an
   * INSTANCE_OPERATION_MAINTENANCE_UNTIL_MS marker. Pass {@code -1} to clear; the field is
   * mutually exclusive with {@link #setInstanceOperationMaintenanceBudgetPercentage(int)}
   * and the setter throws when the other form is already set.
   */
  public void setInstanceOperationMaintenanceBudget(int instanceOperationMaintenanceBudget)
      throws HelixException {
    if (instanceOperationMaintenanceBudget >= 0
        && getInstanceOperationMaintenanceBudgetPercentage() >= 0) {
      throw new HelixException("INSTANCE_OPERATION_MAINTENANCE_BUDGET and "
          + "INSTANCE_OPERATION_MAINTENANCE_BUDGET_PERCENTAGE are mutually exclusive; "
          + "clear the percentage form before setting the absolute form.");
    }
    _record.setIntField(ClusterConfigProperty.INSTANCE_OPERATION_MAINTENANCE_BUDGET.name(),
        instanceOperationMaintenanceBudget);
  }

  /**
   * @return the configured absolute cap on instance-operation maintenance markers, or
   *     {@code -1} when not set.
   */
  public int getInstanceOperationMaintenanceBudget() {
    return _record.getIntField(
        ClusterConfigProperty.INSTANCE_OPERATION_MAINTENANCE_BUDGET.name(), -1);
  }

  /**
   * Set the percentage of cluster instances that may simultaneously carry an
   * INSTANCE_OPERATION_MAINTENANCE_UNTIL_MS marker. Valid range is {@code [0, 100]}; pass
   * {@code -1} to clear. The field is mutually exclusive with
   * {@link #setInstanceOperationMaintenanceBudget(int)} and the setter throws when the
   * other form is already set or the value is outside the valid range.
   */
  public void setInstanceOperationMaintenanceBudgetPercentage(
      int instanceOperationMaintenanceBudgetPercentage) throws HelixException {
    if (instanceOperationMaintenanceBudgetPercentage < -1
        || instanceOperationMaintenanceBudgetPercentage > 100) {
      throw new HelixException(
          "INSTANCE_OPERATION_MAINTENANCE_BUDGET_PERCENTAGE must be in the range [0, 100] "
              + "or -1 to clear, got " + instanceOperationMaintenanceBudgetPercentage);
    }
    if (instanceOperationMaintenanceBudgetPercentage >= 0
        && getInstanceOperationMaintenanceBudget() >= 0) {
      throw new HelixException("INSTANCE_OPERATION_MAINTENANCE_BUDGET_PERCENTAGE and "
          + "INSTANCE_OPERATION_MAINTENANCE_BUDGET are mutually exclusive; clear the "
          + "absolute form before setting the percentage form.");
    }
    _record.setIntField(
        ClusterConfigProperty.INSTANCE_OPERATION_MAINTENANCE_BUDGET_PERCENTAGE.name(),
        instanceOperationMaintenanceBudgetPercentage);
  }

  /**
   * @return the configured percentage cap on instance-operation maintenance markers, or
   *     {@code -1} when not set.
   */
  public int getInstanceOperationMaintenanceBudgetPercentage() {
    return _record.getIntField(
        ClusterConfigProperty.INSTANCE_OPERATION_MAINTENANCE_BUDGET_PERCENTAGE.name(), -1);
  }

  /**
   * Set the fallback duration (millis) applied by the instance-operation maintenance write
   * path when the caller omits expiresAtMillis. Pass {@code -1L} to clear; when cleared,
   * writes that omit expiresAtMillis are rejected.
   */
  public void setDefaultInstanceOperationMaintenanceDurationMs(
      long defaultInstanceOperationMaintenanceDurationMs) {
    _record.setLongField(
        ClusterConfigProperty.DEFAULT_INSTANCE_OPERATION_MAINTENANCE_DURATION_MS.name(),
        defaultInstanceOperationMaintenanceDurationMs);
  }

  /**
   * @return the configured fallback duration in millis, or {@code -1L} when not set.
   */
  public long getDefaultInstanceOperationMaintenanceDurationMs() {
    return _record.getLongField(
        ClusterConfigProperty.DEFAULT_INSTANCE_OPERATION_MAINTENANCE_DURATION_MS.name(), -1L);
  }

  /**
   * Sets the number of offline instances for auto-exit threshold so that MaintenanceRecoveryStage
   * could use this number to determine whether the cluster could auto-exit maintenance mode.
   * Values less than 0 will disable auto-exit.
   * @param maintenanceRecoveryThreshold
   */
  public void setNumOfflineInstancesForAutoExit(int maintenanceRecoveryThreshold)
      throws HelixException {
    int maxOfflineInstancesAllowed = getMaxOfflineInstancesAllowed();
    if (maxOfflineInstancesAllowed >= 0) {
      // MaintenanceRecoveryThreshold must be more strict than maxOfflineInstancesAllowed
      if (maintenanceRecoveryThreshold > maxOfflineInstancesAllowed) {
        throw new HelixException(
            "Maintenance recovery threshold must be less than equal to maximum offline instances allowed!");
      }
    }
    _record.setIntField(ClusterConfigProperty.NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT.name(),
        maintenanceRecoveryThreshold);
  }

  /**
   * Returns number of offline instances for auto-exit threshold. In order for the cluster to
   * auto-exit maintenance mode,
   * the number of offline/disabled instances must be less than or equal to this threshold.
   * -1 indicates that there will be no auto-exit.
   * @return
   */
  public int getNumOfflineInstancesForAutoExit() {
    return _record
        .getIntField(ClusterConfigProperty.NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT.name(), -1);
  }

  /**
   * Set the max offline instances allowed as a percentage (0-100) of total routable instances.
   * When both percentage and absolute thresholds are set, the stricter (lower effective count) wins.
   * -1 disables the percentage-based entry threshold.
   * @param maxOfflineInstancesAllowedPercentage percentage threshold (0-100) or -1 to disable
   */
  public void setMaxOfflineInstancesAllowedPercentage(int maxOfflineInstancesAllowedPercentage) {
    if (maxOfflineInstancesAllowedPercentage < -1 || maxOfflineInstancesAllowedPercentage > 100) {
      throw new HelixException(
          "Max offline instances allowed percentage must be between 0 and 100, or -1 to disable. Got: "
              + maxOfflineInstancesAllowedPercentage);
    }
    int exitPercentage = getNumOfflineInstancesForAutoExitPercentage();
    if (exitPercentage >= 0 && maxOfflineInstancesAllowedPercentage >= 0) {
      if (maxOfflineInstancesAllowedPercentage < exitPercentage) {
        throw new HelixException(
            "Entry percentage threshold must be greater than or equal to exit percentage threshold! "
                + "Entry: " + maxOfflineInstancesAllowedPercentage + ", Exit: " + exitPercentage);
      }
    }
    _record.setIntField(
        ClusterConfigProperty.MAX_OFFLINE_INSTANCES_ALLOWED_PERCENTAGE.name(),
        maxOfflineInstancesAllowedPercentage);
  }

  /**
   * Get the max offline instances allowed percentage for the cluster.
   * @return percentage (0-100) or -1 if not set
   */
  public int getMaxOfflineInstancesAllowedPercentage() {
    return _record.getIntField(
        ClusterConfigProperty.MAX_OFFLINE_INSTANCES_ALLOWED_PERCENTAGE.name(), -1);
  }

  /**
   * Sets the percentage-based offline instances threshold for auto-exit (0-100).
   * The percentage is computed against total routable instances at runtime.
   * When both percentage and absolute exit thresholds are set, the stricter (lower) wins.
   * If a percentage-based entry threshold is also set, exit percentage must be <= entry percentage.
   * -1 disables the percentage-based auto-exit threshold.
   * @param autoExitPercentage percentage threshold (0-100) or -1 to disable
   */
  public void setNumOfflineInstancesForAutoExitPercentage(int autoExitPercentage)
      throws HelixException {
    if (autoExitPercentage < -1 || autoExitPercentage > 100) {
      throw new HelixException(
          "Num offline instances for auto exit percentage must be between 0 and 100, or -1 to disable. Got: "
              + autoExitPercentage);
    }
    int entryPercentage = getMaxOfflineInstancesAllowedPercentage();
    if (entryPercentage >= 0 && autoExitPercentage >= 0) {
      if (autoExitPercentage > entryPercentage) {
        throw new HelixException(
            "Auto-exit percentage threshold must be less than or equal to entry percentage threshold! "
                + "Exit: " + autoExitPercentage + ", Entry: " + entryPercentage);
      }
    }
    _record.setIntField(
        ClusterConfigProperty.NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT_PERCENTAGE.name(),
        autoExitPercentage);
  }

  /**
   * Returns the percentage-based offline instances threshold for auto-exit.
   * @return percentage (0-100) or -1 if not set
   */
  public int getNumOfflineInstancesForAutoExitPercentage() {
    return _record.getIntField(
        ClusterConfigProperty.NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT_PERCENTAGE.name(), -1);
  }

  /**
   * Resolves the effective threshold given an absolute threshold, a percentage threshold,
   * and a total instance count. The stricter (lower non-negative) value wins.
   * <ul>
   *   <li>If both are less than 0 (disabled), returns -1.</li>
   *   <li>If only one is set (>= 0), that value is used (percentage is converted to count).</li>
   *   <li>If both are set, the minimum of the two effective counts is returned.</li>
   * </ul>
   * Percentage conversion uses integer division (truncation toward zero), which is conservative
   * for both entry (triggers sooner) and exit (requires more recovery).
   *
   * @param absoluteThreshold the absolute count threshold (-1 if not set)
   * @param percentageThreshold the percentage threshold (0-100, -1 if not set)
   * @param totalRoutableCount the total routable instance count to compute percentage against
   * @return the effective threshold count, or -1 if neither is set
   */
  public static int resolveEffectiveThreshold(int absoluteThreshold, int percentageThreshold,
      int totalRoutableCount) {
    if (absoluteThreshold < 0 && percentageThreshold < 0) {
      return -1;
    }

    int effectivePercentage = -1;
    if (percentageThreshold >= 0) {
      effectivePercentage =
          (totalRoutableCount > 0) ? (int) ((long) totalRoutableCount * percentageThreshold / 100) : 0;
    }

    if (absoluteThreshold < 0) {
      return effectivePercentage;
    }
    if (effectivePercentage < 0) {
      return absoluteThreshold;
    }
    return Math.min(absoluteThreshold, effectivePercentage);
  }

  /**
   * Set the resource prioritization field. It should be Integer field and sortable.
   * IMPORTANT: The sorting order is DESCENDING order, which means the larger number will have
   * higher priority. If user did not set up the field in ResourceConfig or IdealState or the field
   * is not parseable, Helix will treat it as lowest priority.
   * @param priorityField
   */
  public void setResourcePriorityField(String priorityField) {
    _record.setSimpleField(ClusterConfigProperty.RESOURCE_PRIORITY_FIELD.name(), priorityField);
  }

  public String getResourcePriorityField() {
    return _record.getSimpleField(ClusterConfigProperty.RESOURCE_PRIORITY_FIELD.name());
  }

  /**
   * Set the period that controller should sync up its local cache and perform a rebalance.
   * @param milliseconds
   */
  public void setRebalanceTimePeriod(long milliseconds) {
    _record.setLongField(ClusterConfigProperty.REBALANCE_TIMER_PERIOD.name(), milliseconds);
  }

  public long getRebalanceTimePeriod() {
    return _record.getLongField(ClusterConfigProperty.REBALANCE_TIMER_PERIOD.name(), -1);
  }

  public static final String AUTO_PAUSE_TRIGGER_PREFIX = "AUTO_PAUSE_TRIGGER.";
  public static final String AUTO_PAUSE_RULE_PREFIX = "AUTO_PAUSE_RULE.";

  public String getAutoPauseMode() {
    return _record.getSimpleField(ClusterConfigProperty.AUTO_PAUSE_MODE.name());
  }

  public void setAutoPauseMode(String mode) {
    if (mode == null) {
      _record.getSimpleFields().remove(ClusterConfigProperty.AUTO_PAUSE_MODE.name());
    } else {
      _record.setSimpleField(ClusterConfigProperty.AUTO_PAUSE_MODE.name(), mode);
    }
  }

  /**
   * Define an auto-pause trigger, e.g. name DOWN_INSTANCES with fields mode, percent,
   * durationMs. The optional field type selects the trigger kind (default: the name), so one kind
   * can be defined several times with different thresholds.
   * See org.apache.helix.controller.autopause.AutoPauseTriggerConfig.
   */
  public void setAutoPauseTrigger(String name, Map<String, String> fields) {
    _record.setMapField(AUTO_PAUSE_TRIGGER_PREFIX + name, new HashMap<>(fields));
  }

  public void removeAutoPauseTrigger(String name) {
    _record.getMapFields().remove(AUTO_PAUSE_TRIGGER_PREFIX + name);
  }

  /**
   * Define an auto-pause rule with fields mode, operator (ALL | ANY) and triggers
   * (comma separated trigger names). See org.apache.helix.controller.autopause.AutoPauseRuleConfig.
   */
  public void setAutoPauseRule(String name, Map<String, String> fields) {
    _record.setMapField(AUTO_PAUSE_RULE_PREFIX + name, new HashMap<>(fields));
  }

  public void removeAutoPauseRule(String name) {
    _record.getMapFields().remove(AUTO_PAUSE_RULE_PREFIX + name);
  }

  /**
   * @return name to fields of all auto-pause triggers (or rules when {@code rules} is true)
   */
  public Map<String, Map<String, String>> getAutoPauseDefinitions(boolean rules) {
    String prefix = rules ? AUTO_PAUSE_RULE_PREFIX : AUTO_PAUSE_TRIGGER_PREFIX;
    Map<String, Map<String, String>> result = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> e : _record.getMapFields().entrySet()) {
      // A null value, such as a trigger removed by a REST update, is not a definition
      if (e.getKey().startsWith(prefix) && e.getValue() != null) {
        result.put(e.getKey().substring(prefix.length()), new HashMap<>(e.getValue()));
      }
    }
    return result;
  }

  public boolean isStateTransitionCancelEnabled() {
    return _record
        .getBooleanField(ClusterConfigProperty.STATE_TRANSITION_CANCELLATION_ENABLED.name(), false);
  }

  @Override
  public boolean equals(Object obj) {
    if (obj instanceof ClusterConfig) {
      ClusterConfig that = (ClusterConfig) obj;

      return this.getId().equals(that.getId());
    }
    return false;
  }

  /**
   * Get a list StateTransitionThrottleConfig set for this cluster.
   * @return
   */
  public List<StateTransitionThrottleConfig> getStateTransitionThrottleConfigs() {
    List<String> configs =
        _record.getListField(ClusterConfigProperty.STATE_TRANSITION_THROTTLE_CONFIGS.name());
    if (configs == null || configs.isEmpty()) {
      return Collections.emptyList();
    }
    List<StateTransitionThrottleConfig> throttleConfigs =
        new ArrayList<StateTransitionThrottleConfig>();
    for (String configstr : configs) {
      StateTransitionThrottleConfig throttleConfig =
          StateTransitionThrottleConfig.fromJSON(configstr);
      if (throttleConfig != null) {
        throttleConfigs.add(throttleConfig);
      }
    }

    return throttleConfigs;
  }

  /**
   * Set StateTransitionThrottleConfig for this cluster.
   * @param throttleConfigs
   */
  public void setStateTransitionThrottleConfigs(
      List<StateTransitionThrottleConfig> throttleConfigs) {
    List<String> configStrs = new ArrayList<String>();

    for (StateTransitionThrottleConfig throttleConfig : throttleConfigs) {
      String configStr = throttleConfig.toJSON();
      if (configStr != null) {
        configStrs.add(configStr);
      }
    }

    if (!configStrs.isEmpty()) {
      _record
          .setListField(ClusterConfigProperty.STATE_TRANSITION_THROTTLE_CONFIGS.name(), configStrs);
    }
  }

  /**
   * Set the missing top state duration threshold
   * If top-state hand off duration is greater than this threshold, Helix will count that handoff
   * as failed and report it with missingtopstate metrics. If this thresold is not set,
   * Long.MAX_VALUE will be used as the default value, which means no top-state hand-off will be
   * treated as failure.
   * @param durationThreshold
   */
  public void setMissTopStateDurationThreshold(long durationThreshold) {
    _record.setLongField(ClusterConfigProperty.MISS_TOP_STATE_DURATION_THRESHOLD.name(),
        durationThreshold);
  }

  /**
   * Get the missing top state duration threshold
   * @return
   */
  public long getMissTopStateDurationThreshold() {
    return _record.getLongField(ClusterConfigProperty.MISS_TOP_STATE_DURATION_THRESHOLD.name(),
        Long.MAX_VALUE);
  }

  /**
   * Set the top state handoff duration threshold in milliseconds
   * @param durationThreshold
   */
  public void setTopStateHandoffDurationThreshold(long durationThreshold) {
    _record.setLongField(ClusterConfigProperty.TOP_STATE_HANDOFF_DURATION_THRESHOLD.name(),
        durationThreshold);
  }

  /**
   * Get the top state handoff duration threshold. If not configured, defaults to 300000ms (5 minutes).
   * @return the threshold in milliseconds
   */
  public long getTopStateHandoffDurationThreshold() {
    return _record.getLongField(ClusterConfigProperty.TOP_STATE_HANDOFF_DURATION_THRESHOLD.name(),
        DEFAULT_TOP_STATE_HANDOFF_DURATION_THRESHOLD);
  }

  /**
  /**
   * Set the wedged-controller stall threshold: a non-empty controller event queue that has not
   * completed a pipeline run within this many ms is reported as stalled by
   * ControllerPipelineStalledGauge.
   * @param thresholdMs threshold in milliseconds; must be positive
   * @throws IllegalArgumentException if {@code thresholdMs <= 0}. Rejecting non-positive values at
   *         the write path keeps the persisted config from silently diverging from live behaviour
   *         (the monitor ignores non-positive updates and keeps its previous/default threshold).
   */
  public void setControllerPipelineStallThresholdMs(long thresholdMs) {
    if (thresholdMs <= 0) {
      throw new IllegalArgumentException(
          "CONTROLLER_PIPELINE_STALL_THRESHOLD_MS must be positive, got " + thresholdMs);
    }
    _record.setLongField(ClusterConfigProperty.CONTROLLER_PIPELINE_STALL_THRESHOLD_MS.name(),
        thresholdMs);
  }

  /**
   * @return the wedged-controller stall threshold in ms, defaulting to
   *         {@value #DEFAULT_CONTROLLER_PIPELINE_STALL_THRESHOLD_MS} when unset.
   */
  public long getControllerPipelineStallThresholdMs() {
    return _record.getLongField(
        ClusterConfigProperty.CONTROLLER_PIPELINE_STALL_THRESHOLD_MS.name(),
        DEFAULT_CONTROLLER_PIPELINE_STALL_THRESHOLD_MS);
  }

  /**
   * Set how often the leader controller deletes /INSTANCES/{instance} subtrees left without an
   * InstanceConfig by a dropInstance that failed partway.
   * @param intervalMs interval in milliseconds; 0 or negative turns the collection off
   */
  public void setInstanceGarbageCollectionIntervalMs(long intervalMs) {
    _record.setLongField(ClusterConfigProperty.INSTANCE_GARBAGE_COLLECTION_INTERVAL_MS.name(),
        intervalMs);
  }

  /**
   * @return the instance garbage collection interval in ms, defaulting to
   *         {@value #DEFAULT_INSTANCE_GARBAGE_COLLECTION_INTERVAL_MS} when unset. 0 or negative
   *         means the collection is off.
   */
  public long getInstanceGarbageCollectionIntervalMs() {
    return _record.getLongField(
        ClusterConfigProperty.INSTANCE_GARBAGE_COLLECTION_INTERVAL_MS.name(),
        DEFAULT_INSTANCE_GARBAGE_COLLECTION_INTERVAL_MS);
  }

  /**
   * Set the partition recovery duration threshold in milliseconds. A partition whose active replica
   * count stays below its minActiveReplicas longer than this threshold is counted in the
   * PartitionsRecoveryDurationBeyondThresholdCounter for alerting.
   * @param durationThreshold the threshold in milliseconds
   */
  public void setPartitionRecoveryDurationThreshold(long durationThreshold) {
    _record.setLongField(ClusterConfigProperty.PARTITION_RECOVERY_DURATION_THRESHOLD.name(),
        durationThreshold);
  }

  /**
   * Get the partition recovery duration threshold. If not configured, defaults to 300000ms
   * (5 minutes).
   * @return the threshold in milliseconds
   */
  public long getPartitionRecoveryDurationThreshold() {
    return _record.getLongField(ClusterConfigProperty.PARTITION_RECOVERY_DURATION_THRESHOLD.name(),
        DEFAULT_PARTITION_RECOVERY_DURATION_THRESHOLD);
  }

  /**
   * Set cluster level state transition time out
   * @param stateTransitionTimeoutConfig
   */
  public void setStateTransitionTimeoutConfig(
      StateTransitionTimeoutConfig stateTransitionTimeoutConfig) {
    _record.setMapField(StateTransitionTimeoutConfig.StateTransitionTimeoutProperty.TIMEOUT.name(),
        stateTransitionTimeoutConfig.getTimeoutMap());
  }

  /**
   * Get the state transition timeout at cluster level
   * @return
   */
  public StateTransitionTimeoutConfig getStateTransitionTimeoutConfig() {
    return StateTransitionTimeoutConfig.fromRecord(_record);
  }

  /**
   * Enable/disable target externalview persist
   * @param enabled
   */
  public void enableTargetExternalView(boolean enabled) {
    _record.setBooleanField(ClusterConfigProperty.TARGET_EXTERNALVIEW_ENABLED.name(), enabled);
  }

  /**
   * Enable or disable convergence reporting. Off by default.
   * @param enabled true to enable
   */
  public void setConvergenceMonitoringEnabled(boolean enabled) {
    _record.setBooleanField(ClusterConfigProperty.CONVERGENCE_MONITORING_ENABLED.name(), enabled);
  }

  /**
   * Whether the controller publishes convergence reports for this cluster: one record under
   * PROPERTYSTORE that says whether the current state has reached the target assignment, read
   * through the convergence REST endpoints. When false the controller writes nothing and REST
   * answers MONITORING_DISABLED. Off by default, so a cluster opts in.
   */
  public boolean isConvergenceMonitoringEnabled() {
    return _record
        .getBooleanField(ClusterConfigProperty.CONVERGENCE_MONITORING_ENABLED.name(), false);
  }

  /**
   * Determine whether target externalview is enabled or disabled
   * @return
   */
  public boolean isTargetExternalViewEnabled() {
    return _record.getBooleanField(ClusterConfigProperty.TARGET_EXTERNALVIEW_ENABLED.name(), false);
  }

  /**
   * Get maximum allowed running task count on all instances in this cluster.
   * @return the maximum task count
   */
  public int getMaxConcurrentTaskPerInstance() {
    return _record.getIntField(ClusterConfigProperty.MAX_CONCURRENT_TASK_PER_INSTANCE.name(),
        DEFAULT_MAX_CONCURRENT_TASK_PER_INSTANCE);
  }

  /**
   * Set maximum allowed running task count on all instances in this cluster.
   * Instance level configuration will override cluster configuration.
   * @param maxConcurrentTaskPerInstance the maximum task count
   */
  public void setMaxConcurrentTaskPerInstance(int maxConcurrentTaskPerInstance) {
    _record.setIntField(ClusterConfigProperty.MAX_CONCURRENT_TASK_PER_INSTANCE.name(),
        maxConcurrentTaskPerInstance);
  }

  /**
   * Get the error-partition threshold for load balancing. Despite the property name, recovery
   * partitions are not counted. If the number of error partitions exceeds the effective threshold,
   * load balance is restricted to downward transitions.
   * @return the configured threshold, or -1 when unset; the controller uses 1 for -1
   */
  public int getErrorOrRecoveryPartitionThresholdForLoadBalance() {
    return _record.getIntField(
        ClusterConfigProperty.ERROR_OR_RECOVERY_PARTITION_THRESHOLD_FOR_LOAD_BALANCE.name(),
        DEFAULT_ERROR_OR_RECOVERY_PARTITION_THRESHOLD_FOR_LOAD_BALANCE);
  }

  /**
   * Set the error-partition threshold for load balancing. Zero allows no error partitions before
   * restricting load balance to downward transitions; -1 selects the controller default of 1.
   * Recovery transitions are not blocked by this threshold.
   * @param recoveryPartitionThreshold the error-partition threshold
   */
  public void setErrorOrRecoveryPartitionThresholdForLoadBalance(int recoveryPartitionThreshold) {
    _record.setIntField(
        ClusterConfigProperty.ERROR_OR_RECOVERY_PARTITION_THRESHOLD_FOR_LOAD_BALANCE.name(),
        recoveryPartitionThreshold);
  }

  /**
   * Enable or disable availability-aware cross-resource prioritization for state transitions.
   * When enabled, messages are prioritized based on availability impact score across all resources,
   * rather than processing resources in priority order. This ensures that partitions with fewer
   * active replicas get prioritized over partitions that are closer to their target replica count.
   * By default, this is DISABLED if not set.
   * @param enabled true to enable availability-aware prioritization
   */
  public void setAvailabilityAwarePrioritizationEnabled(boolean enabled) {
    _record.setBooleanField(ClusterConfigProperty.AVAILABILITY_AWARE_PRIORITIZATION_ENABLED.name(), enabled);
  }

  /**
   * Check whether availability-aware cross-resource prioritization is enabled for state transitions.
   * By default, it is DISABLED.
   * @return true if availability-aware prioritization is enabled
   */
  public boolean isAvailabilityAwarePrioritizationEnabled() {
    return _record.getBooleanField(ClusterConfigProperty.AVAILABILITY_AWARE_PRIORITIZATION_ENABLED.name(), false);
  }

  /**
   * Enable or disable the refactored IntermediateStateCalcStage (V2).
   * When enabled, the controller uses IntermediateStateCalcStageV2 which features a strategy
   * pattern for message ordering and extracted throttle logic. When disabled (default), the
   * original IntermediateStateCalcStage (V1) is used for backward compatibility.
   * @param enabled true to enable V2, false to use V1 (default)
   */
  public void setIntermediateStateCalcStageV2Enabled(boolean enabled) {
    _record.setBooleanField(
        ClusterConfigProperty.INTERMEDIATE_STATE_CALC_STAGE_V2_ENABLED.name(), enabled);
  }

  /**
   * Check whether the refactored IntermediateStateCalcStage (V2) is enabled.
   * By default, it is DISABLED (V1 is used).
   * @return true if V2 is enabled
   */
  public boolean isIntermediateStateCalcStageV2Enabled() {
    return _record.getBooleanField(
        ClusterConfigProperty.INTERMEDIATE_STATE_CALC_STAGE_V2_ENABLED.name(), false);
  }

  /**
   * Whether the P2P state transition message is enabled for all resources in this cluster. By
   * default it is disabled if not set.
   * @return
   */
  public boolean isP2PMessageEnabled() {
    return _record.getBooleanField(HelixConfigProperty.P2P_MESSAGE_ENABLED.name(), false);
  }

  /**
   * Enable P2P state transition message for all resources in this cluster. P2P State Transition
   * message can reduce the top-state replica unavailable time during top-state handoff period. This
   * only applies for those resources with state models that only have a single top-state replica,
   * such as MasterSlave or LeaderStandy models. By default P2P message is disabled if not set.
   * @param enabled
   */
  public void enableP2PMessage(boolean enabled) {
    _record.setBooleanField(HelixConfigProperty.P2P_MESSAGE_ENABLED.name(), enabled);
  }

  /**
   * Set the required Instance Capacity Keys.
   * @param capacityKeys - the capacity key list.
   *                     If null, the capacity keys item will be removed from the config.
   */
  public void setInstanceCapacityKeys(List<String> capacityKeys) {
    if (capacityKeys == null) {
      _record.getListFields().remove(ClusterConfigProperty.INSTANCE_CAPACITY_KEYS.name());
    }
    _record.setListField(ClusterConfigProperty.INSTANCE_CAPACITY_KEYS.name(), capacityKeys);
  }

  /**
   * Get the global target size of task thread pools. This values applies to all participants in
   * the cluster; it's only used if participants don't specify their individual pool sizes in their
   * InstanceConfig's. If none of participants or the cluster define pool sizes,
   * TaskConstants.DEFAULT_TASK_THREAD_POOL_SIZE will be used to create pool sizes.
   * @return the global target size of task thread pool
   */
  public int getGlobalTargetTaskThreadPoolSize() {
    return _record
        .getIntField(ClusterConfig.ClusterConfigProperty.GLOBAL_TARGET_TASK_THREAD_POOL_SIZE.name(),
            GLOBAL_TARGET_TASK_THREAD_POOL_SIZE_NOT_SET);
  }

  /**
   * Set the global target size of task thread pools for this cluster. This values applies to all
   * participants in the cluster; it's only used if participants don't specify their individual
   * pool sizes in their InstanceConfig's. If none of participants or the cluster define pool sizes,
   * TaskConstants.DEFAULT_TASK_THREAD_POOL_SIZE will be used to create pool sizes.
   * @param globalTargetTaskThreadPoolSize - the new global target task thread pool size
   * @throws IllegalArgumentException - when the provided new thread pool size is negative
   */
  public void setGlobalTargetTaskThreadPoolSize(int globalTargetTaskThreadPoolSize)
      throws IllegalArgumentException {
    if (globalTargetTaskThreadPoolSize < 0) {
      throw new IllegalArgumentException("globalTargetTaskThreadPoolSize must be non-negative!");
    }
    _record
        .setIntField(ClusterConfig.ClusterConfigProperty.GLOBAL_TARGET_TASK_THREAD_POOL_SIZE.name(),
            globalTargetTaskThreadPoolSize);
  }

  /**
   * @return The required Instance Capacity Keys. If not configured, return an empty list.
   */
  public List<String> getInstanceCapacityKeys() {
    List<String> capacityKeys = _record.getListField(ClusterConfigProperty.INSTANCE_CAPACITY_KEYS.name());
    if (capacityKeys == null) {
      return Collections.emptyList();
    }
    return capacityKeys;
  }

  /**
   * Get the default instance capacity information from the map fields.
   *
   * @return data map if it exists, or empty map
   */
  public Map<String, Integer> getDefaultInstanceCapacityMap() {
    return getDefaultCapacityMap(ClusterConfigProperty.DEFAULT_INSTANCE_CAPACITY_MAP);
  }

  /**
   * Set the default instance capacity information with an Integer mapping.
   * This information is required by the global rebalancer.
   * @see <a href="Rebalance Algorithm">
   * https://github.com/apache/helix/wiki/Weight-Aware-Globally-Even-Distribute-Rebalancer#rebalance-algorithm-adapter
   * </a>
   * If the instance capacity is not configured in either Instance Config nor Cluster Config, the
   * cluster topology is considered invalid. So the rebalancer may stop working.
   * @param capacityDataMap - map of instance capacity data
   *                         If null, the default capacity map item will be removed from the config.
   * @throws IllegalArgumentException - when any of the data value is a negative number
   */
  public void setDefaultInstanceCapacityMap(Map<String, Integer> capacityDataMap)
      throws IllegalArgumentException {
    setDefaultCapacityMap(ClusterConfigProperty.DEFAULT_INSTANCE_CAPACITY_MAP, capacityDataMap);
  }

  /**
   * Get the default partition weight information from the map fields.
   *
   * @return data map if it exists, or empty map
   */
  public Map<String, Integer> getDefaultPartitionWeightMap() {
    return getDefaultCapacityMap(ClusterConfigProperty.DEFAULT_PARTITION_WEIGHT_MAP);
  }

  /**
   * Set the default partition weight information with an Integer mapping.
   * This information is required by the global rebalancer.
   * @see <a href="Rebalance Algorithm">
   * https://github.com/apache/helix/wiki/Weight-Aware-Globally-Even-Distribute-Rebalancer#rebalance-algorithm-adapter
   * </a>
   * If the partition weight is not configured in either Resource Config nor Cluster Config, the
   * cluster topology is considered invalid. So the rebalancer may stop working.
   * @param weightDataMap - map of partition weight data
   *                      If null, the default weight map item will be removed from the config.
   * @throws IllegalArgumentException - when any of the data value is a negative number
   */
  public void setDefaultPartitionWeightMap(Map<String, Integer> weightDataMap)
      throws IllegalArgumentException {
    setDefaultCapacityMap(ClusterConfigProperty.DEFAULT_PARTITION_WEIGHT_MAP, weightDataMap);
  }

  /**
   * Whether the helix-rest partition-weight capacity guard rail is enabled for this cluster. When
   * enabled, an addWagedResource request is pre-validated and rejected before any ZooKeeper write if
   * a partition weight exceeds the largest single instance capacity in any dimension (which would
   * make the resource permanently unplaceable and stall the WAGED global rebalance cluster-wide).
   * <p>
   * Disabled by default: enabling the guard rail is an opt-in, per-cluster decision, and it can be
   * turned off again with a single ClusterConfig change to back out a false positive without
   * changing any client or redeploying helix-rest.
   * @return true if the guard rail is enabled; false (the default) otherwise.
   */
  public boolean isPartitionWeightGuardrailEnabled() {
    return _record.getBooleanField(
        ClusterConfigProperty.PARTITION_WEIGHT_GUARDRAIL_ENABLED.name(), false);
  }

  /**
   * Enable or disable the helix-rest partition-weight capacity guard rail for this cluster.
   * @param enabled true to enable the guard rail, false to disable it.
   */
  public void setPartitionWeightGuardrailEnabled(boolean enabled) {
    _record.setBooleanField(
        ClusterConfigProperty.PARTITION_WEIGHT_GUARDRAIL_ENABLED.name(), enabled);
  }

  /**
   * Whether the helix-rest instance-operation rebalance-feasibility guard rail is enabled for this
   * cluster. When enabled, a {@code setInstanceOperation} that would drain the target out of the WAGED
   * assignable pool is pre-validated with a read-only what-if and rejected before the ZooKeeper write
   * if it would leave partitions unable to place all their replicas (rather than only surfacing later
   * as a WAGED rebalance failure). Disabled by default: an opt-in, per-cluster decision that can be
   * turned off again with a single ClusterConfig change to back out a false positive.
   * @return true if the guard rail is enabled; false (the default) otherwise.
   */
  public boolean isInstanceOperationRebalanceGuardrailEnabled() {
    return _record.getBooleanField(
        ClusterConfigProperty.INSTANCE_OPERATION_REBALANCE_GUARDRAIL_ENABLED.name(), false);
  }

  /**
   * Enable or disable the helix-rest instance-operation rebalance-feasibility guard rail for this
   * cluster.
   * @param enabled true to enable the guard rail, false to disable it.
   */
  public void setInstanceOperationRebalanceGuardrailEnabled(boolean enabled) {
    _record.setBooleanField(
        ClusterConfigProperty.INSTANCE_OPERATION_REBALANCE_GUARDRAIL_ENABLED.name(), enabled);
  }

  /**
   * Whether the helix-rest instance-capacity headroom guard rail is enabled for this cluster. The
   * rule pre-validates an updateInstanceConfig that reduces capacity and rejects reductions that would
   * drop the cluster's total remaining capacity in some dimension below the demand already committed
   * to WAGED resources.
   * <p>
   * Disabled by default: enabling the guard rail is an opt-in, per-cluster decision, and it can be
   * turned off again with a single ClusterConfig change to back out a false positive without changing
   * any client or redeploying helix-rest.
   * @return true if the guard rail is enabled; false (the default) otherwise.
   */
  public boolean isInstanceCapacityHeadroomGuardrailEnabled() {
    return _record.getBooleanField(
        ClusterConfigProperty.INSTANCE_CAPACITY_HEADROOM_GUARDRAIL_ENABLED.name(), false);
  }

  /**
   * Enable or disable the helix-rest instance-capacity headroom guard rail for this cluster.
   * @param enabled true to enable the guard rail, false to disable it.
   */
  public void setInstanceCapacityHeadroomGuardrailEnabled(boolean enabled) {
    _record.setBooleanField(
        ClusterConfigProperty.INSTANCE_CAPACITY_HEADROOM_GUARDRAIL_ENABLED.name(), enabled);
  }

  /**
   * Whether the helix-rest instance-tag rebalance-feasibility guard rail is enabled for this cluster.
   * When enabled, a {@code removeInstanceTag} that would shrink the assignable pool of a WAGED resource
   * pinned to that tag (via {@code INSTANCE_GROUP_TAG}) is pre-validated with a read-only what-if and
   * rejected before the ZooKeeper write if it would leave partitions unable to place all their replicas
   * (rather than only surfacing later as a WAGED rebalance failure).
   * <p>
   * Disabled by default: enabling the guard rail is an opt-in, per-cluster decision, and it can be
   * turned off again with a single ClusterConfig change to back out a false positive without changing
   * any client or redeploying helix-rest.
   * @return true if the guard rail is enabled; false (the default) otherwise.
   */
  public boolean isInstanceTagRebalanceGuardrailEnabled() {
    return _record.getBooleanField(
        ClusterConfigProperty.INSTANCE_TAG_REBALANCE_GUARDRAIL_ENABLED.name(), false);
  }

  /**
   * Enable or disable the helix-rest instance-tag rebalance-feasibility guard rail for this cluster.
   * @param enabled true to enable the guard rail, false to disable it.
   */
  public void setInstanceTagRebalanceGuardrailEnabled(boolean enabled) {
    _record.setBooleanField(
        ClusterConfigProperty.INSTANCE_TAG_REBALANCE_GUARDRAIL_ENABLED.name(), enabled);
  }

  private Map<String, Integer> getDefaultCapacityMap(ClusterConfigProperty capacityPropertyType) {
    Map<String, String> capacityData = _record.getMapField(capacityPropertyType.name());
    if (capacityData != null) {
      return capacityData.entrySet().stream().collect(
          Collectors.toMap(Map.Entry::getKey, entry -> Integer.parseInt(entry.getValue())));
    }
    return Collections.emptyMap();
  }

  private void setDefaultCapacityMap(ClusterConfigProperty capacityPropertyType,
      Map<String, Integer> capacityDataMap) throws IllegalArgumentException {
    if (capacityDataMap == null) {
      _record.getMapFields().remove(capacityPropertyType.name());
    } else {
      Map<String, String> data = new HashMap<>();
      capacityDataMap.forEach((key, value) -> {
        if (value < 0) {
          throw new IllegalArgumentException(
              String.format("Default capacity data contains a negative value: %s = %d", key, value));
        }
        data.put(key, Integer.toString(value));
      });
      _record.setMapField(capacityPropertyType.name(), data);
    }
  }

  /**
   * Set the global rebalancer's assignment preference.
   * @param preference A map of the GlobalRebalancePreferenceKey and the corresponding weights.
   *                   The weights will determine the rebalancer's behavior. Note that
   *                   GlobalRebalancePreferenceKey.EVENNESS and
   *                   GlobalRebalancePreferenceKey.LESS_MOVEMENT must be both specified or not
   *                   specified, or an exception will be thrown. The other keys are optional; an
   *                   unspecified key uses its value in DEFAULT_GLOBAL_REBALANCE_PREFERENCE.
   *                   If null, the preference item will be removed from the config.
   */
  public void setGlobalRebalancePreference(Map<GlobalRebalancePreferenceKey, Integer> preference) {
    if (preference == null) {
      _record.getMapFields().remove(ClusterConfigProperty.REBALANCE_PREFERENCE.name());
    } else {
      if (preference.containsKey(GlobalRebalancePreferenceKey.EVENNESS) != preference
          .containsKey(GlobalRebalancePreferenceKey.LESS_MOVEMENT)) {
        throw new IllegalArgumentException("GlobalRebalancePreferenceKey.EVENNESS and "
            + "GlobalRebalancePreferenceKey.LESS_MOVEMENT must be both specified or not specified");
      }
      Map<String, String> preferenceMap = new HashMap<>();
      preference.forEach((key, value) -> {
        if (value > MAX_REBALANCE_PREFERENCE || value < MIN_REBALANCE_PREFERENCE) {
          throw new IllegalArgumentException(
              String.format("Invalid global rebalance preference configuration. Key %s, Value %d.", key.name(), value));
        }
        preferenceMap.put(key.name(), Integer.toString(value));
      });
      _record.setMapField(ClusterConfigProperty.REBALANCE_PREFERENCE.name(), preferenceMap);
    }
  }

  /**
   * Get the global rebalancer's assignment preference.
   * The preference can be written without the checks of setGlobalRebalancePreference, e.g. by a
   * REST update of the config, and the rebalancer reads it on every rebalance. So a value outside
   * the valid range (0 to 1000) is clamped to it, and a value that is not an integer is ignored, so
   * that its key falls back to the default; both are logged. As when one of them is missing, if
   * EVENNESS or LESS_MOVEMENT is ignored, the other one is ignored too.
   */
  public Map<GlobalRebalancePreferenceKey, Integer> getGlobalRebalancePreference() {
    Map<String, String> preferenceStrMap =
        _record.getMapField(ClusterConfigProperty.REBALANCE_PREFERENCE.name());
    if (preferenceStrMap != null && !preferenceStrMap.isEmpty()) {
      Map<GlobalRebalancePreferenceKey, Integer> preference = new HashMap<>();
      for (GlobalRebalancePreferenceKey key : GlobalRebalancePreferenceKey.values()) {
        if (preferenceStrMap.containsKey(key.name())) {
          Integer value = parseGlobalRebalancePreference(key, preferenceStrMap.get(key.name()));
          if (value != null) {
            preference.put(key, value);
          }
        }
      }
      // In case this map is set incorrectly, check for both attributes to ensure strong pairing
      if (preference.containsKey(GlobalRebalancePreferenceKey.EVENNESS) != preference
          .containsKey(GlobalRebalancePreferenceKey.LESS_MOVEMENT)) {
        preference.remove(GlobalRebalancePreferenceKey.EVENNESS);
        preference.remove(GlobalRebalancePreferenceKey.LESS_MOVEMENT);
      }
      return preference;
    }
    // If configuration is not complete, return the default one.
    return DEFAULT_GLOBAL_REBALANCE_PREFERENCE;
  }

  /**
   * @return the preference value clamped to the valid range, or null if it is not an integer
   */
  private Integer parseGlobalRebalancePreference(GlobalRebalancePreferenceKey key, String value) {
    int preference;
    try {
      preference = Integer.parseInt(value == null ? "" : value.trim());
    } catch (NumberFormatException e) {
      logger.warn("Ignoring the global rebalance preference {}={} of cluster {}: it must be an "
              + "integer from {} to {}. The default applies.", key, value, getClusterName(),
          MIN_REBALANCE_PREFERENCE, MAX_REBALANCE_PREFERENCE);
      return null;
    }
    if (preference < MIN_REBALANCE_PREFERENCE || preference > MAX_REBALANCE_PREFERENCE) {
      int clamped =
          Math.max(MIN_REBALANCE_PREFERENCE, Math.min(MAX_REBALANCE_PREFERENCE, preference));
      logger.warn("Clamping the global rebalance preference {}={} of cluster {} to {}: it must be "
              + "from {} to {}.", key, preference, getClusterName(), clamped,
          MIN_REBALANCE_PREFERENCE, MAX_REBALANCE_PREFERENCE);
      return clamped;
    }
    return preference;
  }

  /**
   * Set the asynchronous global rebalance mode.
   * @param isAsync true if the global rebalance should be performed asynchronously
   */
  public void setGlobalRebalanceAsyncMode(boolean isAsync) {
    _record.setBooleanField(ClusterConfigProperty.GLOBAL_REBALANCE_ASYNC_MODE.name(), isAsync);
  }

  public boolean isGlobalRebalanceAsyncModeEnabled() {
    return _record.getBooleanField(ClusterConfigProperty.GLOBAL_REBALANCE_ASYNC_MODE.name(),
        DEFAULT_GLOBAL_REBALANCE_ASYNC_MODE_ENABLED);
  }

  /**
   * Enable or disable instance-tag ("clique") isolation for the WAGED rebalance algorithm.
   * See {@link ClusterConfigProperty#WAGED_INSTANCE_TAG_ISOLATION_ENABLED}.
   * @param enabled true to isolate rebalance failures to the failing instance tag group and every
   *        group connected to it through shared nodes.
   */
  public void setWagedInstanceTagIsolationEnabled(boolean enabled) {
    _record.setBooleanField(ClusterConfigProperty.WAGED_INSTANCE_TAG_ISOLATION_ENABLED.name(),
        enabled);
  }

  /**
   * @return true if WAGED should isolate rebalance failures to the failing instance-group-tag group
   *         and every group connected to it through shared nodes. Default false.
   */
  public boolean isWagedInstanceTagIsolationEnabled() {
    return _record
        .getBooleanField(ClusterConfigProperty.WAGED_INSTANCE_TAG_ISOLATION_ENABLED.name(),
            DEFAULT_WAGED_INSTANCE_TAG_ISOLATION_ENABLED);
  }

  /**
   * Get IdealState rules defined in the cluster config.
   * @return
   */
  public Map<String, Map<String, String>> getIdealStateRules() {
    Map<String, Map<String, String>> idealStateRuleMap = new HashMap<>();

    for (String simpleKey : getRecord().getSimpleFields().keySet()) {
      if (simpleKey.startsWith(IDEAL_STATE_RULE_PREFIX)) {
        String simpleValue = getRecord().getSimpleField(simpleKey);
        String[] rules = simpleValue.split("(?<!\\\\),");
        Map<String, String> singleRule = Maps.newHashMap();
        for (String rule : rules) {
          String[] keyValue = rule.split("(?<!\\\\)=");
          if (keyValue.length >= 2) {
            singleRule.put(keyValue[0], keyValue[1]);
          }
        }
        idealStateRuleMap.put(simpleKey, singleRule);
      }
    }
    return idealStateRuleMap;
  }
  @Override
  public int hashCode() {
    return getId().hashCode();
  }

  /**
   * Get the name of this resource
   * @return the instance name
   */
  public String getClusterName() {
    return _record.getId();
  }

  /**
   * Get a unix time that represents the last time the on-demand rebalance is triggered on the
   * current cluster. Return -1 if the configuration doesn't have such record yet.
   *
   * @return the last on-demand rebalance timestamp in a unix format
   */
  public long getLastOnDemandRebalanceTimestamp() {
    return _record.getLongField(ClusterConfigProperty.LAST_ON_DEMAND_REBALANCE_TIMESTAMP.name(),
        DEFAULT_LAST_ON_DEMAND_REBALANCE_TIMESTAMP);
  }

  /**
   * Set the last on demand rebalance time to be the given timestamp.
   *
   * @param rebalanceTimestamp
   */
  public void setLastOnDemandRebalanceTimestamp(long rebalanceTimestamp) {
    _record.setLongField(ClusterConfigProperty.LAST_ON_DEMAND_REBALANCE_TIMESTAMP.name(),
        rebalanceTimestamp);
  }

  /**
   * Get the list of preferred scoring keys if set.
   *
   * @return PreferredScoringKeys that is used in computation of evenness score
   */
  public List<String> getPreferredScoringKeys() {
    return _record.getListField(ClusterConfigProperty.PREFERRED_SCORING_KEYS.name());
  }

  /**
   * Set list of preferred scoring keys for cluster.
   * preferredScoringKeys is set as a List to make it generic and accommodate any future use case.
   * preferredScoringKeys will be a singleton list for current use case.
   * Keys that are not capacity keys of the cluster are ignored, and if none is left, the usage is
   * scored on all the capacity keys.
   *
   * @param preferredScoringKeys value used in evenness score computation
   */
  public void setPreferredScoringKeys(List<String> preferredScoringKeys) {
    _record.setListField(ClusterConfigProperty.PREFERRED_SCORING_KEYS.name(),
        preferredScoringKeys);
  }

  /**
   * Get the capacity keys on which the WAGED rebalancer scores the evenness of the top state usage,
   * if set.
   *
   * @return the top state scoring keys, or null if not set; the top state usage is then scored on
   *         the preferred scoring keys like the other usage scores. Keys that are not capacity keys
   *         of the cluster are ignored, and if none is left, the preferred scoring keys apply.
   */
  public List<String> getTopStateScoringKeys() {
    return _record.getListField(ClusterConfigProperty.TOP_STATE_SCORING_KEYS.name());
  }

  /**
   * Set the capacity keys on which the WAGED rebalancer scores the evenness of the top state usage.
   * They replace the preferred scoring keys for that score only; the other usage scores keep the
   * preferred scoring keys.
   *
   * @param topStateScoringKeys the capacity keys, or null to remove the setting
   */
  public void setTopStateScoringKeys(List<String> topStateScoringKeys) {
    if (topStateScoringKeys == null) {
      _record.getListFields().remove(ClusterConfigProperty.TOP_STATE_SCORING_KEYS.name());
    } else {
      _record.setListField(ClusterConfigProperty.TOP_STATE_SCORING_KEYS.name(),
          topStateScoringKeys);
    }
  }

  /**
   * Get the steepness (sigmoid alpha) of the WAGED top state usage evenness score, if set.
   *
   * @return the steepness, or -1 if it is not set or is not a positive number
   */
  public double getTopStateScoringAlpha() {
    String value = _record.getSimpleField(ClusterConfigProperty.TOP_STATE_SCORING_ALPHA.name());
    if (value == null) {
      return -1;
    }
    double alpha;
    try {
      alpha = Double.parseDouble(value);
    } catch (NumberFormatException e) {
      alpha = Double.NaN;
    }
    if (alpha > 0 && !Double.isInfinite(alpha)) {
      return alpha;
    }
    // Read on every rebalance, so one line rather than a stack trace.
    logger.warn("Ignoring the top state scoring alpha {} of cluster {}: it must be a positive "
        + "number. The default applies.", value, getClusterName());
    return -1;
  }

  /**
   * Set the steepness (sigmoid alpha) of the WAGED top state usage evenness score. With the default
   * steepness the instances well above the estimated top state usage all score about the same; a
   * smaller value keeps them ranked, so that a heavily loaded instance is still preferred less.
   * This matters where single top state replicas are heavy compared with an instance's top state
   * usage: moving one leaves the receiving instance well above the estimate, which the default
   * scores like a far busier instance, so the move is not made. A smaller value also tells apart
   * the instances close to the estimate less sharply, so set it only where the top state usage
   * stays uneven with the default.
   *
   * @param alpha a positive steepness, or null to remove the setting and use the default
   */
  public void setTopStateScoringAlpha(Double alpha) {
    if (alpha == null) {
      _record.getSimpleFields().remove(ClusterConfigProperty.TOP_STATE_SCORING_ALPHA.name());
      return;
    }
    if (!(alpha > 0) || alpha.isInfinite()) {
      throw new IllegalArgumentException(
          "The top state scoring alpha must be a positive number, got " + alpha);
    }
    _record.setDoubleField(ClusterConfigProperty.TOP_STATE_SCORING_ALPHA.name(), alpha);
  }

  /**
   * Get the PARTICIPANT_DEREGISTRATION_TIMEOUT for cluster, which determines how long offline nodes will stay in the
   * cluster before they are automatically purged. If not set, returns -1.
   *
   * @return PARTICIPANT_DEREGISTRATION_TIMEOUT value in milliseconds
   */
  public long getParticipantDeregistrationTimeout() {
    return _record.getLongField(ClusterConfigProperty.PARTICIPANT_DEREGISTRATION_TIMEOUT.name(),
        -1);
  }

/**
 * Set the PARTICIPANT_DEREGISTRATION_TIMEOUT for cluster, which determines how long offline nodes will stay in the
 * cluster before they are automatically purged.
 *
 * @param timeout PARTICIPANT_DEREGISTRATION_TIMEOUT value in milliseconds
 */
  public void setParticipantDeregistrationTimeout(long timeout) {
    _record.setLongField(ClusterConfigProperty.PARTICIPANT_DEREGISTRATION_TIMEOUT.name(), timeout);
  }

  /**
   * @return true if PARTICIPANT_DEREGISTRATION_TIMEOUT is greater than -1, false otherwise
   */
  public boolean isParticipantDeregistrationEnabled() {
    return getParticipantDeregistrationTimeout() > -1;
  }

  /**
   * Get the REPLICAS this super (grand) cluster writes for each managed cluster when it is
   * activated into it (1 leader + standbys).
   *
   * @return the configured replica count, or -1 if unset (activation then uses the default of 3)
   */
  public int getSuperClusterReplicas() {
    return _record.getIntField(ClusterConfigProperty.SUPERCLUSTER_REPLICAS.name(), -1);
  }

  /**
   * Set the REPLICAS this super (grand) cluster writes for each managed cluster when it is
   * activated into it. Only affects clusters activated after the change; existing managed clusters
   * keep their current REPLICAS.
   *
   * @param replicas replica count, at least 1
   */
  public void setSuperClusterReplicas(int replicas) {
    if (replicas < 1) {
      throw new IllegalArgumentException(
          "SUPERCLUSTER_REPLICAS must be at least 1, got " + replicas);
    }
    _record.setIntField(ClusterConfigProperty.SUPERCLUSTER_REPLICAS.name(), replicas);
  }

  /**
   * @return true if top state downward transitions (e.g., MASTER->SLAVE, LEADER->STANDBY)
   *         should be classified as RECOVERY_REBALANCE instead of LOAD_BALANCE
   */
  public boolean isRecoveryRebalanceForTopStateDownwardTransitionEnabled() {
    return _record.getBooleanField(
        ClusterConfigProperty.ENABLE_RECOVERY_REBALANCE_FOR_TOPSTATE_DOWNWARD_TRANSITION.name(),
        false);
  }

  /**
   * Enable or disable classifying top state downward transitions as RECOVERY_REBALANCE.
   *
   * @param enabled true to classify top state downward transitions as RECOVERY_REBALANCE
   */
  public void setRecoveryRebalanceForTopStateDownwardTransitionEnabled(boolean enabled) {
    _record.setBooleanField(
        ClusterConfigProperty.ENABLE_RECOVERY_REBALANCE_FOR_TOPSTATE_DOWNWARD_TRANSITION.name(),
        enabled);
  }
}
