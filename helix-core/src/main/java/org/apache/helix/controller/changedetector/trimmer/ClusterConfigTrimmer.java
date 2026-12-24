package org.apache.helix.controller.changedetector.trimmer;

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

import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.ClusterConfig.ClusterConfigProperty;
import org.apache.helix.zookeeper.datamodel.ZNRecord;

/**
 * A singleton HelixProperty Trimmer for ClusterConfig to remove the non-cluster-topology-related
 * fields.
 */
public class ClusterConfigTrimmer extends HelixPropertyTrimmer<ClusterConfig> {
  private static final ClusterConfigTrimmer _clusterConfigTrimmer = new ClusterConfigTrimmer();

  /**
   * The following fields are considered as non-topology related.
   * PERSIST_BEST_POSSIBLE_ASSIGNMENT,
   * PERSIST_INTERMEDIATE_ASSIGNMENT,
   * STATE_TRANSITION_THROTTLE_CONFIGS,
   * STATE_TRANSITION_CANCELLATION_ENABLED,
   * MISS_TOP_STATE_DURATION_THRESHOLD,
   * RESOURCE_PRIORITY_FIELD,
   * REBALANCE_TIMER_PERIOD,
   * MAX_CONCURRENT_TASK_PER_INSTANCE,
   * TARGET_EXTERNALVIEW_ENABLED,
   * QUOTA_TYPES,
   * MAX_OFFLINE_INSTANCES_ALLOWED,
   * NUM_OFFLINE_INSTANCES_FOR_AUTO_EXIT,
   * ERROR_OR_RECOVERY_PARTITION_THRESHOLD_FOR_LOAD_BALANCE,
   * DELAY_REBALANCE_ENABLED,
   * DELAY_REBALANCE_TIME,
   * GLOBAL_REBALANCE_ASYNC_MODE,
   * P2P_MESSAGE_ENABLED,
   * All StateTransitionTimeoutConfig,
   * All StateTransitionThrottleConfig
   */
  // Besides the topology, the fields that change how the WAGED rebalancer scores an assignment
  // (REBALANCE_PREFERENCE, TOP_STATE_SCORING_KEYS, TOP_STATE_SCORING_ALPHA) are kept, so that a
  // change to them triggers a global rebalance.
  private static final Map<FieldType, Set<String>> STATIC_TOPOLOGY_RELATED_FIELD_MAP = ImmutableMap
      .of(FieldType.SIMPLE_FIELD, ImmutableSet
              .of(ClusterConfigProperty.TOPOLOGY.name(),
                  ClusterConfigProperty.FAULT_ZONE_TYPE.name(),
                  ClusterConfigProperty.TOPOLOGY_AWARE_ENABLED.name(),
                  ClusterConfigProperty.MAX_PARTITIONS_PER_INSTANCE.name(),
                  ClusterConfigProperty.TOP_STATE_SCORING_ALPHA.name(),
                  // Flipping instance tag isolation or best-effort placement changes how WAGED
                  // reacts to an unplaceable replica, so the change has to be visible to the change
                  // detector. The partial and emergency calculations read the flag on every
                  // pipeline, but without this entry the baseline would not be recalculated until
                  // some unrelated config change happened to trigger the next global rebalance.
                  ClusterConfigProperty.WAGED_INSTANCE_TAG_ISOLATION_ENABLED.name(),
                  ClusterConfigProperty.WAGED_BEST_EFFORT_PLACEMENT_ENABLED.name()),
          FieldType.LIST_FIELD, ImmutableSet
              .of(ClusterConfigProperty.INSTANCE_CAPACITY_KEYS.name(),
                  ClusterConfigProperty.TOP_STATE_SCORING_KEYS.name()),
          FieldType.MAP_FIELD, ImmutableSet
              .of(ClusterConfigProperty.DEFAULT_INSTANCE_CAPACITY_MAP.name(),
              ClusterConfigProperty.DEFAULT_PARTITION_WEIGHT_MAP.name(),
              ClusterConfigProperty.REBALANCE_PREFERENCE.name()));

  private ClusterConfigTrimmer() {
  }

  @Override
  protected Map<FieldType, Set<String>> getNonTrimmableFields(ClusterConfig property) {
    return STATIC_TOPOLOGY_RELATED_FIELD_MAP;
  }

  @Override
  public ClusterConfig trimProperty(ClusterConfig property) {
    ZNRecord trimmed = doTrim(property);
    // Compare boolean WAGED flags by the value they read as. A flag that reads as its default, such
    // as an explicit false or any value that is not a boolean, is dropped so it compares equal to
    // an absent one, and a flag that reads as enabled is written down canonically. Otherwise
    // rewriting the flag without changing what it reads as would look like a cluster config change
    // and trigger a full baseline recalculation for nothing.
    canonicalizeBooleanField(trimmed, ClusterConfigProperty.WAGED_INSTANCE_TAG_ISOLATION_ENABLED,
        ClusterConfig.DEFAULT_WAGED_INSTANCE_TAG_ISOLATION_ENABLED);
    canonicalizeBooleanField(trimmed, ClusterConfigProperty.WAGED_BEST_EFFORT_PLACEMENT_ENABLED,
        ClusterConfig.DEFAULT_WAGED_BEST_EFFORT_PLACEMENT_ENABLED);
    return new ClusterConfig(trimmed);
  }

  private static void canonicalizeBooleanField(ZNRecord trimmed, ClusterConfigProperty property,
      boolean defaultValue) {
    String key = property.name();
    if (trimmed.getSimpleFields().containsKey(key)) {
      boolean value = trimmed.getBooleanField(key, defaultValue);
      if (value == defaultValue) {
        trimmed.getSimpleFields().remove(key);
      } else {
        trimmed.setBooleanField(key, value);
      }
    }
  }

  public static ClusterConfigTrimmer getInstance() {
    return _clusterConfigTrimmer;
  }
}
