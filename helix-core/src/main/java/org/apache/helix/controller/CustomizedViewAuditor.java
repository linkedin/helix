package org.apache.helix.controller;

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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.CustomizedState;
import org.apache.helix.model.CustomizedStateConfig;
import org.apache.helix.model.CustomizedView;
import org.apache.helix.model.IdealState;
import org.apache.helix.monitoring.mbeans.ClusterStatusMonitor;
import org.apache.helix.monitoring.mbeans.CustomizedViewMonitor;
import org.apache.helix.task.TaskConstants;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Counts the customized view entries that disagree with the customized state of a live instance,
 * both read directly from ZooKeeper, so a view left stale by a lost watch shows up even though the
 * controller's cache missed the change too. It compares only what
 * CustomizedStateComputationStage aggregates, and counts an entry only when the same customized
 * state disagreed in the previous audit too, so aggregation lag is not counted. The leader
 * controller runs it every {@link #AUDIT_PERIOD_MS} on its own thread. It never fixes a view.
 */
class CustomizedViewAuditor {
  private static final Logger LOG = LoggerFactory.getLogger(CustomizedViewAuditor.class);
  static final long AUDIT_PERIOD_MS = 5 * 60 * 1000L;
  private static final int MAX_LOGGED_ENTRIES = 10;

  private final ClusterStatusMonitor _clusterStatusMonitor;
  // Created by the first audit that finds an aggregated type, so other clusters get no MBean.
  private CustomizedViewMonitor _monitor;
  // Each entry is [type, resource, partition, instance, customized state].
  private Set<List<String>> _lastMismatches = Collections.emptySet();
  // Bumped by reset(), so an audit that overlaps a leadership change does not publish.
  private long _generation = 0;

  CustomizedViewAuditor(ClusterStatusMonitor clusterStatusMonitor) {
    _clusterStatusMonitor = clusterStatusMonitor;
  }

  void audit(HelixManager manager) {
    long generation;
    Set<List<String>> lastMismatches;
    synchronized (this) {
      generation = _generation;
      lastMismatches = _lastMismatches;
    }
    if (!manager.isConnected() || !manager.isLeader()) {
      reset();
      return;
    }
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = accessor.keyBuilder();
    CustomizedStateConfig config = accessor.getProperty(keyBuilder.customizedStateConfig());
    Set<String> types = config == null || config.getAggregationEnabledTypes() == null
        ? Collections.emptySet() : new HashSet<>(config.getAggregationEnabledTypes());
    Set<List<String>> mismatches = new HashSet<>();
    if (!types.isEmpty()) {
      List<String> liveInstances = accessor.getChildNames(keyBuilder.liveInstances());
      Set<String> resources = new HashSet<>(accessor.getChildNames(keyBuilder.idealStates()));
      for (String type : types) {
        Map<String, CustomizedView> views =
            accessor.getChildValuesMap(keyBuilder.customizedView(type), true);
        for (String instance : liveInstances) {
          for (CustomizedState state : accessor.<CustomizedState>getChildValues(
              keyBuilder.customizedStates(instance, type), true)) {
            String resource = state.getResourceName();
            if (!resources.contains(resource)) {
              continue;
            }
            CustomizedView view = views.get(resource);
            for (Map.Entry<String, String> entry : state
                .getPartitionStateMap(CustomizedState.CustomizedStateProperty.CURRENT_STATE)
                .entrySet()) {
              Map<String, String> viewStates =
                  view == null ? null : view.getStateMap(entry.getKey());
              String value = entry.getValue();
              if (value != null && !value
                  .equals(viewStates == null ? null : viewStates.get(instance))) {
                mismatches.add(Arrays.asList(type, resource, entry.getKey(), instance, value));
              }
            }
          }
        }
      }
    }

    // IdealStates are read only for repeated mismatches, so not at all when the views are current.
    Map<String, IdealState> idealStates = new HashMap<>();
    Map<String, List<List<String>>> staleEntries = new TreeMap<>();
    long staleCount = 0;
    for (List<String> mismatch : mismatches) {
      if (lastMismatches.contains(mismatch) && isAggregated(idealStates.computeIfAbsent(
          mismatch.get(1), resource -> accessor.getProperty(keyBuilder.idealStates(resource))),
          mismatch.get(2))) {
        staleEntries.computeIfAbsent(mismatch.get(0), type -> new ArrayList<>()).add(mismatch);
        staleCount++;
      }
    }
    synchronized (this) {
      if (generation != _generation) {
        return;
      }
      _lastMismatches = mismatches;
      if (_monitor == null && !types.isEmpty()) {
        _monitor = _clusterStatusMonitor.getOrCreateCustomizedViewMonitor(manager.getClusterName());
      }
      if (_monitor != null) {
        _monitor.updateStaleCustomizedViewEntryGauge(staleCount);
      }
    }
    for (Map.Entry<String, List<List<String>>> entry : staleEntries.entrySet()) {
      List<List<String>> entries = entry.getValue();
      LOG.warn("Customized view of type {} in cluster {} disagrees with the customized state in "
              + "two audits in a row on {} entries, first [type, resource, partition, instance, "
              + "state]: {}", entry.getKey(), manager.getClusterName(), entries.size(),
          entries.subList(0, Math.min(MAX_LOGGED_ENTRIES, entries.size())));
    }
  }

  // The resources ResourceComputationStage adds to RESOURCES_TO_REBALANCE from IdealStates.
  private static boolean isAggregated(IdealState idealState, String partition) {
    return idealState != null && (!idealState.isValid() || !TaskConstants.STATE_MODEL_NAME
        .equals(idealState.getStateModelDefRef())) && idealState.getPartitionSet()
        .contains(partition);
  }

  // Forgets the last audit and sets the gauge to 0, for a controller that is not the leader.
  synchronized void reset() {
    _generation++;
    _lastMismatches = Collections.emptySet();
    if (_monitor != null) {
      _monitor.updateStaleCustomizedViewEntryGauge(0);
    }
  }
}
