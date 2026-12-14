package org.apache.helix.sim.cluster;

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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.CRC32;

import org.apache.helix.HelixManagerProperties;
import org.apache.helix.SystemPropertyKeys;
import org.apache.helix.controller.rebalancer.util.WagedRebalanceUtil;
import org.apache.helix.controller.rebalancer.util.WagedValidationUtil;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.zookeeper.datamodel.ZNRecord;

/** Normalizes a cluster definition from any source and checks that the controller can run on it. */
public final class ClusterNormalizer {
  private static final String BUCKET_SIZE = "BUCKET_SIZE";

  private ClusterNormalizer() {
  }

  /** @return the Helix version this tool was built with */
  public static String toolHelixVersion() {
    try {
      return new HelixManagerProperties(SystemPropertyKeys.CLUSTER_MANAGER_VERSION).getVersion();
    } catch (RuntimeException e) {
      return "unknown";
    }
  }

  /** @return a stable synthetic session id for an instance */
  public static String syntheticSession(String instance, int generation) {
    CRC32 crc = new CRC32();
    crc.update((instance + "#" + generation).getBytes(StandardCharsets.UTF_8));
    return String.format("5e%014x", crc.getValue());
  }

  /**
   * Fills in what the engines need: session ids, current states (derived when the source has none),
   * unbucketized records, counts and fidelity flags.
   *
   * @param captured true for copies of a real cluster, false for generated clusters
   */
  public static void normalize(ClusterState state, boolean captured) {
    Manifest manifest = state.getManifest();
    manifest.toolHelixVersion = toolHelixVersion();
    Map<String, LiveInstance> live = state.getLiveInstances();
    live.forEach((instance, liveInstance) -> {
      if (liveInstance.getRecord().getSimpleField(LiveInstance.LiveInstanceProperty.SESSION_ID.name())
          == null) {
        liveInstance.setSessionId(syntheticSession(instance, 0));
        state.putLiveInstance(liveInstance);
      }
    });
    live = state.getLiveInstances();
    unbucketize(state, manifest);
    Map<String, Map<String, CurrentState>> currentStates = state.getCurrentStates();
    Map<String, LiveInstance> liveNow = live;
    currentStates.forEach((instance, resources) -> {
      LiveInstance liveInstance = liveNow.get(instance);
      if (liveInstance != null) {
        resources.values().forEach(cs -> {
          cs.setSessionId(liveInstance.getEphemeralOwner());
          state.putCurrentState(instance, cs);
        });
      }
    });
    // Live instances without current states (none copied, or a source without them) get them from the
    // external view, else from WAGED's best possible assignment. Checked per instance, so a leftover
    // current state of one instance does not leave the others empty.
    java.util.Set<String> missing = new java.util.TreeSet<>(live.keySet());
    missing.removeAll(currentStates.keySet());
    if (!missing.isEmpty()) {
      Map<String, ExternalView> views = state.getExternalViews();
      Map<String, Map<String, Map<String, String>>> source = null;
      String flag = null;
      if (!views.isEmpty()) {
        source = new TreeMap<>();
        for (Map.Entry<String, ExternalView> view : views.entrySet()) {
          Map<String, Map<String, String>> partitions = new TreeMap<>();
          for (String partition : view.getValue().getPartitionSet()) {
            partitions.put(partition, new TreeMap<>(view.getValue().getStateMap(partition)));
          }
          source.put(view.getKey(), partitions);
        }
        flag = Manifest.CURRENT_STATES_FROM_EXTERNAL_VIEW;
      } else if (state.getBestPossible() != null) {
        source = Layouts.copy(state.getBestPossible());
        flag = Manifest.CURRENT_STATES_FROM_BEST_POSSIBLE;
      }
      if (source != null) {
        Map<String, Map<String, Map<String, String>>> derived = Layouts.only(source, missing);
        if (Layouts.replicaCount(derived) > 0) {
          state.addCurrentStates(derived);
          if (captured) {
            manifest.addFidelity(flag);
            if (!currentStates.isEmpty()) {
              manifest.notes.add(missing.size() + " live instance(s) had no current states; theirs come from the "
                  + (flag.equals(Manifest.CURRENT_STATES_FROM_EXTERNAL_VIEW) ? "external view" : "best possible")
                  + ": " + describe(missing));
            }
          }
        }
      }
    }
    noteDisabledResources(state, manifest);
    if (captured && !state.getWagedIdealStates().isEmpty() && state.getBaseline() == null
        && state.getBestPossible() == null) {
      manifest.addFidelity(Manifest.NO_ASSIGNMENT_METADATA);
    }
    if (captured && state.getHistories().isEmpty()) {
      manifest.addFidelity(Manifest.NO_PARTICIPANT_HISTORY);
    }
    updateCounts(state);
  }

  public static void updateCounts(ClusterState state) {
    Map<String, Long> counts = new TreeMap<>();
    Map<String, InstanceConfig> instances = state.getInstanceConfigs();
    Map<String, LiveInstance> live = state.getLiveInstances();
    counts.put("instances", (long) instances.size());
    counts.put("liveInstances", live.keySet().stream().filter(instances::containsKey).count());
    counts.put("enabledLiveInstances", instances.values().stream()
        .filter(InstanceConfig::getInstanceEnabled).filter(i -> live.containsKey(i.getInstanceName()))
        .count());
    Map<String, IdealState> simulated = state.getSimulatedIdealStates();
    counts.put("resources", (long) simulated.size());
    counts.put("wagedResources", (long) state.getWagedIdealStates().size());
    counts.put("partitions", simulated.values().stream().mapToLong(i -> i.getPartitionSet().size()).sum());
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    served.keySet().retainAll(simulated.keySet());
    counts.put("servedReplicas", Layouts.replicaCount(served));
    long others = state.getIdealStates().size() - simulated.size();
    if (others > 0) {
      counts.put("otherResources", others);
    }
    state.getManifest().counts = new java.util.LinkedHashMap<>(counts);
  }

  /** @return problems that stop the controller from running on this cluster; empty when it can run */
  public static List<String> validate(ClusterState state) {
    List<String> problems = new ArrayList<>();
    ClusterConfig clusterConfig = state.getClusterConfig();
    if (clusterConfig == null) {
      problems.add("No cluster config at " + ClusterState.clusterConfigPath(state.getClusterName()));
      return problems;
    }
    Map<String, IdealState> waged = state.getWagedIdealStates();
    if (!waged.isEmpty() && (clusterConfig.getInstanceCapacityKeys() == null
        || clusterConfig.getInstanceCapacityKeys().isEmpty())) {
      problems.add("Cluster config has no INSTANCE_CAPACITY_KEYS; its WAGED resources need capacity keys");
    }
    Map<String, InstanceConfig> instances = state.getInstanceConfigs();
    if (instances.isEmpty()) {
      problems.add("No instance configs");
    }
    Map<String, IdealState> simulated = state.getSimulatedIdealStates();
    if (simulated.isEmpty()) {
      problems.add("No resources to simulate (ideal states other than task framework resources)");
    }
    if (!problems.isEmpty()) {
      return problems;
    }
    if (!waged.isEmpty()) {
      for (InstanceConfig instance : instances.values()) {
        if (!instance.isAssignable()) {
          continue;
        }
        try {
          WagedValidationUtil.validateAndGetInstanceCapacity(clusterConfig, instance);
        } catch (RuntimeException e) {
          problems.add("Instance " + instance.getInstanceName() + ": " + e.getMessage());
        }
      }
    }
    Map<String, ResourceConfig> resourceConfigs = state.getResourceConfigs();
    Map<String, ?> models = state.getStateModelDefs();
    // Other resources are the controller's business: it skips one it cannot compute and keeps its
    // replicas, and so do the engines. Only WAGED resources, which the WAGED rebalancer computes
    // together, must be well formed.
    for (IdealState idealState : waged.values()) {
      String resource = idealState.getResourceName();
      if (!models.containsKey(idealState.getStateModelDefRef())) {
        problems.add("Resource " + resource + " uses unknown state model "
            + idealState.getStateModelDefRef());
      }
      if (idealState.getPartitionSet().isEmpty()) {
        problems.add("Resource " + resource + " has no partitions in its ideal state");
      }
      for (String partition : idealState.getPartitionSet()) {
        try {
          WagedRebalanceUtil.fetchCapacityUsage(partition, resourceConfigs.get(resource), clusterConfig);
        } catch (RuntimeException e) {
          problems.add("Resource " + resource + " partition " + partition + ": " + e.getMessage());
          break;
        }
      }
    }
    return problems;
  }

  /**
   * Drops BUCKET_SIZE from ideal states, external views and current states: the engines read them
   * through Helix accessors, which would otherwise look for bucket znodes. Sources merge the buckets
   * first; a bucketized record that came without them is flagged, since its partitions are missing.
   */
  static void unbucketize(ClusterState state, Manifest manifest) {
    List<String> unmerged = new ArrayList<>();
    for (Map.Entry<String, ZNRecord> entry : state.getZnodes().entrySet()) {
      String path = entry.getKey();
      if (!path.startsWith(ClusterState.IDEALSTATES + "/") && !path.startsWith(ClusterState.EXTERNALVIEW + "/")
          && !path.contains("/CURRENTSTATES/")) {
        continue;
      }
      ZNRecord record = entry.getValue();
      String bucketSize = record.getSimpleFields().remove(BUCKET_SIZE);
      if (isPositive(bucketSize) && record.getMapFields().isEmpty() && record.getListFields().isEmpty()) {
        unmerged.add(path);
      }
    }
    if (!unmerged.isEmpty()) {
      manifest.addFidelity(Manifest.UNMERGED_BUCKETS);
      manifest.notes.add(unmerged.size() + " bucketized record(s) came without their bucket znodes, so their "
          + "partitions are missing: " + describe(unmerged));
    }
  }

  /**
   * Notes disabled resources: the controller keeps their replicas in the initial state, and the health
   * stats do not count them.
   */
  private static void noteDisabledResources(ClusterState state, Manifest manifest) {
    List<String> disabled = state.getSimulatedIdealStates().values().stream().filter(i -> !i.isEnabled())
        .map(IdealState::getResourceName).collect(java.util.stream.Collectors.toList());
    if (!disabled.isEmpty()) {
      manifest.notes.add(disabled.size() + " resource(s) disabled: the controller keeps their replicas in the "
          + "initial state, and the health stats (missing top states, under-replicated) skip them: "
          + describe(disabled));
    }
  }

  private static boolean isPositive(String number) {
    try {
      return number != null && Integer.parseInt(number.trim()) > 0;
    } catch (NumberFormatException e) {
      return false;
    }
  }

  /** @return the first few items, and how many more */
  static String describe(java.util.Collection<String> items) {
    List<String> list = new ArrayList<>(items);
    int shown = Math.min(5, list.size());
    return String.join(", ", list.subList(0, shown)) + (list.size() > shown ? " and " + (list.size() - shown)
        + " more" : "");
  }
}
