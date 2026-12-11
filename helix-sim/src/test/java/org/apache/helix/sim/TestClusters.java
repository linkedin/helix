package org.apache.helix.sim;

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
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.helix.controller.rebalancer.waged.WagedRebalancer;
import org.apache.helix.model.BuiltInStateModelDefinitions;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.sim.cluster.ClusterState;

/** Small clusters for tests: generated specs and a hand-built one. */
public final class TestClusters {
  private TestClusters() {
  }

  /**
   * @param nodes instances, spread over 3 zones
   * @param resources resources of {@code partitions} partitions and 3 replicas each
   */
  public static Map<String, Object> spec(String name, int nodes, int resources, int partitions,
      boolean delay) {
    Map<String, Object> cluster = new LinkedHashMap<>();
    cluster.put("name", name);
    cluster.put("capacityKeys", Arrays.asList("CU", "DISK", "PARTCOUNT"));
    cluster.put("instanceCapacity", map("CU", 10000, "DISK", 100000, "PARTCOUNT", 500));
    cluster.put("defaultPartitionWeight", map("CU", 10, "DISK", 100, "PARTCOUNT", 1));
    cluster.put("rebalancePreference", map("EVENNESS", 1, "LESS_MOVEMENT", 2));
    if (delay) {
      cluster.put("delayRebalance", map("enabled", true, "time", "1h"));
    }
    Map<String, Object> instances = new LinkedHashMap<>();
    instances.put("count", nodes);
    instances.put("prefix", "node");
    instances.put("zones", 3);
    Map<String, Object> resource = new LinkedHashMap<>();
    resource.put("count", resources);
    resource.put("prefix", "db");
    resource.put("partitions", partitions);
    resource.put("replicas", 3);
    resource.put("stateModel", "MasterSlave");
    resource.put("weights", map("CU", "lognormal(40, 0.8)", "DISK", "uniform(100, 2000)", "PARTCOUNT", 1));
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("cluster", cluster);
    spec.put("instances", Collections.singletonList(instances));
    spec.put("resources", Collections.singletonList(resource));
    spec.put("seed", 11);
    return spec;
  }

  /**
   * A cluster with no capacity keys: {@code nodes} instances over 3 zones, a one-hour delay window if
   * {@code delay}, and the given resource specs (each a map with rebalancer, stateModel, ...).
   */
  @SafeVarargs
  public static Map<String, Object> rebalancerSpec(String name, int nodes, boolean delay,
      Map<String, Object>... resources) {
    Map<String, Object> cluster = new LinkedHashMap<>();
    cluster.put("name", name);
    if (delay) {
      cluster.put("delayRebalance", map("enabled", true, "time", "1h"));
    }
    Map<String, Object> spec = new LinkedHashMap<>();
    spec.put("cluster", cluster);
    spec.put("instances", Collections.singletonList(map("count", nodes, "prefix", "node", "zones", 3)));
    spec.put("resources", new ArrayList<>(Arrays.asList(resources)));
    spec.put("seed", 11);
    return spec;
  }

  /**
   * A cluster built by hand, with no placement: live instances n0 to n3 (CU capacity 100), the WAGED
   * resource db (MasterSlave, 2 replicas, partitions db_0 to db_2 weighing 10, 20 and 30 CU) and the
   * SEMI_AUTO resource semi (OnlineOffline, partition semi_0 on n2).
   */
  public static ClusterState tiny(String name) throws IOException {
    ClusterState state = new ClusterState(name);
    ClusterConfig config = new ClusterConfig(name);
    config.setInstanceCapacityKeys(Collections.singletonList("CU"));
    config.setDefaultInstanceCapacityMap(Collections.singletonMap("CU", 100));
    config.setDefaultPartitionWeightMap(Collections.singletonMap("CU", 1));
    state.setClusterConfig(config);
    for (int i = 0; i < 4; i++) {
      state.putInstanceConfig(new InstanceConfig("n" + i));
      LiveInstance live = new LiveInstance("n" + i);
      live.setSessionId("session" + i);
      state.putLiveInstance(live);
    }
    IdealState db = new IdealState("db");
    db.setRebalanceMode(IdealState.RebalanceMode.FULL_AUTO);
    db.setRebalancerClassName(WagedRebalancer.class.getName());
    db.setStateModelDefRef("MasterSlave");
    db.setReplicas("2");
    db.setNumPartitions(3);
    Map<String, Map<String, Integer>> weights = new TreeMap<>();
    weights.put(ResourceConfig.DEFAULT_PARTITION_KEY, Collections.singletonMap("CU", 10));
    for (int p = 0; p < 3; p++) {
      db.setPreferenceList("db_" + p, new ArrayList<>());
      weights.put("db_" + p, Collections.singletonMap("CU", 10 * (p + 1)));
    }
    state.put(ClusterState.idealStatePath("db"), db.getRecord());
    ResourceConfig resourceConfig = new ResourceConfig("db");
    resourceConfig.setPartitionCapacityMap(weights);
    state.put(ClusterState.resourceConfigPath("db"), resourceConfig.getRecord());
    IdealState semi = new IdealState("semi");
    semi.setRebalanceMode(IdealState.RebalanceMode.SEMI_AUTO);
    semi.setStateModelDefRef("OnlineOffline");
    semi.setReplicas("1");
    semi.setNumPartitions(1);
    semi.setPreferenceList("semi_0", Collections.singletonList("n2"));
    state.put(ClusterState.idealStatePath("semi"), semi.getRecord());
    state.put(ClusterState.stateModelDefPath("MasterSlave"),
        BuiltInStateModelDefinitions.MasterSlave.getStateModelDefinition().getRecord());
    state.put(ClusterState.stateModelDefPath("OnlineOffline"),
        BuiltInStateModelDefinitions.OnlineOffline.getStateModelDefinition().getRecord());
    return state;
  }

  /** Puts one replica into a layout: resource -> partition -> instance -> state. */
  public static void place(Map<String, Map<String, Map<String, String>>> layout, String resource,
      String partition, String instance, String state) {
    layout.computeIfAbsent(resource, r -> new TreeMap<>()).computeIfAbsent(partition, p -> new TreeMap<>())
        .put(instance, state);
  }

  public static Map<String, Object> map(Object... keyValues) {
    Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      map.put((String) keyValues[i], keyValues[i + 1]);
    }
    return map;
  }

  public static List<Object> list(Object... values) {
    return new ArrayList<>(Arrays.asList(values));
  }
}
