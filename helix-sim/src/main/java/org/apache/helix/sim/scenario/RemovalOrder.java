package org.apache.helix.sim.scenario;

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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.stats.NodeStats;

/**
 * The order in which instances are taken out of a cluster. Loads are all-replica utilization on the
 * focus key, so "least loaded" means the instance whose replicas are cheapest to move. On a cluster
 * whose resources keep to instance group tags, each tag group is ordered on its own and the groups
 * are interleaved by their headroom (see {@link #tagGroups}), so one tight group does not end a
 * removal while the others still have room.
 */
public final class RemovalOrder {
  /** How to pick the next instance to remove. */
  public enum Strategy {
    /**
     * Keep fault zones (maintenance zones) even: take the next instance from the zone that stays least
     * utilized without it (its load over the capacity it has left, on its tightest capacity key). With
     * equal instances this is the zone with the most instances left. Within a zone, the smallest
     * instance goes first, then the least loaded.
     */
    MZ_BALANCED,
    /**
     * Worst case for zone spread: take the next instance from the zone that is most utilized without
     * it, the largest and most loaded instance first. Removals pile up in the tightest (usually the
     * smallest) zone until it is empty, then move on; the largest zones stay whole, which is also the
     * worst case for surviving the loss of a zone.
     */
    MZ_TIGHTEST,
    /** One zone at a time: empty the largest zone first (least loaded first), then the next. */
    MZ_SINGLE,
    /**
     * Best case for surviving the loss of a zone, for when the removal can choose its instances: take
     * the next instance from the zone with the most capacity left on the focus key, so the largest
     * zones shrink first and the zones end up as even as possible. Losing the largest zone then costs
     * the least. Ties go to the zone that stays least utilized. Within a zone, the smallest instance
     * goes first, then the least loaded.
     */
    MZ_FLATTEN,
    /** Least loaded first, ignoring zones. */
    LEAST_LOADED,
    /** Most loaded first, ignoring zones. */
    MOST_LOADED,
    /** Seeded random order. */
    RANDOM,
    /** Instance name order. */
    NAME;

    public static Strategy parse(String text) {
      try {
        return valueOf(text.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Unknown removal strategy '" + text
            + "'; use mz-balanced, mz-tightest, mz-flatten, mz-single, least-loaded, most-loaded, random or name");
      }
    }

    public String label() {
      return name().toLowerCase(Locale.ROOT).replace('_', '-');
    }
  }

  private static final String NO_ZONE = "(none)";

  /** Zone names in natural order, numbers by value: 2 before 10. */
  public static final Comparator<String> ZONE_ORDER = RemovalOrder::compareNatural;

  private RemovalOrder() {
  }

  /**
   * @param candidates instances that may be removed
   * @param nodes per-instance loads and zones
   * @param key the capacity key loads are measured on
   * @return every candidate, in removal order
   */
  public static List<String> order(Strategy strategy, Collection<String> candidates, Map<String, NodeStats> nodes,
      String key, Random random) {
    return order(strategy, candidates, nodes, key, random, Collections.emptyList());
  }

  /**
   * @param staying instances that stay: never removed, but their capacity and load count toward their
   *        zone and group (for example instances brought back up after a maintenance)
   * @param groups instance to its tag group ({@link #tagGroups}); with two or more groups among the
   *        candidates, each group is ordered by the strategy on its own, and every step takes the next
   *        instance of the group that stays least utilized without it (most utilized for mz-tightest
   *        and most-loaded). mz-single and mz-flatten are about zones as a whole (one zone at a time,
   *        largest zones first), so they ignore groups, as do random and name
   * @return every candidate, in removal order
   */
  public static List<String> order(Strategy strategy, Collection<String> candidates, Map<String, NodeStats> nodes,
      String key, Random random, Collection<String> staying, Map<String, String> groups) {
    Map<String, List<String>> byGroup = new TreeMap<>();
    candidates.forEach(i -> byGroup.computeIfAbsent(groups.getOrDefault(i, ""), g -> new ArrayList<>()).add(i));
    if (byGroup.size() < 2 || strategy == Strategy.NAME || strategy == Strategy.RANDOM
        || strategy == Strategy.MZ_SINGLE || strategy == Strategy.MZ_FLATTEN) {
      return order(strategy, candidates, nodes, key, random, staying);
    }
    boolean tightest = strategy == Strategy.MZ_TIGHTEST || strategy == Strategy.MOST_LOADED;
    Map<String, LinkedList<String>> remaining = new TreeMap<>();
    Map<String, Map<String, Long>> groupCapacity = new TreeMap<>();
    Map<String, Map<String, Long>> groupLoad = new TreeMap<>();
    byGroup.forEach((group, members) -> {
      List<String> stayingHere = new ArrayList<>();
      staying.forEach(i -> {
        if (groups.getOrDefault(i, "").equals(group)) {
          stayingHere.add(i);
        }
      });
      remaining.put(group, new LinkedList<>(order(strategy, members, nodes, key, random, stayingHere)));
      Map<String, Long> cap = new TreeMap<>();
      Map<String, Long> load = new TreeMap<>();
      List<String> counted = new ArrayList<>(members);
      counted.addAll(stayingHere);
      for (String instance : counted) {
        NodeStats node = nodes.get(instance);
        if (node != null) {
          node.capacity.forEach((k, v) -> cap.merge(k, (long) v, Long::sum));
          node.allLoad.forEach((k, v) -> load.merge(k, v, Long::sum));
        }
      }
      groupCapacity.put(group, cap);
      groupLoad.put(group, load);
    });
    List<String> result = new ArrayList<>();
    while (result.size() < candidates.size()) {
      String best = null;
      double bestUtil = 0;
      for (Map.Entry<String, LinkedList<String>> group : remaining.entrySet()) {
        if (group.getValue().isEmpty()) {
          continue;
        }
        // A group's replicas stay in the group, so its load stays while its capacity shrinks.
        double util = utilizationWithout(groupCapacity.get(group.getKey()), groupLoad.get(group.getKey()),
            nodes.get(group.getValue().getFirst()));
        int cmp = best == null ? -1 : tightest ? Double.compare(bestUtil, util) : Double.compare(util, bestUtil);
        if (cmp == 0) {
          cmp = tightest ? Integer.compare(group.getValue().size(), remaining.get(best).size())
              : Integer.compare(remaining.get(best).size(), group.getValue().size());
        }
        if (cmp < 0) {
          best = group.getKey();
          bestUtil = util;
        }
      }
      String instance = remaining.get(best).removeFirst();
      NodeStats node = nodes.get(instance);
      if (node != null) {
        String group = best;
        node.capacity.forEach((k, v) -> groupCapacity.get(group).merge(k, (long) -v, Long::sum));
      }
      result.add(instance);
    }
    return result;
  }

  /**
   * @return instance to tag group when resources keep to instance group tags: an instance's group is
   *         the set of those tags it carries ("" for none); empty when no resource has a tag
   */
  public static Map<String, String> tagGroups(ClusterState state) {
    Set<String> used = new TreeSet<>();
    for (IdealState idealState : state.getIdealStates().values()) {
      if (idealState.getInstanceGroupTag() != null) {
        used.add(idealState.getInstanceGroupTag());
      }
    }
    Map<String, String> groups = new TreeMap<>();
    if (used.isEmpty()) {
      return groups;
    }
    for (Map.Entry<String, InstanceConfig> entry : state.getInstanceConfigs().entrySet()) {
      Set<String> tags = new TreeSet<>(entry.getValue().getTags());
      tags.retainAll(used);
      groups.put(entry.getKey(), String.join("+", tags));
    }
    return groups;
  }

  /**
   * @param staying instances that stay: never removed, but their capacity and load count toward their
   *        zone (for example instances brought back up after a maintenance)
   * @return every candidate, in removal order
   */
  public static List<String> order(Strategy strategy, Collection<String> candidates, Map<String, NodeStats> nodes,
      String key, Random random, Collection<String> staying) {
    List<String> list = new ArrayList<>(candidates);
    Comparator<String> leastLoaded = Comparator.comparingDouble((String i) -> load(nodes, i, key))
        .thenComparing(Comparator.naturalOrder());
    Comparator<String> mostLoaded = Comparator.comparingDouble((String i) -> -load(nodes, i, key))
        .thenComparing(Comparator.naturalOrder());
    switch (strategy) {
      case NAME:
        Collections.sort(list);
        return list;
      case RANDOM:
        Collections.sort(list);
        Collections.shuffle(list, random);
        return list;
      case LEAST_LOADED:
        list.sort(leastLoaded);
        return list;
      case MOST_LOADED:
        list.sort(mostLoaded);
        return list;
      case MZ_SINGLE: {
        Map<String, List<String>> zones = byZone(list, nodes, leastLoaded);
        List<String> names = new ArrayList<>(zones.keySet());
        names.sort(Comparator.comparingInt((String z) -> -zones.get(z).size()).thenComparing(ZONE_ORDER));
        List<String> result = new ArrayList<>();
        names.forEach(z -> result.addAll(zones.get(z)));
        return result;
      }
      case MZ_BALANCED:
        return byZoneUtilization(list, nodes, key, false,
            Comparator.comparingLong((String i) -> capacity(nodes, i, key)).thenComparing(leastLoaded), leastLoaded,
            staying);
      case MZ_TIGHTEST:
        return byZoneUtilization(list, nodes, key, true,
            Comparator.comparingLong((String i) -> -capacity(nodes, i, key)).thenComparing(mostLoaded), mostLoaded,
            staying);
      case MZ_FLATTEN:
        return byLargestZone(list, nodes, key,
            Comparator.comparingLong((String i) -> capacity(nodes, i, key)).thenComparing(leastLoaded), staying);
      default:
        throw new IllegalStateException(strategy.name());
    }
  }

  /**
   * Orders instances zone by zone, always taking the next instance from the zone with the most capacity
   * left on {@code key} (the zone a zone-loss check would take out). Ties go to the zone that stays least
   * utilized without the instance, then to the zone with more instances left, then by zone name.
   */
  private static List<String> byLargestZone(List<String> list, Map<String, NodeStats> nodes, String key,
      Comparator<String> withinZone, Collection<String> staying) {
    Map<String, List<String>> zones = byZone(list, nodes, withinZone);
    Map<String, LinkedList<String>> remaining = new TreeMap<>(ZONE_ORDER);
    Map<String, Map<String, Long>> zoneCapacity = new TreeMap<>(ZONE_ORDER);
    Map<String, Map<String, Long>> zoneLoad = new TreeMap<>(ZONE_ORDER);
    zones.forEach((zone, members) -> {
      remaining.put(zone, new LinkedList<>(members));
      zoneCapacity.put(zone, new TreeMap<>());
      zoneLoad.put(zone, new TreeMap<>());
    });
    List<String> counted = new ArrayList<>(list);
    counted.addAll(staying);
    for (String instance : counted) {
      NodeStats node = nodes.get(instance);
      String zone = zone(nodes, instance);
      if (node == null || !zoneCapacity.containsKey(zone)) {
        continue;
      }
      node.capacity.forEach((k, v) -> zoneCapacity.get(zone).merge(k, (long) v, Long::sum));
      node.allLoad.forEach((k, v) -> zoneLoad.get(zone).merge(k, v, Long::sum));
    }
    List<String> result = new ArrayList<>();
    while (result.size() < list.size()) {
      String best = null;
      for (Map.Entry<String, LinkedList<String>> zone : remaining.entrySet()) {
        if (zone.getValue().isEmpty()) {
          continue;
        }
        int cmp = best == null ? -1 : Long.compare(onKey(zoneCapacity.get(best), key),
            onKey(zoneCapacity.get(zone.getKey()), key));
        if (cmp == 0) {
          cmp = Double.compare(
              utilizationWithout(zoneCapacity.get(zone.getKey()), zoneLoad.get(zone.getKey()),
                  nodes.get(zone.getValue().getFirst())),
              utilizationWithout(zoneCapacity.get(best), zoneLoad.get(best),
                  nodes.get(remaining.get(best).getFirst())));
        }
        if (cmp == 0) {
          cmp = Integer.compare(remaining.get(best).size(), zone.getValue().size());
        }
        if (cmp < 0) {
          best = zone.getKey();
        }
      }
      String instance = remaining.get(best).removeFirst();
      NodeStats node = nodes.get(instance);
      if (node != null) {
        node.capacity.forEach((k, v) -> zoneCapacity.get(zone(nodes, instance)).merge(k, (long) -v, Long::sum));
      }
      result.add(instance);
    }
    return result;
  }

  /**
   * Orders instances zone by zone. Each step looks at every zone's next instance and the zone's
   * utilization (load over the capacity it has left, on its tightest key) once that instance is gone,
   * and takes the lowest (balanced) or the highest (tightest). Ties go to the zone with more
   * instances left (balanced) or fewer (tightest), then by {@code tieBreak} on the candidates.
   */
  private static List<String> byZoneUtilization(List<String> list, Map<String, NodeStats> nodes, String key,
      boolean tightest, Comparator<String> withinZone, Comparator<String> tieBreak, Collection<String> staying) {
    Map<String, List<String>> zones = byZone(list, nodes, withinZone);
    Map<String, LinkedList<String>> remaining = new TreeMap<>(ZONE_ORDER);
    Map<String, Map<String, Long>> zoneCapacity = new TreeMap<>(ZONE_ORDER);
    Map<String, Map<String, Long>> zoneLoad = new TreeMap<>(ZONE_ORDER);
    zones.forEach((zone, members) -> {
      remaining.put(zone, new LinkedList<>(members));
      Map<String, Long> cap = new TreeMap<>();
      Map<String, Long> load = new TreeMap<>();
      for (String instance : members) {
        NodeStats node = nodes.get(instance);
        if (node != null) {
          node.capacity.forEach((k, v) -> cap.merge(k, (long) v, Long::sum));
          node.allLoad.forEach((k, v) -> load.merge(k, v, Long::sum));
        }
      }
      zoneCapacity.put(zone, cap);
      zoneLoad.put(zone, load);
    });
    for (String instance : staying) {
      NodeStats node = nodes.get(instance);
      String zone = zone(nodes, instance);
      if (node == null || !zoneCapacity.containsKey(zone)) {
        continue;
      }
      node.capacity.forEach((k, v) -> zoneCapacity.get(zone).merge(k, (long) v, Long::sum));
      node.allLoad.forEach((k, v) -> zoneLoad.get(zone).merge(k, v, Long::sum));
    }
    List<String> result = new ArrayList<>();
    while (result.size() < list.size()) {
      String best = null;
      double bestUtil = 0;
      for (Map.Entry<String, LinkedList<String>> zone : remaining.entrySet()) {
        if (zone.getValue().isEmpty()) {
          continue;
        }
        double util = utilizationWithout(zoneCapacity.get(zone.getKey()), zoneLoad.get(zone.getKey()),
            nodes.get(zone.getValue().getFirst()));
        int cmp = best == null ? -1 : tightest ? Double.compare(bestUtil, util) : Double.compare(util, bestUtil);
        if (cmp == 0) {
          cmp = tightest ? Integer.compare(zone.getValue().size(), remaining.get(best).size())
              : Integer.compare(remaining.get(best).size(), zone.getValue().size());
        }
        if (cmp == 0) {
          cmp = tieBreak.compare(zone.getValue().getFirst(), remaining.get(best).getFirst());
        }
        if (cmp < 0) {
          best = zone.getKey();
          bestUtil = util;
        }
      }
      String instance = remaining.get(best).removeFirst();
      NodeStats node = nodes.get(instance);
      if (node != null) {
        node.capacity.forEach((k, v) -> zoneCapacity.get(zone(nodes, instance)).merge(k, (long) -v, Long::sum));
      }
      result.add(instance);
    }
    return result;
  }

  /** @return the zone's highest load-to-capacity ratio over capacity keys once {@code node} is gone */
  private static double utilizationWithout(Map<String, Long> capacity, Map<String, Long> load, NodeStats node) {
    double worst = 0;
    for (Map.Entry<String, Long> entry : capacity.entrySet()) {
      long left = entry.getValue() - (node == null ? 0 : node.capacity.getOrDefault(entry.getKey(), 0));
      long used = load.getOrDefault(entry.getKey(), 0L);
      if (used == 0) {
        continue;
      }
      worst = Math.max(worst, left <= 0 ? Double.MAX_VALUE : used / (double) left);
    }
    return worst;
  }

  private static long capacity(Map<String, NodeStats> nodes, String instance, String key) {
    NodeStats node = nodes.get(instance);
    return node == null || key == null ? 0 : node.capacity.getOrDefault(key, 0);
  }

  /** @return the value on {@code key}; 0 without a key (a cluster with no capacity keys) */
  private static long onKey(Map<String, Long> values, String key) {
    return key == null ? 0L : values.getOrDefault(key, 0L);
  }

  static int compareNatural(String a, String b) {
    int i = 0;
    int j = 0;
    while (i < a.length() && j < b.length()) {
      char ca = a.charAt(i);
      char cb = b.charAt(j);
      if (Character.isDigit(ca) && Character.isDigit(cb)) {
        int si = i;
        int sj = j;
        while (i < a.length() && Character.isDigit(a.charAt(i))) {
          i++;
        }
        while (j < b.length() && Character.isDigit(b.charAt(j))) {
          j++;
        }
        String na = a.substring(si, i).replaceFirst("^0+(?=.)", "");
        String nb = b.substring(sj, j).replaceFirst("^0+(?=.)", "");
        int cmp = na.length() != nb.length() ? Integer.compare(na.length(), nb.length()) : na.compareTo(nb);
        if (cmp != 0) {
          return cmp;
        }
      } else {
        if (ca != cb) {
          return Character.compare(ca, cb);
        }
        i++;
        j++;
      }
    }
    int cmp = Integer.compare(a.length() - i, b.length() - j);
    return cmp != 0 ? cmp : a.compareTo(b);
  }

  private static Map<String, List<String>> byZone(List<String> instances, Map<String, NodeStats> nodes,
      Comparator<String> order) {
    Map<String, List<String>> zones = new TreeMap<>(ZONE_ORDER);
    for (String instance : instances) {
      zones.computeIfAbsent(zone(nodes, instance), z -> new ArrayList<>()).add(instance);
    }
    zones.values().forEach(members -> members.sort(order));
    return zones;
  }

  public static String zone(Map<String, NodeStats> nodes, String instance) {
    NodeStats node = nodes.get(instance);
    return node == null || node.zone == null ? NO_ZONE : node.zone;
  }

  private static double load(Map<String, NodeStats> nodes, String instance, String key) {
    NodeStats node = nodes.get(instance);
    if (node == null) {
      return 0;
    }
    return key == null ? node.replicaCount : node.allUtil(key);
  }

  /** @return zone to number of instances, for a set of instances */
  public static Map<String, Integer> countByZone(Collection<String> instances, Map<String, NodeStats> nodes) {
    Map<String, Integer> counts = new TreeMap<>(ZONE_ORDER);
    for (String instance : instances) {
      counts.merge(zone(nodes, instance), 1, Integer::sum);
    }
    return counts;
  }
}
