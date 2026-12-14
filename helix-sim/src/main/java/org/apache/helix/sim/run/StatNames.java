package org.apache.helix.sim.run;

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
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * The stats a condition can read. A comparison with a stat that is not reported is false, so a
 * misspelled name in failIf would never fail and one in feasibleIf would never block: conditions are
 * checked against these names before anything runs. {@code <key>} stands for a capacity key of the
 * cluster.
 */
public final class StatNames {
  /** What the stats collector reports, for a round and for a scale-down probe alike. */
  public static final List<String> COLLECTOR = Collections.unmodifiableList(Arrays.asList(
      "nodes.serving", "nodes.total", "capacity.<key>", "load.top.<key>", "load.all.<key>", "required.all.<key>",
      "util.top.<key>", "util.all.<key>", "util.required.<key>", "exposure.<key>", "skew.top.<key>",
      "skew.all.<key>", "cv.top.<key>", "cv.all.<key>", "maxUtil.top.<key>", "maxUtil.all.<key>", "skew.topCount",
      "skew.replicaCount", "floor.top.<key>", "peak.top.<key>", "drift.baseline", "yardstick.targetKey",
      "yardstick.misrated", "yardstick.misratedShare", "violations.capacity", "missingTopState", "underReplicated",
      "moves.replicas", "moves.topState", "moves.kept", "moves.roleSwap", "moves.toNonHolder"));

  /** Stats of every round: the collector's and the runner's ({@code until} and {@code failIf}). */
  public static final List<String> ROUND = concat(COLLECTOR, Arrays.asList(
      "moves.cumulative", "round", "passes.global", "passes.partial", "rebalanceFailures", "maintenance",
      "time.roundMs", "simTime.hours"));

  /**
   * Stats of a scale-down probe when {@code feasibleIf} judges it: the collector's and the probe's own.
   * The evacuation stats are there when the search evacuates (all 0 for the probe that removes nothing),
   * {@code evacuation.drainBlockers} when it got stuck. Stats added after the judgement ({@code search.k},
   * {@code capacity.resized.<key>}, the outage summary) are not.
   */
  public static final List<String> PROBE = concat(COLLECTOR, Arrays.asList(
      "rebalanceFailures", "passes.global", "passes.partial", "passes.overwrite", "rounds", "evacuationStuck",
      "evacuation.drainBlockers", "evacuation.rounds", "evacuation.batches", "evacuation.batchSize",
      "evacuation.operatorPlacedReplicas", "evacuation.waitedForDelayWindow", "evacuation.waitingOnDownInstances",
      "evacuation.maintenance", "inflight.maxUtil.all.<key>", "inflight.peak.<key>", "unplacedReplicas",
      "overCapacityInstances", "zoneConflicts", "replicasOnNonServing", "belowMinActive", "noLiveReplica",
      "zones.serving", "unplacedReplicas.added", "overCapacityInstances.added", "zoneConflicts.added",
      "belowMinActive.added", "noLiveReplica.added", "underReplicated.added", "missingTopState.added"));

  /** Stats of a zone outage check when {@code outageFeasibleIf} judges it: a probe's, and the outage's. */
  public static final List<String> OUTAGE = concat(PROBE, Arrays.asList(
      "outage.missingTopState", "outage.maxUtil.top.<key>", "outage.maintenance", "outage.rebalanceFailures"));

  private StatNames() {
  }

  /** @return the names {@code condition} reads that are none of {@code names} for the capacity keys */
  public static Set<String> unknown(Condition condition, Collection<String> names, Collection<String> keys) {
    Set<String> known = new TreeSet<>();
    for (String name : names) {
      if (name.contains("<key>")) {
        for (String key : keys) {
          known.add(name.replace("<key>", key));
        }
      } else {
        known.add(name);
      }
    }
    Set<String> unknown = new TreeSet<>(condition.stats());
    unknown.removeAll(known);
    return unknown;
  }

  private static List<String> concat(List<String> first, List<String> second) {
    List<String> all = new ArrayList<>(first);
    all.addAll(second);
    return Collections.unmodifiableList(all);
  }
}
