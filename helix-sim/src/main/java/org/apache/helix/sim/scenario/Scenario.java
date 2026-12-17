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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.helix.sim.engine.EngineSettings;
import org.apache.helix.sim.run.ExitCriteria;

/** A scenario: settings, variants, scheduled events, exit criteria and report options. */
public class Scenario {
  public String name = "scenario";
  public String description;
  /** True for scenarios that only make sense on WAGED resources (WAGED settings, forced passes). */
  public boolean requiresWaged;
  public String mode = "dry-run";
  public String focusKey;
  public long seed = 7;
  public EngineSettings settings = new EngineSettings();
  public Map<String, Object> clusterConfig = new LinkedHashMap<>();
  public LinkedHashMap<String, Variant> variants = new LinkedHashMap<>();
  public List<EventSpec> events = new ArrayList<>();
  public ExitCriteria exit = new ExitCriteria();
  public ReportSpec report = new ReportSpec();
  /** When set, the scenario is a scale-down search instead of a sequence of rounds. */
  public SearchSpec search;
  /** The scenario as written, for the report. */
  public Map<String, Object> source = new LinkedHashMap<>();

  /** @return the last round with a scheduled event, or 0 */
  public int lastEventRound() {
    int last = 0;
    for (EventSpec event : events) {
      last = Math.max(last, event.lastRound());
    }
    return last;
  }

  /** One way to run the scenario. Unset fields keep the scenario's settings. */
  public static class Variant {
    public String name;
    public Map<String, Float> constraintWeights = new LinkedHashMap<>();
    public Map<String, Object> clusterConfig = new LinkedHashMap<>();
    public EngineSettings.Pass pass;
    public EngineSettings.ActiveNodes activeNodes;
    public EngineSettings.FirstRound firstRound;
    /** Removal order for a scale-down search; overrides the scenario's. */
    public RemovalOrder.Strategy searchStrategy;
    /** Zone-loss check for a scale-down search (largest, every or none); overrides the scenario's. */
    public String zoneLoss;
    /** Zone-outage check for a scale-down search (largest, every or none); overrides the scenario's. */
    public String zoneOutage;
    /** When a zone outage counts as survived; overrides the scenario's. */
    public org.apache.helix.sim.run.Condition outageFeasibleIf;
    /** What a scale-down search does with disabled and offline instances; overrides the scenario's. */
    public String nonServing;
    /** Seed for random choices, such as a random removal order; overrides the scenario's. */
    public Long seed;
    /** For a scale-down search: resize the default instance capacity to the instances left. */
    public CapacityScaling scaleCapacity;
    /** For a scale-down search: capacity key to the percent held back from WAGED; overrides the scenario's. */
    public Map<String, Double> reserve;
    public Map<String, Object> source = new LinkedHashMap<>();

    public EngineSettings apply(EngineSettings base) {
      EngineSettings settings = base.copy();
      settings.constraintWeights.putAll(constraintWeights);
      if (pass != null) {
        settings.pass = pass;
      }
      if (activeNodes != null) {
        settings.activeNodes = activeNodes;
      }
      if (firstRound != null) {
        settings.firstRound = firstRound;
      }
      return settings;
    }
  }

  /**
   * Resizes one capacity key with every scale-down probe, the way an operator recomputes it when
   * instances go: before removing k instances, the default instance capacity of the key becomes
   * max(min, floor(factor x total required / instances left)). Instance configs that set the key
   * themselves keep their value.
   */
  public static class CapacityScaling {
    public String key = "CU";
    public double factor;
    public long min;

    /** @return the capacity per instance for the given total requirement and instances left */
    public long capacity(long required, int instancesLeft) {
      return Math.max(min, (long) Math.floor(factor * required / Math.max(1, instancesLeft)));
    }

    @Override
    public String toString() {
      return key + " = max(" + min + ", " + factor + " x required / instances left)";
    }
  }

  /**
   * A scale-down search: the largest number of serving instances that can be removed, in a given
   * order, while WAGED still places every replica.
   */
  public static class SearchSpec {
    /**
     * No rebalance failure, and WAGED's assignment places every replica on an instance within capacity
     * with zones kept apart; ".added" counts only problems the probe that removes nothing did not have.
     */
    public static final String DEFAULT_FEASIBLE = "rebalanceFailures == 0 and evacuationStuck == 0"
        + " and unplacedReplicas.added == 0 and overCapacityInstances.added == 0 and zoneConflicts.added == 0";
    public RemovalOrder.Strategy strategy = RemovalOrder.Strategy.MZ_BALANCED;
    /** The instances to remove, in this order, instead of a removal strategy; null to use the strategy. */
    public List<String> nodes;
    /**
     * Capacity key to the percent of every instance's capacity held back from WAGED, so the answer keeps
     * that headroom: WAGED places against the capacity left, not the full one.
     */
    public Map<String, Double> reserve = new LinkedHashMap<>();
    /**
     * Remove instances the way a scale-down does: the EVACUATE operation, which keeps the old replicas
     * serving until their replacements are up, then removal once the instances hold nothing. False
     * deletes them at once, which is faster and gives the same placement answer.
     */
    public boolean evacuate = true;
    /** Most controller rounds an evacuation may take before it counts as stuck. */
    public int maxEvacuationRounds = 20;
    /** binary (fewest probes, assumes removing more never helps) or linear (every step from 0). */
    public String method = "binary";
    public int step = 1;
    /** Upper bound on instances to remove; default every serving instance. */
    public Integer max;
    public org.apache.helix.sim.run.Condition feasibleIf =
        org.apache.helix.sim.run.Condition.parse(DEFAULT_FEASIBLE);
    /** The search fails when fewer instances than this can be removed. */
    public Integer requireAtLeast;
    /**
     * What to do with disabled and offline instances in every probe, before the search's own removals:
     * "keep" them as WAGED sees them (their capacity counts for the baseline, and they stay active
     * while within the delay window), "remove" them (gone for good), "revive" them (back up and
     * enabled, as after a maintenance that ends), or "window": revive those WAGED still assigns
     * replicas to (down within the delay window) and remove the rest (down longer).
     */
    public String nonServing = "keep";
    /**
     * Also require that the cluster survives losing a whole fault zone after the removal (as if the
     * zone stayed down past the delay window): "largest" checks the zone with the most capacity,
     * "every" checks each zone, "none" skips the check.
     */
    public String zoneLoss = "none";
    /**
     * Also require that the cluster rides out a whole fault zone going offline after the removal and
     * coming back within the delay window: "largest" checks the zone with the most capacity, "every"
     * checks each zone, "none" skips the check.
     */
    public String zoneOutage = "none";
    /**
     * Default for {@link #outageFeasibleIf}: every partition keeps its minimum active replicas serving
     * (for example 2 of 3), adding temporary replicas where WAGED must.
     */
    public static final String DEFAULT_OUTAGE_FEASIBLE = "belowMinActive.added == 0 and noLiveReplica.added == 0";
    /** A looser outage condition: every partition keeps a replica up, so it keeps serving. */
    public static final String SERVING_OUTAGE_FEASIBLE = "noLiveReplica.added == 0";

    /** @return a short name for an outage condition: min-active, serving, or custom */
    public static String outageCriterion(org.apache.helix.sim.run.Condition condition) {
      String text = condition.toString();
      return text.equals(DEFAULT_OUTAGE_FEASIBLE) ? "min-active"
          : text.equals(SERVING_OUTAGE_FEASIBLE) ? "serving" : "custom";
    }
    /**
     * When a zone outage counts as survived: by default every partition keeps its minimum active replicas
     * on instances that are up. Add {@code rebalanceFailures == 0} to also require that WAGED does not fail.
     */
    public org.apache.helix.sim.run.Condition outageFeasibleIf =
        org.apache.helix.sim.run.Condition.parse(DEFAULT_OUTAGE_FEASIBLE);

    public Map<String, Object> describe() {
      Map<String, Object> map = new LinkedHashMap<>();
      map.put("strategy", nodes != null ? "list" : strategy.label());
      if (nodes != null) {
        map.put("nodes", nodes);
      }
      if (!reserve.isEmpty()) {
        map.put("reserve", reserve);
      }
      map.put("removeAs", evacuate ? "evacuate" : "delete");
      if (evacuate) {
        map.put("maxEvacuationRounds", maxEvacuationRounds);
      }
      map.put("method", method);
      if ("linear".equals(method)) {
        map.put("step", step);
      }
      if (max != null) {
        map.put("max", max);
      }
      map.put("feasibleIf", feasibleIf.toString());
      map.put("nonServing", nonServing);
      map.put("tolerateZoneLoss", zoneLoss);
      map.put("tolerateZoneOutage", zoneOutage);
      if (!"none".equals(zoneOutage)) {
        map.put("outageFeasibleIf", outageFeasibleIf.toString());
      }
      if (requireAtLeast != null) {
        map.put("requireAtLeast", requireAtLeast);
      }
      return map;
    }
  }

  /** Report options. */
  public static class ReportSpec {
    public List<String> formats = new ArrayList<>(java.util.Arrays.asList("md", "html"));
    /** Stats shown in the per-round table; empty means the default set. */
    public List<String> stats = new ArrayList<>();
    /** Rounds with a per-node CSV: start, end, all or none. */
    public List<String> perNode = new ArrayList<>(java.util.Arrays.asList("start", "end"));
    public int top = 10;
    /**
     * The busiest node's utilization limit in percent: the summary marks the busiest node against it.
     * Null for none: the summary then reports the busiest node without a status.
     */
    public Double capacityLimit;
  }
}
