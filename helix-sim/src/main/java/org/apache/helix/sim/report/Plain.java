package org.apache.helix.sim.report;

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

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.helix.sim.cluster.Manifest;

/**
 * Plain words for people who run a service on Helix: labels for stat names, numbers to three
 * significant digits, and WAGED failures in terms of what stops a removal.
 */
final class Plain {
  private static final Map<String, String> LABELS = new LinkedHashMap<>();
  /** Stat prefix (before the capacity key) to its label; the key is appended. */
  private static final Map<String, String> KEYED = new LinkedHashMap<>();
  /** The fidelity flags worth a caveat in the summary, most important first. */
  static final Map<String, String> FIDELITY = new LinkedHashMap<>();

  static {
    LABELS.put("missingTopState", "Partitions without a leader");
    LABELS.put("underReplicated", "Partitions short of replicas");
    LABELS.put("moves.replicas", "Replicas moved");
    LABELS.put("moves.topState", "Leaders moved");
    LABELS.put("moves.cumulative", "Replicas moved, total");
    LABELS.put("moves.kept", "Leaders kept");
    LABELS.put("moves.roleSwap", "Leaders moved to a follower's node");
    LABELS.put("moves.toNonHolder", "Leaders moved to a new node");
    LABELS.put("skew.topCount", "Leader count balance");
    LABELS.put("skew.replicaCount", "Replica count balance");
    LABELS.put("nodes.serving", "Serving nodes");
    LABELS.put("nodes.total", "Nodes");
    LABELS.put("zones.serving", "Zones serving");
    LABELS.put("simTime.hours", "Simulated hours");
    LABELS.put("violations.capacity", "Nodes over capacity");
    LABELS.put("overCapacityInstances", "Nodes over capacity");
    LABELS.put("rebalanceFailures", "Rebalance failures");
    LABELS.put("passes.global", "Full recomputes");
    LABELS.put("passes.partial", "Incremental passes");
    LABELS.put("passes.overwrite", "Temporary-replica passes");
    LABELS.put("maintenance", "Maintenance mode");
    LABELS.put("drift.baseline", "Share off the WAGED baseline");
    LABELS.put("yardstick.misrated", "Nodes the leader score misrates");
    LABELS.put("yardstick.misratedShare", "Share of nodes the leader score misrates");
    LABELS.put("yardstick.targetKey", "Key the leader score reads");
    LABELS.put("unplacedReplicas", "Replicas with no node");
    LABELS.put("zoneConflicts", "Partitions with two replicas in a zone");
    LABELS.put("replicasOnNonServing", "Replicas on down nodes");
    LABELS.put("belowMinActive", "Partitions below min active replicas");
    LABELS.put("noLiveReplica", "Partitions with no replica up");
    LABELS.put("evacuation.rounds", "Evacuation rounds");
    LABELS.put("evacuationStuck", "Replicas stuck on evacuating nodes");
    LABELS.put("round", "Round");
    LABELS.put("rounds", "Controller rounds");
    LABELS.put("time.roundMs", "Round compute time, ms");

    KEYED.put("skew.top.", "Leader balance");
    KEYED.put("skew.all.", "Load balance");
    KEYED.put("maxUtil.all.", "Busiest node %");
    KEYED.put("maxUtil.top.", "Busiest node's leader load %");
    KEYED.put("util.required.", "Cluster use %");
    KEYED.put("util.all.", "Cluster use %");
    KEYED.put("util.top.", "Cluster leader load %");
    KEYED.put("capacity.", "Capacity");
    KEYED.put("required.all.", "Needed");
    KEYED.put("load.all.", "Load");
    KEYED.put("load.top.", "Leader load");
    KEYED.put("peak.top.", "Node with the most leader load");
    KEYED.put("floor.top.", "Best possible leader balance");
    KEYED.put("exposure.", "Exposure");
    KEYED.put("cv.all.", "Load spread (CV)");
    KEYED.put("cv.top.", "Leader load spread (CV)");
    KEYED.put("inflight.maxUtil.all.", "Busiest node while moving %");
    KEYED.put("outage.maxUtil.top.", "Busiest node's leader load in the outage %");

    FIDELITY.put(Manifest.CHANGED_DURING_COPY, "The cluster changed while it was copied, so parts of the copy are "
        + "from different moments.");
    FIDELITY.put(Manifest.UNMERGED_BUCKETS, "Some records came without all their parts, so some partitions are "
        + "missing from the copy (see Setup).");
    FIDELITY.put(Manifest.UNREADABLE_ZNODES, "Some records could not be read and were left out of the copy (see "
        + "Setup).");
    FIDELITY.put(Manifest.CURRENT_STATES_FROM_BEST_POSSIBLE, "The copy had no record of what each node serves; "
        + "it starts from WAGED's target instead.");
    FIDELITY.put(Manifest.NO_ASSIGNMENT_METADATA, "The copy had no saved WAGED assignment (usual for a copy "
        + "through helix-rest), so the first rounds start from what the nodes serve; movement can differ from "
        + "production.");
    FIDELITY.put(Manifest.CAPTURED_AT_UNKNOWN, "The capture time is unknown, so delay windows are counted from "
        + "now.");
    FIDELITY.put(Manifest.NO_PARTICIPANT_HISTORY, "When the down nodes went offline is unknown, so they count as "
        + "down for longer than the delay window.");
    FIDELITY.put(Manifest.SCALED, "The cluster was scaled down from the original, so balance can differ from it.");
  }

  private Plain() {
  }

  /** @return the plain label of a stat, such as "Leader balance, CU" for skew.top.CU */
  static String label(String stat) {
    if (stat.endsWith(".added")) {
      return label(stat.substring(0, stat.length() - ".added".length())) + ", added";
    }
    if (LABELS.containsKey(stat)) {
      return LABELS.get(stat);
    }
    for (Map.Entry<String, String> entry : KEYED.entrySet()) {
      if (stat.startsWith(entry.getKey())) {
        String key = stat.substring(entry.getKey().length());
        String label = entry.getValue();
        return label.endsWith(" %") ? label.substring(0, label.length() - 2) + ", " + key + " %"
            : label + ", " + key;
      }
    }
    return stat;
  }

  /** @return a number to three significant digits, whole numbers from 100 up, with thousands separators */
  static String num(Object value) {
    if (!(value instanceof Number)) {
      return value == null ? "" : value.toString();
    }
    double d = ((Number) value).doubleValue();
    if (Double.isNaN(d) || Double.isInfinite(d)) {
      return "";
    }
    if (Math.abs(d) >= 100 || d == Math.rint(d)) {
      return String.format(Locale.ROOT, "%,d", Math.round(d));
    }
    return new BigDecimal(d).round(new MathContext(3)).stripTrailingZeros().toPlainString();
  }

  /** @return a ratio such as a balance to three significant digits, keeping trailing zeros: 1.00, 1.42 */
  static String ratio(Object value) {
    if (!(value instanceof Number)) {
      return value == null ? "" : value.toString();
    }
    double d = ((Number) value).doubleValue();
    if (Double.isNaN(d) || Double.isInfinite(d)) {
      return "";
    }
    if (Math.abs(d) >= 100) {
      return num(d);
    }
    int magnitude = d == 0 ? 0 : (int) Math.floor(Math.log10(Math.abs(d)));
    return String.format(Locale.ROOT, "%." + Math.max(0, 2 - magnitude) + "f", d);
  }

  /** @return "zone 2" for a zone named by a number, the name otherwise */
  static String zone(String name) {
    return name.matches("\\d+") ? "zone " + name : name;
  }

  static String pct(Object value) {
    return value instanceof Number ? num(value) + "%" : "";
  }

  /** @return "1 partition" or "3 partitions" */
  static String count(long n, String noun) {
    return num(n) + " " + noun + (n == 1 ? "" : "s");
  }

  /** @return "a, b and c" */
  static String and(List<String> items) {
    if (items.size() <= 1) {
      return items.isEmpty() ? "" : items.get(0);
    }
    return String.join(", ", items.subList(0, items.size() - 1)) + " and " + items.get(items.size() - 1);
  }

  static String cut(String text, int max) {
    return text == null ? "" : text.length() <= max ? text : text.substring(0, max - 3).trim() + "...";
  }

  /** What stops a removal, in plain words. */
  static final class Cause {
    /** The condition it fails under, such as "with zone z00 down (5 nodes)"; empty when none. */
    String where = "";
    /** One clause: what goes wrong. */
    String plain;
    /** A few words for a tile or a table cell, such as "zone spread and capacity". */
    String brief;
  }

  private static final Pattern LOSS = Pattern.compile(
      "^(?:places every replica, but not after also losing zone|Even before any instance is removed, the cluster "
          + "cannot lose zone) (\\S+) \\((\\d+) instances\\): (.*)$", Pattern.DOTALL);
  private static final Pattern OUTAGE = Pattern.compile(
      "^(?:places every replica, but does not ride out an outage of zone|Even before any instance is removed, the "
          + "cluster does not ride out an outage of zone) (\\S+) \\((\\d+) instances\\) within the delay window: (.*)$",
      Pattern.DOTALL);
  private static final Pattern DEFICIT = Pattern.compile(
      "enough (\\S+) capacity for all partitions\\. Total capacity: (\\d+), Required: (\\d+)");
  private static final Pattern BLOCKED = Pattern.compile("blocked by ([A-Z_]+(?: \\+ [A-Z_]+)*)");
  private static final Pattern FAILED = Pattern.compile("FAILED_TO_CALCULATE/([A-Z_]+)");
  private static final Pattern DRAIN = Pattern.compile("^(\\d+) replica\\(s\\) cannot leave the evacuating instances");
  private static final Pattern STUCK = Pattern.compile(
      "the evacuation did not finish: (\\d+) replicas were still on the evacuating instances after (\\d+) controller rounds");
  private static final Pattern ZONES = Pattern.compile("^only (\\d+) fault zone\\(s\\) left for (\\d+) replicas");

  /** @return a probe's or a search's failure reason in plain words */
  static Cause cause(String reason) {
    Cause cause = new Cause();
    String text = reason == null ? "" : reason.trim();
    for (String prefix : new String[]{"WAGED cannot place every replica even before any instance is removed: ",
        "The cluster fails the feasibility condition even before any instance is removed: "}) {
      if (text.startsWith(prefix)) {
        text = text.substring(prefix.length());
      }
    }
    Matcher loss = LOSS.matcher(text);
    Matcher outage = OUTAGE.matcher(text);
    if (loss.matches()) {
      cause.where = "after also losing zone " + loss.group(1) + " (" + count(Long.parseLong(loss.group(2)), "node")
          + ")";
      text = loss.group(3);
    } else if (outage.matches()) {
      cause.where = "with zone " + outage.group(1) + " down (" + count(Long.parseLong(outage.group(2)), "node")
          + ", back within the delay window)";
      text = outage.group(3);
    }
    Matcher deficit = DEFICIT.matcher(text);
    Matcher blocked = BLOCKED.matcher(text);
    Matcher failed = FAILED.matcher(text);
    Matcher drain = DRAIN.matcher(text);
    Matcher stuck = STUCK.matcher(text);
    Matcher zones = ZONES.matcher(text);
    if (deficit.find()) {
      cause.plain = "not enough " + deficit.group(1) + ": the nodes left have " + num(Long.parseLong(deficit.group(2)))
          + " and the replicas need " + num(Long.parseLong(deficit.group(3)));
      cause.brief = "not enough " + deficit.group(1);
    } else if (text.contains("NO_CANDIDATE_NODE")) {
      String constraints = blocked.find() ? blocked.group(1) : "";
      boolean zone = constraints.contains("FAULT_ZONE");
      boolean capacity = constraints.contains("NODE_CAPACITY");
      if (zone && capacity) {
        cause.plain = "some partitions would have no node left that has room and does not already hold one of "
            + "their replicas (zone spread and capacity)";
        cause.brief = "zone spread and capacity";
      } else if (zone) {
        cause.plain = "some partitions would have no node left in a zone that does not already hold one of their "
            + "replicas (zone spread)";
        cause.brief = "zone spread";
      } else if (capacity) {
        cause.plain = "some replicas would fit on no node left (capacity)";
        cause.brief = "capacity";
      } else {
        cause.plain = "WAGED finds no node for some replicas" + (constraints.isEmpty() ? ""
            : " (blocked by " + constraints + ")");
        cause.brief = "no node for some replicas";
      }
    } else if (drain.find()) {
      cause.plain = count(Long.parseLong(drain.group(1)), "replica") + " in ERROR cannot leave the nodes being "
          + "removed; reset or drop them first";
      cause.brief = "replicas in ERROR";
    } else if (stuck.find()) {
      cause.plain = "the nodes do not finish draining: " + count(Long.parseLong(stuck.group(1)), "replica")
          + " were still on them after " + stuck.group(2) + " controller rounds";
      cause.brief = "nodes do not drain";
    } else if (zones.find()) {
      cause.plain = "only " + count(Long.parseLong(zones.group(1)), "zone") + " would be left for "
          + zones.group(2) + " replicas of each partition, and Helix puts at most one in a zone, so some replicas "
          + "would have no node";
      cause.brief = "too few zones left";
    } else if (failed.find()) {
      cause.plain = "WAGED cannot compute an assignment (" + failed.group(1) + ")";
      cause.brief = "WAGED fails (" + failed.group(1) + ")";
    } else if (text.startsWith("no rebalance failure, but the feasibility condition does not hold")) {
      int colon = text.indexOf(": ");
      cause.plain = "the requirement does not hold" + (colon > 0 ? ": " + nodes(text.substring(colon + 2)) : "");
      cause.brief = "requirement not met";
    } else {
      cause.plain = cut(nodes(text), 200);
      cause.brief = cut(nodes(text), 40);
    }
    return cause;
  }

  /** @return the text with Helix's "instance" in the reader's word, "node" */
  static String nodes(String text) {
    return text.replace("instances", "nodes").replace("instance", "node");
  }

  /** @return a variant's settings as the changes it makes, or "none" */
  static String changes(Map<String, Object> settings) {
    List<String> parts = new ArrayList<>();
    Object config = settings.get("clusterConfig");
    if (config instanceof List) {
      for (Object change : (List<?>) config) {
        parts.add(String.valueOf(change));
      }
    }
    Object weights = settings.get("constraintWeights");
    if (weights instanceof Map) {
      ((Map<?, ?>) weights).forEach((name, weight) -> parts.add(name + " weight " + num(weight)));
    }
    return parts.isEmpty() ? "none" : String.join("; ", parts);
  }
}
