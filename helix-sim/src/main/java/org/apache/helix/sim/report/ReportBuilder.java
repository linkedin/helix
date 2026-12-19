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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.helix.sim.cluster.Manifest;
import org.apache.helix.sim.run.RunOutput;
import org.apache.helix.sim.scenario.Scenario;

import static org.apache.helix.sim.report.ReportContent.number;

/** Builds the report content from the raw results of a run. */
public final class ReportBuilder {
  private static final Map<String, String> FIDELITY = new LinkedHashMap<>();

  static {
    FIDELITY.put(Manifest.NO_ASSIGNMENT_METADATA, "The source had no WAGED baseline or best possible "
        + "assignment, so the first rounds start from the served layout. This is the controller's own "
        + "fallback, but the movement anchor may differ from production.");
    FIDELITY.put(Manifest.CURRENT_STATES_FROM_EXTERNAL_VIEW, "Current states were derived from the "
        + "external view.");
    FIDELITY.put(Manifest.CURRENT_STATES_FROM_BEST_POSSIBLE, "The source had no served layout; current "
        + "states were derived from the best possible assignment.");
    FIDELITY.put(Manifest.NO_PARTICIPANT_HISTORY, "No participant history: offline times are unknown, "
        + "so instances that are offline at the start are treated as outside the delay window.");
    FIDELITY.put(Manifest.SCALED, "The cluster was scaled down; skew and lumpiness can differ from the "
        + "source.");
    FIDELITY.put(Manifest.ANONYMIZED, "Names were anonymized.");
    FIDELITY.put(Manifest.MAINTENANCE_UNKNOWN, "The source could not tell whether the cluster was in maintenance "
        + "mode; the copy is not, so the controller moves replicas as usual.");
    FIDELITY.put(Manifest.PENDING_MESSAGES, "Messages were pending at capture (see the notes); the copy starts "
        + "with no transition in flight.");
    FIDELITY.put(Manifest.PENDING_MESSAGES_UNKNOWN, "The source could not tell whether messages were pending; "
        + "the copy starts with no transition in flight.");
    FIDELITY.put(Manifest.CHANGED_DURING_COPY, "The cluster changed while it was copied through helix-rest (see "
        + "the notes), so parts of the copy are from different moments. A ZooKeeper dump of a snapshot is one "
        + "point in time.");
    FIDELITY.put(Manifest.UNMERGED_BUCKETS, "Bucketized records came without their bucket znodes, so their "
        + "partitions are missing (see the notes).");
    FIDELITY.put(Manifest.UNREADABLE_ZNODES, "Some znodes could not be read as Helix records and were skipped "
        + "(see the notes).");
    FIDELITY.put(Manifest.CHANGE_CHECK_UNAVAILABLE, "The copy could not check whether the cluster changed while "
        + "it was copied (helix-rest's ZooKeeper endpoint did not answer).");
    FIDELITY.put(Manifest.CAPTURED_AT_UNKNOWN, "The source did not say when it was captured, so the simulation "
        + "starts at the current time: delay windows and maintenance expiries recorded before may have run out. "
        + "Give the capture time (setup --captured-at) to start from it.");
  }

  private ReportBuilder() {
  }

  public static ReportContent build(RunData data) throws IOException {
    return build(data, null);
  }

  /**
   * @param capacityLimit the busiest node's utilization limit in percent, overriding the scenario's
   *          report.capacityLimit; with neither, the summary reports the busiest node without a status
   */
  public static ReportContent build(RunData data, Double capacityLimit) throws IOException {
    ReportContent report = new ReportContent();
    Map<String, Object> scenario = data.map(data.summary.get("scenario"));
    Map<String, Object> cluster = data.map(data.summary.get("cluster"));
    String focus = data.focusKey();
    List<String> stats = data.tableStats();
    Double limit = capacityLimit != null ? capacityLimit : capacityLimit(data);
    report.title = SummaryBuilder.question(data);
    report.subtitle = SummaryBuilder.clusterLine(data) + " · scenario " + scenario.getOrDefault("name", "")
        + " · " + data.summary.getOrDefault("startedAt", "");
    report.summary = SummaryBuilder.build(data, limit);

    if (scenario.get("search") != null) {
      search(report, data, focus);
    } else {
      if (!data.list(scenario.get("events")).isEmpty()) {
        eventByEvent(report, data);
      }
      trends(report, data, stats);
      for (Map<String, Object> variant : data.variants()) {
        if (data.rounds.containsKey(String.valueOf(variant.get("name")))) {
          rounds(report, data, String.valueOf(variant.get("name")), stats);
        }
      }
    }
    finalResult(report, data, stats, focus);
    if (data.variants().size() > 1) {
      comparison(report, data, stats);
    }
    start(report, data);
    verdict(report, data);
    setup(report, data, scenario, cluster);
    scenarioSection(report, data, scenario);
    reproducibility(report, data, cluster, scenario);
    glossary(report, data, stats);
    return report;
  }

  /** @return the scenario's report.capacityLimit, or null */
  static Double capacityLimit(RunData data) {
    Object limit = data.map(data.map(data.map(data.summary.get("scenario")).get("report"))).get("capacityLimit");
    return limit instanceof Number ? ((Number) limit).doubleValue() : null;
  }

  /** Per round with events: what happened until the next one. */
  private static void eventByEvent(ReportContent report, RunData data) {
    ReportContent.Section section = report.section("Event by event");
    section.text("What moved after each event, until the next one. Partitions are counted at their worst round.");
    for (String variant : data.rounds.keySet()) {
      ReportContent.Table table = new ReportContent.Table("Round", "What happened", "Replicas moved", "Leaders moved",
          "Partitions without a leader", "Partitions short of replicas", "Quiet again at round");
      List<SummaryBuilder.Segment> segments = SummaryBuilder.segments(data, variant);
      for (int i = 0; i < segments.size(); i++) {
        SummaryBuilder.Segment segment = segments.get(i);
        String quiet = segment.quietRound >= 0 ? String.valueOf(segment.quietRound)
            : i + 1 < segments.size() ? "not before the next event" : "not by the last round (" + segment.lastRound + ")";
        table.row(Arrays.asList(String.valueOf(segment.round), segment.events.isEmpty() ? "(before the first event)"
            : String.join("; ", segment.events).replaceAll(" \\(round \\d+\\)", ""), Plain.num(segment.replicas),
            Plain.num(segment.leaders), Plain.num(segment.worstMissing), Plain.num(segment.worstUnder), quiet));
      }
      if (data.rounds.size() > 1) {
        section.text("Alternative " + variant + ":");
      }
      section.table(table);
    }
  }

  private static void glossary(ReportContent report, RunData data, List<String> stats) {
    ReportContent.Section section = report.section("Glossary");
    section.bullets(Arrays.asList(
        "Leader (Helix: top state): the replica that serves writes, such as MASTER or LEADER; the others are "
            + "followers.",
        "Leader balance: the busiest node's leader load divided by the average node's (1.0 is perfectly even). "
            + "Load balance is the same for all replicas.",
        "Busiest node: the highest share of its capacity any node uses, on any capacity key, counting full capacity.",
        "Replicas moved: replicas that appear on a node that did not hold them, which means copying data. Leaders "
            + "moved: partitions whose leader changed node.",
        "Delay window: how long Helix waits before it re-places the replicas of a node that is down.",
        "Dry run: the production controller code in one process, with every change applied at once; a round is one "
            + "controller pass, not production time.",
        "Alternative: one setting the scenario tries (a variant in the scenario file); a removal order: which nodes "
            + "a scale-down removes first."));
    Set<String> shown = new LinkedHashSet<>(Arrays.asList("missingTopState", "underReplicated", "moves.replicas",
        "moves.topState", "moves.cumulative"));
    shown.addAll(stats);
    for (String key : data.capacityKeys()) {
      shown.add("skew.top." + key);
      shown.add("maxUtil.all." + key);
    }
    ReportContent.Table names = new ReportContent.Table("Plain label", "Stat name (run.json, rounds.jsonl)");
    for (String stat : shown) {
      names.row(Arrays.asList(Plain.label(stat), stat));
    }
    section.text("Stat names behind the plain labels:");
    section.table(names);
  }

  private static boolean isSearch(RunData data) {
    return data.map(data.summary.get("scenario")).get("search") != null;
  }

  private static void verdict(ReportContent report, RunData data) {
    int pass = 0;
    int fail = 0;
    int error = 0;
    ReportContent.Table table = new ReportContent.Table("Alternative", "Result", isSearch(data) ? "Probes" : "Round",
        "Reason", "Elapsed").kind(1, "verdict");
    for (Map<String, Object> variant : data.variants()) {
      String status = String.valueOf(variant.get("status"));
      if ("PASS".equals(status)) {
        pass++;
      } else if ("FAIL".equals(status)) {
        fail++;
      } else {
        error++;
      }
      table.row(Arrays.asList(String.valueOf(variant.get("name")), status, number(variant.get("round")),
          String.valueOf(variant.get("reason")), String.valueOf(variant.get("elapsed"))));
    }
    ReportContent.Section section = report.section("Pass or fail per alternative");
    section.text(data.variants().size() + " alternative(s): " + pass + " passed, " + fail + " failed"
        + (error > 0 ? ", " + error + " errored" : "") + ".");
    section.table(table);
  }

  private static void setup(ReportContent report, RunData data, Map<String, Object> scenario,
      Map<String, Object> cluster) {
    List<String> bullets = new ArrayList<>();
    bullets.add("Cluster: " + cluster.get("cluster") + ", from " + cluster.get("source")
        + (cluster.get("sourceDetail") != null ? " (" + cluster.get("sourceDetail") + ")" : ""));
    if (cluster.get("capturedAt") != null) {
      bullets.add("Captured at: " + cluster.get("capturedAt"));
    }
    String controllerVersion = cluster.get("controllerHelixVersion") == null ? null
        : cluster.get("controllerHelixVersion").toString();
    String toolVersion = String.valueOf(data.summary.get("toolHelixVersion"));
    bullets.add("Helix: simulated with " + toolVersion + (controllerVersion == null ? ""
        : "; source controller runs " + controllerVersion
            + (controllerVersion.equals(toolVersion) ? "" : " (different version: results may differ)")));
    Map<String, Object> counts = data.map(cluster.get("counts"));
    if (!counts.isEmpty()) {
      List<String> parts = new ArrayList<>();
      counts.forEach((k, v) -> parts.add(k + " " + number(v)));
      bullets.add("Size: " + String.join(", ", parts));
    }
    bullets.add("Mode: " + scenario.get("mode") + "; " + (data.focusKey() == null
        ? "no capacity keys: stats are replica and leader counts"
        : "focus key: " + data.focusKey() + "; capacity keys: " + data.capacityKeys()));
    Map<String, Object> exit = data.map(scenario.get("exit"));
    if (scenario.get("search") != null) {
      List<String> searchParts = new ArrayList<>();
      data.map(scenario.get("search")).forEach((k, v) -> searchParts.add(k + " " + v));
      bullets.add("Scale-down search: " + String.join("; ", searchParts) + "; timeout " + exit.get("timeout"));
    } else {
      List<String> exitParts = new ArrayList<>();
      exit.forEach((k, v) -> {
        if (!"conditionStats".equals(k)) {
          exitParts.add(k + " " + v);
        }
      });
      bullets.add("Exit criteria: " + String.join("; ", exitParts));
    }
    ReportContent.Section section = report.section("Setup");
    section.bullets(bullets);
    List<String> fidelity = new ArrayList<>();
    for (Object flag : data.list(cluster.get("fidelity"))) {
      fidelity.add(FIDELITY.getOrDefault(flag.toString(), flag.toString()));
    }
    if (!fidelity.isEmpty()) {
      section.text("Fidelity notes:");
      section.bullets(fidelity);
    }
    List<String> copyNotes = new ArrayList<>();
    data.list(cluster.get("notes")).forEach(note -> copyNotes.add(String.valueOf(note)));
    if (!copyNotes.isEmpty()) {
      section.text("Notes from the copy:");
      section.bullets(copyNotes);
    }
    List<String> runNotes = runNotes(data);
    if (!runNotes.isEmpty()) {
      section.text("Notes from the run:");
      section.bullets(runNotes);
    }
  }

  /**
   * @return per variant, the rounds the controller was in maintenance mode and each distinct round
   *         note with the first round it came up in and how often (at most 10 notes per variant)
   */
  static List<String> runNotes(RunData data) {
    List<String> lines = new ArrayList<>();
    String probe = isSearch(data) ? "probe" : "round";
    data.rounds.forEach((variant, records) -> {
      List<Integer> maintenance = new ArrayList<>();
      Map<String, int[]> notes = new LinkedHashMap<>();
      for (Map<String, Object> record : records) {
        int round = ((Number) record.get("round")).intValue();
        Object flag = data.map(record.get("stats")).get("maintenance");
        if (flag instanceof Number && ((Number) flag).intValue() > 0) {
          maintenance.add(round);
        }
        for (Object note : data.list(record.get("notes"))) {
          notes.computeIfAbsent(String.valueOf(note), n -> new int[]{round, 0})[1]++;
        }
      }
      if (!maintenance.isEmpty()) {
        lines.add(variant + ": in maintenance mode in " + probe + (maintenance.size() > 1 ? "s " : " ")
            + ranges(maintenance) + "; the controller moves nothing then");
      }
      int shown = 0;
      for (Map.Entry<String, int[]> note : notes.entrySet()) {
        if (shown++ == 10) {
          lines.add(variant + ": and " + (notes.size() - 10) + " more distinct note(s) in rounds.jsonl");
          break;
        }
        int[] seen = note.getValue();
        lines.add(variant + ", " + probe + " " + seen[0] + ": " + note.getKey()
            + (seen[1] > 1 ? " (" + seen[1] + " times)" : ""));
      }
    });
    return lines;
  }

  /** @return "1-3, 5" for [1, 2, 3, 5] */
  static String ranges(List<Integer> numbers) {
    List<String> parts = new ArrayList<>();
    for (int i = 0; i < numbers.size(); i++) {
      int from = numbers.get(i);
      while (i + 1 < numbers.size() && numbers.get(i + 1) == numbers.get(i) + 1) {
        i++;
      }
      parts.add(from == numbers.get(i) ? String.valueOf(from) : from + "-" + numbers.get(i));
    }
    return String.join(", ", parts);
  }

  private static void start(ReportContent report, RunData data) {
    List<Map<String, Object>> variants = data.variants();
    if (variants.isEmpty()) {
      return;
    }
    // The run's own start stats: the cluster before any variant's changes (older runs: the first variant's).
    Map<String, Object> start = data.summary.get("start") != null ? data.map(data.summary.get("start"))
        : data.map(variants.get(0).get("start"));
    ReportContent.Table table = new ReportContent.Table("Key", "Capacity (serving)", "Required (all replicas)",
        "Util % (required)", "Leader util %", "Busiest node util %", "Busiest node leader util %",
        "Load balance", "Leader balance", "Exposure vs focus")
        .kind(5, "util").kind(6, "util").kind(7, "skew").kind(8, "skew");
    for (String key : data.capacityKeys()) {
      table.row(Arrays.asList(key, number(start.get("capacity." + key)), number(start.get("required.all." + key)),
          number(start.get("util.required." + key)), number(start.get("util.top." + key)),
          number(start.get("maxUtil.all." + key)), number(start.get("maxUtil.top." + key)),
          number(start.get("skew.all." + key)), number(start.get("skew.top." + key)),
          number(start.get("exposure." + key))));
    }
    ReportContent.Section section = report.section("Cluster at the start");
    List<String> bullets = new ArrayList<>();
    if (data.capacityKeys().isEmpty()) {
      section.text("Skew is max/mean of a per-instance count over serving instances, empty ones included; "
          + "1.0 is perfectly even.");
      bullets.add("Replica count skew: " + number(start.get("skew.replicaCount")) + "; leader (top-state) count "
          + "skew: " + number(start.get("skew.topCount")) + ".");
    } else {
      section.text("Balance (skew) is max/mean of utilization (load ÷ capacity) over serving nodes, empty ones "
          + "included; 1.0 is perfectly even. Leader means top state. Capacity-weighted loads count WAGED resources, as WAGED does. "
          + "Exposure above 1.0 means that key, not the focus key, sets the TopState target when no preferred "
          + "scoring keys are set.");
      section.table(table);
    }
    if (start.get("floor.top." + data.focusKey()) != null) {
      bullets.add("Floor: no layout of these top-state replicas can be more even than "
          + number(start.get("floor.top." + data.focusKey())) + " on " + data.focusKey() + ".");
    }
    if (start.get("yardstick.targetKey") != null) {
      bullets.add("TopState target key: " + start.get("yardstick.targetKey") + "; instances below the mean on "
          + data.focusKey() + " that the TopState term rates at or above target: "
          + number(start.get("yardstick.misrated")) + ".");
    }
    if (start.get("drift.baseline") != null) {
      bullets.add("Replicas that differ from the WAGED baseline: "
          + percent(start.get("drift.baseline")) + ".");
    }
    if (!bullets.isEmpty()) {
      section.bullets(bullets);
    }
  }

  private static void scenarioSection(ReportContent report, RunData data, Map<String, Object> scenario) {
    ReportContent.Section section = report.section("Scenario and alternatives");
    if (scenario.get("description") != null) {
      section.text(scenario.get("description").toString());
    }
    boolean search = scenario.get("search") != null;
    ReportContent.Table variants = search
        ? new ReportContent.Table("Alternative", "Removal order", "Survive losing a zone", "Ride out a zone outage",
            "Down nodes", "Constraint weights", "Cluster config changes")
        : new ReportContent.Table("Alternative", "Pass", "Constraint weights", "Cluster config changes");
    for (Map<String, Object> variant : data.variants()) {
      Map<String, Object> settings = data.map(variant.get("settings"));
      Map<String, Object> result = data.map(variant.get("search"));
      variants.row(search
          ? Arrays.asList(String.valueOf(variant.get("name")), String.valueOf(result.get("strategy")),
              String.valueOf(result.getOrDefault("tolerateZoneLoss", "none")),
              outageLabel(result), String.valueOf(result.getOrDefault("nonServing", "kept")),
              String.valueOf(settings.get("constraintWeights")),
              String.valueOf(settings.get("clusterConfig")))
          : Arrays.asList(String.valueOf(variant.get("name")),
              settings.get("pass") + " / " + settings.get("activeNodes"),
              String.valueOf(settings.get("constraintWeights")), String.valueOf(settings.get("clusterConfig"))));
    }
    section.table(variants);
    List<String> events = new ArrayList<>();
    for (Object event : data.list(scenario.get("events"))) {
      events.add(event.toString());
    }
    section.text(events.isEmpty() ? "No scheduled events." : "Scheduled events:");
    if (!events.isEmpty()) {
      section.bullets(events);
    }
  }

  /** @return the zone-outage setting of a search result, with its condition when it is checked */
  private static String outageLabel(Map<String, Object> result) {
    String zoneOutage = String.valueOf(result.getOrDefault("tolerateZoneOutage", "none"));
    return "none".equals(zoneOutage) || result.get("outageCriterion") == null ? zoneOutage
        : zoneOutage + ", " + result.get("outageCriterion");
  }

  /** The scale-down search: the answer per variant, the probes, and instances per zone. */
  private static void search(ReportContent report, RunData data, String focus) {
    Map<String, Object> spec = data.map(data.map(data.summary.get("scenario")).get("search"));
    // Written last: what the search does is reference, after the results.
    ReportContent.Section how = new ReportContent.Section("How the scale-down search works");
    boolean evacuate = !"delete".equals(spec.get("removeAs"));
    how.text("Each probe starts from the cluster as it is and removes the first k serving instances of the "
        + "removal order" + (evacuate ? " the way a scale-down does: they get the EVACUATE operation and stay up, "
        + "WAGED places their replicas elsewhere (a new baseline over the other instances), the controller keeps "
        + "the old replicas serving until the new ones are up and then drops them, and once the instances hold "
        + "nothing they are removed. Instances are evacuated in batches that keep the instances unable to take "
        + "replicas within MAX_OFFLINE_INSTANCES_ALLOWED (past it the controller enters maintenance mode and "
        + "stops moving replicas). Controller rounds run until a batch is empty (at most "
        + spec.get("maxEvacuationRounds") + " per batch, or until no progress)" : ": they are deleted and one "
        + "controller round runs, in which WAGED computes a new baseline and re-homes their replicas")
        + ". The probe is "
        + "judged on WAGED's assignment (its best possible state); it is feasible when " + spec.get("feasibleIf")
        + ". \".added\" counts only problems the probe that removes nothing did not have. Search: "
        + spec.get("method") + ("binary".equals(spec.get("method"))
        ? ", starting at the most instances the remaining capacity allows; it assumes that if removing k "
        + "instances fails, removing more fails too" : "") + ".");
    how.bullets(Arrays.asList(
        "When WAGED fails, it keeps its last good assignment, so the removed instances' replicas have no "
            + "home: they count as unplaced.",
        "Survive losing a zone: a removal also has to pass with a whole fault zone gone on top of it "
            + "(largest: the zone with the most capacity left; every: each zone), as if the zone stayed down "
            + "past the delay window or never came back. WAGED then re-places all of its replicas.",
        "Ride out a zone outage: after the removal, the zone's instances go offline and come back within the "
            + "delay window. WAGED keeps their replicas in place and only adds temporary replicas where a "
            + "partition falls below its minimum active replicas (MIN_ACTIVE_REPLICAS, which defaults to all "
            + "replicas). By default (min-active: " + Scenario.SearchSpec.DEFAULT_OUTAGE_FEASIBLE + ") every "
            + "partition must keep its minimum active replicas serving. WAGED's temporary-replica pass checks "
            + "the capacity of the instances that are up against every replica, so it fails, with rebalance "
            + "failures until the zone is back, once those cannot hold the whole cluster. The top-state load "
            + "on the instances that stay up is reported, since they take over the down zone's top states.",
        "WAGED places at most one replica of a partition per fault zone, and with fewer zones than "
            + "replicas it silently places fewer replicas instead of failing. Removing a whole zone can pass "
            + "every capacity check and still lose replicas; unplaced replicas catch it.",
        "Stats and charts of a probe describe WAGED's assignment, not the transient layout while replicas move."));
    ReportContent.Section section = report.section("Every removal count tried");
    ReportContent.Table answer = new ReportContent.Table("Alternative", "Removal order", "Survive losing a zone",
        "Ride out a zone outage", "Down nodes", "Serving nodes", "Can remove", "Fewest removed from a zone",
        "Busiest node after removal (" + focus + ")", "Fails at", "Why it fails");
    ReportContent.Table raw = new ReportContent.Table("Alternative", "Nodes removed", "Reason");
    // Lowest and highest answer per setting, across removal orders: the lowest is the worst case.
    Map<String, List<Object[]>> bySetting = new LinkedHashMap<>();
    ReportContent.Chart utilization = new ReportContent.Chart();
    utilization.title = "Busiest node's utilization on " + focus + " (all replicas) by nodes removed";
    utilization.yLabel = "%";
    utilization.xLabel = "nodes removed";
    ReportContent.Chart skew = new ReportContent.Chart();
    skew.title = "Leader (top state) balance on " + focus + " by nodes removed";
    skew.xLabel = "nodes removed";
    skew.reference = 1.0;
    for (Map<String, Object> variant : data.variants()) {
      Map<String, Object> result = data.map(variant.get("search"));
      if (result.isEmpty()) {
        continue;
      }
      Map<String, Object> failure = data.map(result.get("firstInfeasible"));
      String zoneLoss = String.valueOf(result.getOrDefault("tolerateZoneLoss", "none"));
      String zoneOutage = outageLabel(result);
      String down = String.valueOf(result.getOrDefault("nonServing", "kept"));
      answer.row(Arrays.asList(String.valueOf(variant.get("name")), String.valueOf(result.get("strategy")),
          zoneLoss, zoneOutage, down, number(result.get("servingInstances")), number(result.get("maxRemovable")),
          number(result.get("removedFromEveryZone")), hottestCell(data, result, focus), number(failure.get("k")),
          failure.isEmpty() ? "" : brief(String.valueOf(failure.get("reason")))));
      for (Object item : data.list(result.get("probes"))) {
        Map<String, Object> probe = data.map(item);
        if (!Boolean.TRUE.equals(probe.get("feasible"))) {
          raw.row(Arrays.asList(String.valueOf(variant.get("name")), number(probe.get("k")),
              String.valueOf(probe.get("reason"))));
        }
      }
      if (!(result.get("maxRemovable") instanceof Number) || ((Number) result.get("maxRemovable")).intValue() < 0) {
        raw.row(Arrays.asList(String.valueOf(variant.get("name")), "", String.valueOf(variant.get("reason"))));
      }
      if (result.get("maxRemovable") instanceof Number) {
        // Alternatives that resize capacity or change settings answer a different question: never grouped.
        String other = result.get("scaleCapacity") != null ? "resized: " + result.get("scaleCapacity") : "";
        String changes = Plain.changes(data.map(variant.get("settings")));
        other += "none".equals(changes) ? "" : (other.isEmpty() ? "" : "; ") + changes;
        bySetting.computeIfAbsent(zoneLoss + "|" + zoneOutage + "|" + down + "|" + (other.isEmpty() ? "none" : other),
            s -> new ArrayList<>()).add(new Object[]{
            ((Number) result.get("maxRemovable")).intValue(),
            variant.get("name") + " (" + result.get("strategy") + ")"});
      }
      List<double[]> util = new ArrayList<>();
      List<double[]> top = new ArrayList<>();
      for (Object item : data.list(result.get("probes"))) {
        Map<String, Object> probe = data.map(item);
        double k = ((Number) probe.get("k")).doubleValue();
        Object u = probe.get("maxUtil.all." + focus);
        Object t = probe.get("skew.top." + focus);
        if (u instanceof Number && Boolean.TRUE.equals(probe.get("feasible"))) {
          util.add(new double[]{k, ((Number) u).doubleValue()});
        }
        if (t instanceof Number && Boolean.TRUE.equals(probe.get("feasible"))) {
          top.add(new double[]{k, ((Number) t).doubleValue()});
        }
      }
      if (!util.isEmpty()) {
        utilization.series.put(String.valueOf(variant.get("name")), util);
      }
      if (!top.isEmpty()) {
        skew.series.put(String.valueOf(variant.get("name")), top);
      }
    }
    section.table(answer);
    if (bySetting.values().stream().anyMatch(list -> list.size() > 1)) {
      ReportContent.Table range = new ReportContent.Table("Survive losing a zone", "Ride out a zone outage",
          "Down nodes", "Capacity or settings changed", "Orders tried", "Lowest (worst case)", "Lowest from",
          "Highest", "Highest from");
      bySetting.forEach((setting, list) -> {
        list.sort(Comparator.comparingInt((Object[] row) -> (Integer) row[0]));
        Object[] low = list.get(0);
        Object[] high = list.get(list.size() - 1);
        String[] parts = setting.split("\\|", 4);
        boolean same = low[0].equals(high[0]);
        range.row(Arrays.asList(parts[0], parts[1], parts[2], parts[3], String.valueOf(list.size()), number(low[0]),
            same ? "every order tried" : String.valueOf(low[1]), number(high[0]),
            same ? "every order tried" : String.valueOf(high[1])));
      });
      section.text("Across removal orders. A scale-down that cannot choose its instances can only count on the "
          + "lowest answer of the orders tried; -1 means not even the cluster as it is passes:");
      section.table(range);
    }
    if (!utilization.series.isEmpty()) {
      section.chart(utilization);
      section.chart(skew);
      section.text("Charts show feasible probes only.");
    }
    for (Map<String, Object> variant : data.variants()) {
      Map<String, Object> result = data.map(variant.get("search"));
      if (result.isEmpty()) {
        continue;
      }
      String name = String.valueOf(variant.get("name"));
      boolean outage = !"none".equals(result.getOrDefault("tolerateZoneOutage", "none"));
      List<String> header = new ArrayList<>(Arrays.asList("Nodes removed", "Result",
          "Util % (required, " + focus + ")", "Busiest node util % (" + focus + ")", "Leader balance (" + focus + ")",
          "Replicas moved", "Replicas with no node"));
      if (evacuate) {
        header.add("Evacuation rounds");
      }
      if (outage) {
        header.add("Busiest node leader util % during outage (" + focus + ")");
        header.add("WAGED added replicas during outage");
      }
      header.add("Why it fails");
      ReportContent.Table probes =
          new ReportContent.Table(header.toArray(new String[0])).kind(3, "util").kind(4, "skew");
      section.text("Probes for " + name + " (" + result.get("strategy") + " order). Replicas moved compares "
          + "WAGED's assignment with the one at the start. The full reasons are under \"Why one more fails, in "
          + "Helix terms\".");
      for (Object item : data.list(result.get("probes"))) {
        Map<String, Object> probe = data.map(item);
        boolean feasible = Boolean.TRUE.equals(probe.get("feasible"));
        List<String> cells = new ArrayList<>(Arrays.asList(number(probe.get("k")), feasible ? "feasible" : "fails",
            number(probe.get("util.required." + focus)), feasible ? number(probe.get("maxUtil.all." + focus)) : "",
            feasible ? number(probe.get("skew.top." + focus)) : "", feasible ? number(probe.get("moves.replicas")) : "",
            number(probe.get("unplacedReplicas"))));
        if (evacuate) {
          cells.add(number(probe.get("evacuation.rounds")));
        }
        if (outage) {
          cells.add(number(probe.get("outage.maxUtil.top." + focus)));
          Object overwrite = probe.get("outage.passes.overwrite");
          cells.add(overwrite == null ? "" : ((Number) overwrite).longValue() > 0 ? "yes" : "no");
        }
        cells.add(feasible ? "" : brief(String.valueOf(probe.get("reason"))));
        probes.row(cells);
      }
      section.table(probes);
      Map<String, Object> firstFailure = data.map(result.get("firstInfeasible"));
      leftOnEvacuating(report, section, data, name, firstFailure);
      if (!data.map(result.get("reserve")).isEmpty()) {
        List<String> reserve = new ArrayList<>();
        data.map(result.get("reserve")).forEach((key, percent) -> reserve.add(number(percent) + "% of " + key));
        section.text("Every probe held back " + String.join(" and ", reserve) + " of each instance's capacity, so "
            + "WAGED placed against the capacity left. Probe utilizations are against that capacity; the hottest "
            + "instance and the in-flight peak are against full capacity.");
      }
      if (evacuate) {
        Object batchSize = null;
        boolean waited = false;
        long waiting = 0;
        for (Object item : data.list(result.get("probes"))) {
          Map<String, Object> probe = data.map(item);
          if (probe.get("evacuation.batchSize") instanceof Number) {
            batchSize = probe.get("evacuation.batchSize");
          }
          if (probe.get("evacuation.waitedForDelayWindow") instanceof Number
              && ((Number) probe.get("evacuation.waitedForDelayWindow")).intValue() > 0) {
            waited = true;
            waiting = Math.max(waiting, ((Number) probe.get("evacuation.waitingOnDownInstances")).longValue());
          }
        }
        if (batchSize != null) {
          section.text("Evacuated in batches of up to " + number(batchSize) + " instances (MAX_OFFLINE_INSTANCES_"
              + "ALLOWED minus the instances already unable to take replicas).");
        }
        if (waited) {
          section.text("The evacuations had to wait out the delay window: WAGED gave up to " + number(waiting)
              + " replacement replicas to instances that are down but still within their delay window. They "
              + "cannot come up there, so the old replicas stayed on the evacuating instances until the window "
              + "ended and WAGED placed them on live instances.");
        }
      }
      if (result.get("note") != null) {
        section.text("Note for " + name + ": " + result.get("note") + ".");
      }
      long nonServing = result.get("nonServingInstances") instanceof Number
          ? ((Number) result.get("nonServingInstances")).longValue() : 0;
      String nonServingMode = String.valueOf(result.getOrDefault("nonServing", "kept"));
      if (nonServing > 0 && "removed".equals(nonServingMode)) {
        section.text(nonServing + " disabled or offline instance(s) were removed in every probe; the answer "
            + "counts serving instances only.");
      } else if (nonServing > 0 && "revived".equals(nonServingMode)) {
        section.text(nonServing + " disabled or offline instance(s) were brought back up and enabled in every "
            + "probe, as after a maintenance that ends; they count as capacity but are not removed.");
      } else if (nonServing > 0 && nonServingMode.startsWith("window")) {
        section.text(nonServing + " disabled or offline instance(s), as WAGED sees them: the "
            + data.list(result.get("nonServingRevived")).size() + " it still assigns replicas to (down within "
            + "the delay window) were brought back up and enabled in every probe, and the "
            + data.list(result.get("nonServingRemoved")).size() + " it had moved replicas off (down longer) "
            + "were removed.");
      } else if (nonServing > 0) {
        section.text(nonServing + " disabled or offline instance(s) stayed in the cluster. WAGED counts their "
            + "capacity for its baseline and keeps replicas on those within the delay window ("
            + number(result.get("replicasOnNonServing")) + " replicas at the largest feasible removal), so the "
            + "answer assumes they come back. To plan without them, set search.nonServing: remove.");
      }
      Map<String, Object> before = data.map(result.get("servingPerZoneBefore"));
      Map<String, Object> removed = data.map(result.get("removedPerZone"));
      Map<String, Object> after = data.map(result.get("servingPerZoneAfter"));
      Map<String, Object> utilBefore = data.map(result.get("zoneUtilBefore"));
      Map<String, Object> utilAfter = data.map(result.get("zoneUtilAfter"));
      if (!before.isEmpty()) {
        ReportContent.Table zones = new ReportContent.Table("Zone", "Serving nodes", "Removed", "Left",
            "Zone util % before (" + focus + ")", "Zone util % after (" + focus + ")").kind(4, "util").kind(5, "util");
        for (String zone : before.keySet()) {
          zones.row(Arrays.asList(zone, number(before.get(zone)), number(removed.getOrDefault(zone, 0)),
              number(after.getOrDefault(zone, before.get(zone))), number(utilBefore.get(zone)),
              number(utilAfter.get(zone))));
        }
        section.text("Serving nodes per zone at the largest feasible removal for " + name + " (zone "
            + "util is the zone's all-replica load over its serving capacity, after WAGED re-placed the replicas):");
        section.table(zones);
      }
    }
    if (!raw.rows.isEmpty()) {
      report.section("Why one more fails, in Helix terms").text("WAGED's own failure for every removal that "
          + "fails, as the controller reports it.").table(raw);
    }
    report.sections.add(how);
  }

  /** @return a probe's failure reason in a few plain words, with the condition it fails under */
  private static String brief(String reason) {
    Plain.Cause cause = Plain.cause(reason);
    return cause.brief + (cause.where.isEmpty() ? "" : ", " + cause.where);
  }

  /**
   * Replicas still on the evacuating nodes when the first failing removal stopped: one row per node in the
   * report, every replica in left_on_evacuating_<alternative>.csv.
   */
  private static void leftOnEvacuating(ReportContent report, ReportContent.Section section, RunData data,
      String variant, Map<String, Object> failure) {
    List<Object> left = data.list(failure.get("leftOnEvacuating"));
    if (left.isEmpty()) {
      return;
    }
    Map<String, long[]> perNode = new java.util.TreeMap<>();
    Map<String, Map<String, Long>> states = new java.util.TreeMap<>();
    List<Map<String, Object>> blockers = new ArrayList<>();
    StringBuilder csv = new StringBuilder("resource,partition,instance,state,peerError,drainBlocker\n");
    for (Object item : left) {
      Map<String, Object> replica = data.map(item);
      String node = String.valueOf(replica.get("instance"));
      String state = String.valueOf(replica.get("state"));
      // As the search counts them: in ERROR, or a partition with a replica in ERROR on another node.
      boolean blocker = "ERROR".equals(state) || replica.get("peerError") != null;
      long[] counts = perNode.computeIfAbsent(node, n -> new long[2]);
      counts[0]++;
      counts[1] += blocker ? 1 : 0;
      states.computeIfAbsent(node, n -> new java.util.TreeMap<>()).merge(state, 1L, Long::sum);
      if (blocker) {
        blockers.add(replica);
      }
      csv.append(csvCell(replica.get("resource"))).append(',').append(csvCell(replica.get("partition"))).append(',')
          .append(csvCell(node)).append(',').append(csvCell(state)).append(',').append(csvCell(replica.get("peerError")))
          .append(',').append(blocker ? "yes" : "no")
          .append('\n');
    }
    String file = RunOutput.leftOnEvacuatingFile(variant);
    report.files.put(file, csv.toString());
    section.text("Replicas still on the nodes being removed when removing " + number(failure.get("k"))
        + " stopped: " + Plain.num(left.size()) + " in all, every one in " + file + ". Drain blockers are "
        + "replicas in ERROR, or of a partition with a replica in ERROR on another node: the controller does not "
        + "move them, so the node cannot be removed until the ERROR replicas are reset or dropped, whatever the "
        + "capacity.");
    ReportContent.Table table = new ReportContent.Table("Node", "Replicas left", "Drain blockers", "States");
    perNode.forEach((node, counts) -> {
      List<String> parts = new ArrayList<>();
      states.get(node).forEach((state, n) -> parts.add(state + " " + n));
      table.row(Arrays.asList(node, Plain.num(counts[0]), Plain.num(counts[1]), String.join(", ", parts)));
    });
    section.table(table);
    if (!blockers.isEmpty()) {
      int shown = Math.min(50, blockers.size());
      ReportContent.Table list = new ReportContent.Table("Resource", "Partition", "Node", "State", "In ERROR on");
      for (Map<String, Object> replica : blockers.subList(0, shown)) {
        list.row(Arrays.asList(String.valueOf(replica.get("resource")), String.valueOf(replica.get("partition")),
            String.valueOf(replica.get("instance")), String.valueOf(replica.get("state")),
            replica.get("peerError") == null ? "" : String.valueOf(replica.get("peerError"))));
      }
      section.text("Drain blockers" + (shown < blockers.size() ? " (the first " + shown + " of "
          + blockers.size() + ")" : "") + ":");
      section.table(list);
    }
  }

  private static String csvCell(Object value) {
    String text = value == null ? "" : value.toString();
    return text.contains(",") || text.contains("\"") ? "\"" + text.replace("\"", "\"\"") + "\"" : text;
  }

  private static void trends(ReportContent report, RunData data, List<String> stats) {
    ReportContent.Section section = report.section("Timeline");
    Set<Double> markers = new LinkedHashSet<>();
    for (List<Map<String, Object>> rounds : data.rounds.values()) {
      for (Map<String, Object> round : rounds) {
        if (!data.list(round.get("events")).isEmpty()) {
          markers.add(((Number) round.get("round")).doubleValue());
        }
      }
    }
    for (String stat : stats) {
      ReportContent.Chart chart = new ReportContent.Chart();
      chart.title = Plain.label(stat) + " (" + stat + ")";
      chart.yLabel = stat;
      chart.markers.addAll(markers);
      if (stat.startsWith("skew.")) {
        chart.reference = 1.0;
      }
      boolean any = false;
      for (Map.Entry<String, List<Map<String, Object>>> variant : data.rounds.entrySet()) {
        List<double[]> points = new ArrayList<>();
        for (Map<String, Object> round : variant.getValue()) {
          Object value = data.map(round.get("stats")).get(stat);
          if (value instanceof Number) {
            points.add(new double[]{((Number) round.get("round")).doubleValue(), ((Number) value).doubleValue()});
          }
        }
        if (!points.isEmpty()) {
          chart.series.put(variant.getKey(), points);
          any = true;
        }
      }
      if (any) {
        section.chart(chart);
      }
    }
    section.text("Dashed vertical lines mark rounds with events.");
  }

  private static void rounds(ReportContent report, RunData data, String variant, List<String> stats) {
    List<String> header = new ArrayList<>(Arrays.asList("Round", "Events", "Passes"));
    for (String stat : stats) {
      header.add(Plain.label(stat));
    }
    boolean until = false;
    boolean failIf = false;
    for (Map<String, Object> round : data.rounds.get(variant)) {
      until |= round.containsKey("until");
      failIf |= round.containsKey("failIf");
    }
    if (until) {
      header.add("until");
    }
    if (failIf) {
      header.add("failIf");
    }
    ReportContent.Table table = new ReportContent.Table(header.toArray(new String[0]));
    for (int i = 0; i < stats.size(); i++) {
      table.hint(3 + i, stats.get(i));
      if (stats.get(i).startsWith("skew.")) {
        table.kind(3 + i, "skew");
      } else if (stats.get(i).startsWith("maxUtil.") || stats.get(i).startsWith("util.")) {
        table.kind(3 + i, "util");
      }
    }
    for (Map<String, Object> round : data.rounds.get(variant)) {
      List<String> cells = new ArrayList<>();
      cells.add(number(round.get("round")) + (round.get("verdict") != null ? " (" + round.get("verdict") + ")" : ""));
      List<Object> events = data.list(round.get("events"));
      List<String> eventText = new ArrayList<>();
      for (Object event : events) {
        eventText.add(event.toString());
      }
      cells.add(eventText.size() <= 3 ? String.join("; ", eventText)
          : String.join("; ", eventText.subList(0, 3)) + "; +" + (eventText.size() - 3) + " more");
      List<String> passes = new ArrayList<>();
      data.map(round.get("passes")).forEach((k, v) -> {
        if (v instanceof Number && ((Number) v).longValue() > 0 && !k.equals("emergency")
            && !k.equals("failures")) {
          passes.add(k);
        }
      });
      List<Object> failures = data.list(round.get("failures"));
      if (!failures.isEmpty()) {
        passes.add("FAILED " + failures.get(0));
      }
      cells.add(String.join("+", passes));
      Map<String, Object> roundStats = data.map(round.get("stats"));
      for (String stat : stats) {
        cells.add(number(roundStats.get(stat)));
      }
      if (until) {
        cells.add(round.containsKey("until") ? (Boolean.TRUE.equals(round.get("until")) ? "yes" : "no") : "");
      }
      if (failIf) {
        cells.add(round.containsKey("failIf") ? (Boolean.TRUE.equals(round.get("failIf")) ? "yes" : "no") : "");
      }
      table.row(cells);
    }
    report.section("Round by round: " + variant).table(table);
  }

  private static void finalResult(ReportContent report, RunData data, List<String> stats, String focus)
      throws IOException {
    ReportContent.Section section = report.section("Numbers at the end");
    Set<String> shown = new LinkedHashSet<>(stats);
    for (String key : data.capacityKeys()) {
      shown.add("skew.top." + key);
      shown.add("skew.all." + key);
      shown.add("maxUtil.top." + key);
    }
    if (isSearch(data)) {
      // Probes describe WAGED's assignment, where serving-layout counts such as missing top states
      // would include replicas parked on instances that are down within the delay window.
      shown.removeAll(Arrays.asList("missingTopState", "underReplicated"));
      shown.addAll(Arrays.asList("unplacedReplicas", "overCapacityInstances", "zoneConflicts",
          "replicasOnNonServing", "zones.serving", "moves.replicas", "moves.topState", "peak.top." + focus));
    } else {
      shown.addAll(Arrays.asList("missingTopState", "underReplicated", "violations.capacity", "moves.cumulative",
          "drift.baseline", "yardstick.targetKey", "peak.top." + focus));
    }
    for (Map<String, Object> variant : data.variants()) {
      String name = String.valueOf(variant.get("name"));
      Map<String, Object> start = data.map(variant.get("start"));
      Map<String, Object> end = data.map(variant.get("end"));
      ReportContent.Table table = new ReportContent.Table("Number", "Stat", "Start", "End", "Change");
      for (String stat : shown) {
        if (start.get(stat) == null && end.get(stat) == null) {
          continue;
        }
        String change = "";
        if (start.get(stat) instanceof Number && end.get(stat) instanceof Number) {
          double delta = ((Number) end.get(stat)).doubleValue() - ((Number) start.get(stat)).doubleValue();
          change = (delta > 0 ? "+" : "") + number(delta);
        }
        table.row(Arrays.asList(Plain.label(stat), stat, number(start.get(stat)), number(end.get(stat)), change));
      }
      section.text("Alternative " + name + ": " + variant.get("status")
          + (isSearch(data) ? " after " + number(variant.get("round")) + " probes. End is the largest feasible "
              + "removal. " : " at round " + number(variant.get("round")) + ". ") + variant.get("reason"));
      section.table(table);
      hottest(section, data, name, ((Number) variant.getOrDefault("rounds", 0)).intValue(), focus);
    }
  }

  /** @return "node_07 93.3%", plus the in-flight peak while replicas move, for the answer table */
  private static String hottestCell(RunData data, Map<String, Object> result, String focus) {
    Map<String, Object> top = data.map(data.map(result.get("hottest")).get(focus));
    if (top.isEmpty()) {
      return "";
    }
    String cell = top.get("instance") + " " + top.get("utilPct") + "%";
    Object inflight = result.get("inflight.maxUtil.all." + focus);
    if (inflight != null && ((Number) result.getOrDefault("maxRemovable", 0)).intValue() > 0) {
      cell += "; up to " + inflight + "% on " + result.get("inflight.peak." + focus) + " while replicas move";
    }
    return cell;
  }

  private static void hottest(ReportContent.Section section, RunData data, String variant, int lastRound,
      String focus) throws IOException {
    if (focus == null) {
      return;
    }
    List<Map<String, String>> end = data.nodes(variant, lastRound);
    List<Map<String, String>> start = data.nodes(variant, 0);
    if (end == null) {
      return;
    }
    String util = "topUtilPct." + focus;
    List<Map<String, String>> serving = new ArrayList<>();
    for (Map<String, String> row : end) {
      if ("true".equals(row.get("serving"))) {
        serving.add(row);
      }
    }
    serving.sort(Comparator.comparingDouble((Map<String, String> r) -> parse(r.get(util))).reversed());
    int top = 10;
    ReportContent.Table table = new ReportContent.Table("Node", "Zone", "Leader util % (" + focus + ")",
        "All-replica util % (" + focus + ")", "Leaders", "Resources with the most leader load")
        .kind(2, "util").kind(3, "util");
    for (Map<String, String> row : serving.subList(0, Math.min(top, serving.size()))) {
      table.row(Arrays.asList(row.get("instance"), row.get("zone"), row.get(util),
          row.get("allUtilPct." + focus), row.get("topCount"), row.get("topResources")));
    }
    section.text("Busiest serving nodes at the end, by leader (top state) utilization on " + focus + ":");
    section.table(table);
    ReportContent.Chart chart = new ReportContent.Chart();
    chart.type = "bars";
    chart.title = "Leader (top state) utilization on " + focus + " per node (" + variant + ")";
    chart.yLabel = "%";
    List<double[]> endPoints = new ArrayList<>();
    for (int i = 0; i < serving.size(); i++) {
      endPoints.add(new double[]{i, parse(serving.get(i).get(util))});
    }
    if (start != null) {
      Map<String, Double> startUtil = new LinkedHashMap<>();
      start.forEach(r -> startUtil.put(r.get("instance"), parse(r.get(util))));
      List<double[]> startPoints = new ArrayList<>();
      for (int i = 0; i < serving.size(); i++) {
        startPoints.add(new double[]{i, startUtil.getOrDefault(serving.get(i).get("instance"), 0.0)});
      }
      chart.series.put("start", startPoints);
    }
    chart.series.put("end", endPoints);
    section.chart(chart);
  }

  private static void comparison(ReportContent report, RunData data, List<String> stats) {
    List<String> header = new ArrayList<>();
    header.add("Number");
    header.add("Stat");
    for (Map<String, Object> variant : data.variants()) {
      header.add(String.valueOf(variant.get("name")));
    }
    ReportContent.Table table = new ReportContent.Table(header.toArray(new String[0]));
    boolean search = isSearch(data);
    Set<String> rows = new LinkedHashSet<>(search ? Arrays.asList("result", "probes", "can remove")
        : Arrays.asList("result", "round"));
    rows.addAll(stats);
    for (String row : rows) {
      List<String> cells = new ArrayList<>();
      cells.add(row.equals("result") ? "Result" : row.equals("round") ? "Rounds" : row.equals("probes") ? "Probes"
          : row.equals("can remove") ? "Nodes that can go" : Plain.label(row));
      cells.add(Arrays.asList("result", "round", "probes", "can remove").contains(row) ? "" : row);
      for (Map<String, Object> variant : data.variants()) {
        if (row.equals("result")) {
          cells.add(String.valueOf(variant.get("status")));
        } else if (row.equals("round") || row.equals("probes")) {
          cells.add(number(variant.get("round")));
        } else if (row.equals("can remove")) {
          cells.add(number(data.map(variant.get("search")).get("maxRemovable")));
        } else {
          cells.add(number(data.map(variant.get("end")).get(row)));
        }
      }
      table.row(cells);
    }
    report.section("All numbers side by side").text(search ? "Values at each alternative's largest feasible "
        + "removal." : "Values at each alternative's last round.").table(table);
  }

  private static void reproducibility(ReportContent report, RunData data, Map<String, Object> cluster,
      Map<String, Object> scenario) {
    List<String> bullets = new ArrayList<>();
    bullets.add("Command: " + data.summary.get("command"));
    bullets.add("Tool Helix version: " + data.summary.get("toolHelixVersion"));
    bullets.add("Cluster content sha256: " + cluster.get("contentSha256"));
    bullets.add("Scenario sha256: " + scenario.get("sha256") + "; seed " + scenario.get("seed"));
    bullets.add("Started " + data.summary.get("startedAt") + ", finished " + data.summary.get("finishedAt"));
    bullets.add("Raw data: run.json, rounds.jsonl and nodes_<variant>_<round>.csv in this folder. "
        + "Re-render with: helix-sim report " + data.dir);
    report.section("Reproduce").bullets(bullets);
  }

  private static double parse(String value) {
    try {
      return value == null || value.isEmpty() ? 0 : Double.parseDouble(value);
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private static String percent(Object value) {
    return value instanceof Number ? number(100 * ((Number) value).doubleValue()) + "%" : "";
  }
}
