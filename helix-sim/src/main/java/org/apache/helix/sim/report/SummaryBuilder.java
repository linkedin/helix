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

import org.apache.helix.sim.report.ReportContent.Tile;

import static org.apache.helix.sim.report.Plain.count;
import static org.apache.helix.sim.report.Plain.num;
import static org.apache.helix.sim.report.Plain.pct;

/**
 * The summary at the top of every report: the answer in a few sentences made from templates, six key
 * numbers, the alternatives side by side, and at most three caveats. Every number comes from the run's
 * raw results; nothing is free text. The same summary is written as summary.json.
 */
final class SummaryBuilder {
  static final String OK = "ok";
  static final String WARN = "warn";
  static final String BAD = "bad";
  static final String INFO = "info";
  static final int MAX_CAVEATS = 3;

  private SummaryBuilder() {
  }

  /** @return events, replay, compare or scale-down */
  static String type(RunData data) {
    Map<String, Object> scenario = data.map(data.summary.get("scenario"));
    if (scenario.get("search") != null) {
      return "scale-down";
    }
    if (data.variants().size() > 1) {
      return "compare";
    }
    return data.list(scenario.get("events")).isEmpty() ? "replay" : "events";
  }

  /** @return the scenario's description up to its first sentence, or "Helix simulation: name" */
  static String question(RunData data) {
    Map<String, Object> scenario = data.map(data.summary.get("scenario"));
    Object description = scenario.get("description");
    if (description != null && !description.toString().trim().isEmpty()) {
      String text = description.toString().trim().replaceAll("\\s+", " ");
      int end = -1;
      for (String stop : new String[]{". ", "? ", "! ", ": "}) {
        int at = text.indexOf(stop);
        if (at > 0 && (end < 0 || at < end)) {
          end = at + 1;
        }
      }
      String title = end > 0 ? text.substring(0, end) : text;
      if (title.endsWith(":") || title.endsWith(".")) {
        title = title.substring(0, title.length() - 1);
        if (title.matches("(?i)^(how|what|which|can|could|does|do|is|are|will|would|should|when|why|where)\\b.*")) {
          title += "?";
        }
      }
      return Plain.cut(title, 140);
    }
    return "Helix simulation: " + scenario.getOrDefault("name", "scenario");
  }

  /** @return "SIM_SMALL: 24 nodes in 4 zones, 6 resources, 576 partitions · generated cluster · dry run" */
  static String clusterLine(RunData data) throws IOException {
    Map<String, Object> cluster = data.map(data.summary.get("cluster"));
    Map<String, Object> counts = data.map(cluster.get("counts"));
    List<String> size = new ArrayList<>();
    if (counts.get("instances") instanceof Number) {
      long instances = ((Number) counts.get("instances")).longValue();
      String nodes = count(instances, "node");
      int zones = zones(data);
      if (zones > 0) {
        nodes += " in " + count(zones, "zone");
      }
      Object live = counts.get("enabledLiveInstances");
      if (live instanceof Number && ((Number) live).longValue() < instances) {
        nodes += " (" + num(live) + " up and enabled)";
      }
      size.add(nodes);
    }
    if (counts.get("resources") instanceof Number) {
      size.add(count(((Number) counts.get("resources")).longValue(), "resource"));
    }
    if (counts.get("partitions") instanceof Number) {
      size.add(count(((Number) counts.get("partitions")).longValue(), "partition"));
    }
    List<String> parts = new ArrayList<>();
    parts.add(cluster.get("cluster") + (size.isEmpty() ? "" : ": " + String.join(", ", size)));
    if (cluster.get("source") != null) {
      parts.add(source(cluster));
    }
    String mode = String.valueOf(data.map(data.summary.get("scenario")).getOrDefault("mode", "dry-run"));
    parts.add("local".equals(mode) ? "local cluster" : "dry run");
    return String.join(" · ", parts);
  }

  private static String source(Map<String, Object> cluster) {
    String source = String.valueOf(cluster.get("source"));
    String captured = cluster.get("capturedAt") == null ? ""
        : ", captured " + cluster.get("capturedAt").toString().replace('T', ' ').replaceAll(":\\d\\d(\\.\\d+)?Z$",
            " UTC");
    switch (source) {
      case "spec":
        return "generated cluster";
      case "rest":
        return "copied through helix-rest" + captured;
      case "zk-dump":
        return "copied from a ZooKeeper dump" + captured;
      case "legacy":
        return "from a saved snapshot" + captured;
      default:
        return "copy (" + source + ")" + captured;
    }
  }

  /** @return the number of fault zones at the start, from the first per-node file or the search */
  private static int zones(RunData data) throws IOException {
    for (Map<String, Object> variant : data.variants()) {
      Map<String, Object> before = data.map(data.map(variant.get("search")).get("servingPerZoneBefore"));
      if (!before.isEmpty()) {
        return before.size();
      }
      List<Map<String, String>> nodes = data.nodes(String.valueOf(variant.get("name")), 0);
      if (nodes != null) {
        Set<String> zones = new LinkedHashSet<>();
        nodes.forEach(row -> {
          if (row.get("zone") != null && !row.get("zone").isEmpty()) {
            zones.add(row.get("zone"));
          }
        });
        return zones.size();
      }
    }
    return 0;
  }

  /** What happened in one variant over its rounds, for the summary. */
  static final class Trace {
    String name;
    String status;
    String reason;
    int round;
    long worstMissing;
    int worstMissingRound = -1;
    long endMissing;
    long worstUnder;
    int worstUnderRound = -1;
    long endUnder;
    long replicas;
    long leaders;
    String balanceStat;
    Double balanceStart;
    Double balanceEnd;
    Double balanceWorst;
    int balanceWorstRound = -1;
    String peakKey;
    Double peak;
    int peakRound = -1;
    Double peakStart;
    Double peakEnd;
    double simHours;
    long failures;
    List<Integer> maintenance = new ArrayList<>();
  }

  static Trace trace(RunData data, Map<String, Object> variant) {
    return trace(data, variant, data.map(variant.get("search")).isEmpty());
  }

  /** @param timeline whether the rounds are a timeline; a search's are separate probes, so only start and end count */
  static Trace trace(RunData data, Map<String, Object> variant, boolean timeline) {
    Trace trace = new Trace();
    trace.name = String.valueOf(variant.get("name"));
    trace.status = String.valueOf(variant.get("status"));
    trace.reason = String.valueOf(variant.get("reason"));
    trace.round = variant.get("round") instanceof Number ? ((Number) variant.get("round")).intValue() : 0;
    String focus = data.focusKey();
    trace.balanceStat = focus != null ? "skew.top." + focus : "skew.topCount";
    List<Map<String, Object>> records = new ArrayList<>();
    List<Map<String, Object>> rounds = timeline ? data.rounds.get(trace.name) : null;
    if (rounds != null && !rounds.isEmpty()) {
      for (Map<String, Object> record : rounds) {
        Map<String, Object> stats = new LinkedHashMap<>(data.map(record.get("stats")));
        stats.put("round", record.get("round"));
        records.add(stats);
      }
    } else {
      // Only start and end are known: a search, or a run with no rounds file.
      Map<String, Object> start = new LinkedHashMap<>(data.map(variant.get("start")));
      start.put("round", 0);
      records.add(start);
      if (!data.map(variant.get("end")).isEmpty()) {
        Map<String, Object> end = new LinkedHashMap<>(data.map(variant.get("end")));
        end.put("round", trace.round);
        records.add(end);
      }
    }
    Map<String, Double> peaks = new LinkedHashMap<>();
    Map<String, Integer> peakRounds = new LinkedHashMap<>();
    long summed = 0;
    Long cumulative = null;
    for (Map<String, Object> stats : records) {
      int round = ((Number) stats.get("round")).intValue();
      long missing = whole(stats.get("missingTopState"));
      if (missing > trace.worstMissing) {
        trace.worstMissing = missing;
        trace.worstMissingRound = round;
      }
      trace.endMissing = missing;
      long under = whole(stats.get("underReplicated"));
      if (under > trace.worstUnder) {
        trace.worstUnder = under;
        trace.worstUnderRound = round;
      }
      trace.endUnder = under;
      if (round > 0 && rounds != null && !rounds.isEmpty()) {
        trace.leaders += whole(stats.get("moves.topState"));
        summed += whole(stats.get("moves.replicas"));
      }
      if (stats.get("moves.cumulative") instanceof Number) {
        cumulative = whole(stats.get("moves.cumulative"));
      }
      Double balance = real(stats.get(trace.balanceStat));
      if (balance != null) {
        if (trace.balanceStart == null) {
          trace.balanceStart = balance;
        }
        trace.balanceEnd = balance;
        if (trace.balanceWorst == null || balance > trace.balanceWorst) {
          trace.balanceWorst = balance;
          trace.balanceWorstRound = round;
        }
      }
      for (String key : data.capacityKeys()) {
        Double util = real(stats.get("maxUtil.all." + key));
        if (util != null && (!peaks.containsKey(key) || util > peaks.get(key))) {
          peaks.put(key, util);
          peakRounds.put(key, round);
        }
      }
      Double hours = real(stats.get("simTime.hours"));
      if (hours != null) {
        trace.simHours = hours;
      }
      trace.failures += round > 0 ? whole(stats.get("rebalanceFailures")) : 0;
      if (whole(stats.get("maintenance")) > 0) {
        trace.maintenance.add(round);
      }
    }
    if (rounds == null || rounds.isEmpty()) {
      Map<String, Object> end = data.map(variant.get("end"));
      trace.leaders = whole(end.get("moves.topState"));
      summed = whole(end.get("moves.replicas"));
    }
    trace.replicas = cumulative != null ? cumulative : summed;
    for (Map.Entry<String, Double> entry : peaks.entrySet()) {
      if (trace.peak == null || entry.getValue() > trace.peak) {
        trace.peak = entry.getValue();
        trace.peakKey = entry.getKey();
        trace.peakRound = peakRounds.get(entry.getKey());
      }
    }
    if (trace.peakKey != null) {
      trace.peakStart = real(records.get(0).get("maxUtil.all." + trace.peakKey));
      trace.peakEnd = real(records.get(records.size() - 1).get("maxUtil.all." + trace.peakKey));
    }
    return trace;
  }

  /** Events of one round and what followed until the next round with events. */
  static final class Segment {
    int round;
    List<String> events = new ArrayList<>();
    long replicas;
    long leaders;
    long worstMissing;
    long worstUnder;
    int quietRound = -1;
    int lastRound;
  }

  private static final java.util.regex.Pattern AT = java.util.regex.Pattern.compile("^(.*) \\(round (\\d+)\\)$");
  private static final java.util.regex.Pattern EVERY = java.util.regex.Pattern.compile(
      "^(.*) \\(every (\\d+) rounds from (\\d+)(?:, (\\d+) times)?\\)$");

  /** @return the scenario's events due at a round, as the scenario describes them, such as "kill zone:z01" */
  static List<String> scenarioEvents(RunData data, int round) {
    List<String> events = new ArrayList<>();
    for (Object item : data.list(data.map(data.summary.get("scenario")).get("events"))) {
      String event = String.valueOf(item);
      java.util.regex.Matcher at = AT.matcher(event);
      java.util.regex.Matcher every = EVERY.matcher(event);
      if (at.matches() && Integer.parseInt(at.group(2)) == round) {
        events.add(at.group(1).trim());
      } else if (every.matches()) {
        int step = Integer.parseInt(every.group(2));
        int from = Integer.parseInt(every.group(3));
        Integer times = every.group(4) == null ? null : Integer.valueOf(every.group(4));
        if (step > 0 && round >= from && (round - from) % step == 0 && (times == null || (round - from) / step < times)) {
          events.add(every.group(1).trim());
        }
      }
    }
    return events;
  }

  /** @return per round with events, what moved until the next one; rounds before the first event first */
  static List<Segment> segments(RunData data, String variant) {
    List<Segment> segments = new ArrayList<>();
    Segment current = null;
    for (Map<String, Object> record : data.rounds.getOrDefault(variant, new ArrayList<>())) {
      int round = ((Number) record.get("round")).intValue();
      if (round == 0) {
        continue;
      }
      List<Object> events = data.list(record.get("events"));
      if (!events.isEmpty() || current == null) {
        current = new Segment();
        current.round = round;
        segments.add(current);
        List<String> described = events.isEmpty() ? new ArrayList<>() : scenarioEvents(data, round);
        if (!described.isEmpty()) {
          current.events.addAll(described);
        } else {
          for (Object event : events) {
            current.events.add(String.valueOf(event));
          }
        }
      }
      Map<String, Object> stats = data.map(record.get("stats"));
      long replicas = whole(stats.get("moves.replicas"));
      long leaders = whole(stats.get("moves.topState"));
      current.replicas += replicas;
      current.leaders += leaders;
      current.worstMissing = Math.max(current.worstMissing, whole(stats.get("missingTopState")));
      current.worstUnder = Math.max(current.worstUnder, whole(stats.get("underReplicated")));
      if (current.quietRound < 0 && replicas == 0 && leaders == 0) {
        current.quietRound = round;
      }
      current.lastRound = round;
    }
    if (!segments.isEmpty() && segments.get(0).events.isEmpty() && segments.get(0).replicas == 0
        && segments.get(0).leaders == 0 && segments.size() > 1) {
      segments.remove(0);
    }
    return segments;
  }

  static ReportContent.Summary build(RunData data, Double capacityLimit) throws IOException {
    ReportContent.Summary summary = new ReportContent.Summary();
    summary.type = type(data);
    List<Map<String, Object>> variants = data.variants();
    if (variants.isEmpty()) {
      summary.status = BAD;
      summary.badge = "No result";
      summary.answer.add("The run has no results.");
      return summary;
    }
    switch (summary.type) {
      case "scale-down":
        scaleDown(summary, data, capacityLimit);
        break;
      case "compare":
        compare(summary, data, capacityLimit);
        break;
      default:
        single(summary, data, trace(data, variants.get(0)), capacityLimit);
        break;
    }
    caveats(summary, data);
    String status = summary.status == null ? OK : summary.status;
    for (Tile tile : summary.tiles) {
      status = worse(status, tile.status);
    }
    summary.status = status;
    return summary;
  }

  private static String worse(String a, String b) {
    List<String> order = Arrays.asList(INFO, OK, WARN, BAD);
    return order.indexOf(b) > order.indexOf(a) && !INFO.equals(b) ? b : a;
  }

  /** One variant: events, or a replay of the cluster as it is. */
  private static void single(ReportContent.Summary summary, RunData data, Trace t, Double limit) {
    boolean events = "events".equals(summary.type);
    boolean pass = "PASS".equals(t.status);
    summary.status = pass ? OK : BAD;
    summary.badge = pass ? "Passed" : "FAIL".equals(t.status) ? "Failed" : "Error";
    List<Segment> segments = segments(data, t.name);
    if ("ERROR".equals(t.status)) {
      summary.answer.add("The run stopped with an error: " + Plain.cut(t.reason, 300));
    } else if (events) {
      summary.answer.add(t.worstMissing == 0 ? "No partition lost its leader (top state)."
          : count(t.worstMissing, "partition") + " had no leader (top state) at round " + t.worstMissingRound
              + after(segments, t.worstMissingRound) + ".");
      StringBuilder moved = new StringBuilder(moved(t));
      Segment biggest = null;
      for (Segment segment : segments) {
        if (!segment.events.isEmpty() && (biggest == null
            || segment.replicas + segment.leaders > biggest.replicas + biggest.leaders)) {
          biggest = segment;
        }
      }
      if (biggest != null && segments.size() > 1 && biggest.replicas + biggest.leaders > 0) {
        moved.append("; the most after ").append(eventText(biggest)).append(" (round ").append(biggest.round)
            .append(": ").append(num(biggest.replicas)).append(" replicas, ").append(num(biggest.leaders))
            .append(" leaders)");
      }
      summary.answer.add(moved + ".");
    } else {
      String restart = "restart".equals(data.map(data.variants().get(0).get("settings")).get("firstRound"))
          ? "After a controller restart" : "Starting from the cluster as it is";
      summary.answer.add(t.replicas == 0 && t.leaders == 0
          ? restart + ", Helix moves nothing: the cluster is settled."
          : restart + ", Helix moved " + num(t.replicas) + " replicas and " + num(t.leaders) + " leaders"
              + (pass && !t.reason.startsWith("completed") ? " before it settled at round " + t.round : "") + ".");
      if (t.worstMissing > 0) {
        summary.answer.add(count(t.worstMissing, "partition") + " had no leader (top state) at round "
            + t.worstMissingRound + ".");
      }
    }
    if (!"ERROR".equals(t.status)) {
      String balance = balanceSentence(data, t);
      String peak = t.peak == null ? "" : "the busiest node peaked at " + pct(t.peak) + " " + t.peakKey
          + limitWords(t.peak, limit);
      summary.answer.add(balance.isEmpty() ? capitalize(peak) + "." : balance + (peak.isEmpty() ? "." : ", and "
          + peak + "."));
      if (t.endUnder > 0) {
        summary.answer.add(count(t.endUnder, "partition") + " were still short of replicas at the end.");
      }
      if ("FAIL".equals(t.status)) {
        summary.answer.add("It did not pass its exit rule: " + Plain.cut(t.reason, 200) + ".");
      }
    }
    summary.tiles.add(missingTile(t, segments));
    summary.tiles.add(underTile(t));
    summary.tiles.add(movedTile(t.replicas, t.leaders, "Data moved", "over the run"));
    summary.tiles.add(balanceTile(data, t));
    summary.tiles.add(peakTile(t, limit));
    summary.tiles.add(settledTile(t));
  }

  private static String moved(Trace t) {
    return t.replicas == 0 && t.leaders == 0 ? "Helix moved no replica and no leader"
        : "Helix moved " + num(t.replicas) + " replicas and " + num(t.leaders) + " leaders over the run";
  }

  private static String after(List<Segment> segments, int round) {
    Segment last = null;
    for (Segment segment : segments) {
      if (segment.round <= round && !segment.events.isEmpty()) {
        last = segment;
      }
    }
    return last == null ? "" : ", after " + eventText(last);
  }

  /** @return "kill zone:z01" for one event, "kill node_00 and 2 more" for several */
  static String eventText(Segment segment) {
    List<String> events = new ArrayList<>();
    for (String event : segment.events) {
      events.add(event.replaceAll(" \\(round \\d+\\)$", ""));
    }
    return events.size() <= 2 ? String.join(" and ", events) : events.get(0) + " and " + (events.size() - 1)
        + " more";
  }

  private static String balanceSentence(RunData data, Trace t) {
    if (t.balanceStart == null || t.balanceEnd == null) {
      return "";
    }
    String what = data.focusKey() != null ? "Leader balance on " + data.focusKey() : "Leader count balance";
    String from = Plain.ratio(t.balanceStart);
    String to = Plain.ratio(t.balanceEnd);
    return what + (from.equals(to) ? " stayed at " + to : " went from " + from + " to " + to) + " (1.0 is even)";
  }

  private static String limitWords(double value, Double limit) {
    if (limit != null) {
      return value >= limit ? ", above your " + num(limit) + "% limit" : ", within your " + num(limit) + "% limit";
    }
    return value > 100 ? ", above its full capacity" : "";
  }

  private static String capitalize(String text) {
    return text.isEmpty() ? text : Character.toUpperCase(text.charAt(0)) + text.substring(1);
  }

  private static Tile missingTile(Trace t, List<Segment> segments) {
    Tile tile = new Tile("Partitions without a leader (top state)", num(t.worstMissing),
        t.worstMissing == 0 ? "0 in every round" : "worst at round " + t.worstMissingRound
            + after(segments, t.worstMissingRound) + "; " + num(t.endMissing) + " at the end",
        t.worstMissing == 0 ? OK : BAD);
    tile.stats.put("missingTopState.worst", t.worstMissing);
    tile.stats.put("missingTopState.end", t.endMissing);
    return tile;
  }

  private static Tile underTile(Trace t) {
    Tile tile = new Tile("Partitions short of replicas", num(t.worstUnder),
        t.worstUnder == 0 ? "0 in every round" : "worst at round " + t.worstUnderRound + "; " + num(t.endUnder)
            + " at the end", t.worstUnder == 0 ? OK : t.endUnder > 0 ? WARN : INFO);
    tile.stats.put("underReplicated.worst", t.worstUnder);
    tile.stats.put("underReplicated.end", t.endUnder);
    return tile;
  }

  private static Tile movedTile(long replicas, long leaders, String label, String when) {
    Tile tile = replicas == 0 && leaders == 0 ? new Tile(label, "nothing", "no replica or leader moved " + when, INFO)
        : new Tile(label, count(replicas, "replica"), "and " + count(leaders, "leader") + " moved " + when, INFO);
    tile.stats.put("replicasMoved", replicas);
    tile.stats.put("leadersMoved", leaders);
    return tile;
  }

  private static Tile balanceTile(RunData data, Trace t) {
    String label = data.focusKey() != null ? "Leader balance (top state), " + data.focusKey()
        : "Leader count balance";
    if (t.balanceStart == null || t.balanceEnd == null) {
      return new Tile(label, "", "not measured", INFO);
    }
    String from = Plain.ratio(t.balanceStart);
    String to = Plain.ratio(t.balanceEnd);
    String detail = "busiest node ÷ average; 1.0 is even";
    if (t.balanceWorst != null && t.balanceWorst > Math.max(t.balanceStart, t.balanceEnd)
        && !Plain.ratio(t.balanceWorst).equals(to) && !Plain.ratio(t.balanceWorst).equals(from)) {
      detail = "worst " + Plain.ratio(t.balanceWorst) + " at round " + t.balanceWorstRound + "; 1.0 is even";
    }
    Tile tile = new Tile(label, from.equals(to) ? to + " (no change)" : from + " → " + to, detail,
        Double.parseDouble(to.replace(",", "")) > Double.parseDouble(from.replace(",", "")) ? WARN : INFO);
    tile.stats.put(t.balanceStat + ".start", t.balanceStart);
    tile.stats.put(t.balanceStat + ".end", t.balanceEnd);
    tile.stats.put(t.balanceStat + ".worst", t.balanceWorst);
    return tile;
  }

  private static Tile peakTile(Trace t, Double limit) {
    String label = "Busiest node" + (limit != null ? " (limit " + num(limit) + "%)" : "");
    if (t.peak == null) {
      return new Tile(label, "", "no capacity keys", INFO);
    }
    String detail = pct(t.peakStart) + " at the start, " + pct(t.peakEnd) + " at the end"
        + (t.peakRound > 0 ? "; peak at round " + t.peakRound : "") + (limit == null && t.peak > 100
        ? "; above full capacity" : "");
    Tile tile = new Tile(label, pct(t.peak) + " " + t.peakKey, detail,
        limit == null ? INFO : t.peak >= limit ? BAD : OK);
    tile.stats.put("maxUtil.all." + t.peakKey + ".peak", t.peak);
    tile.stats.put("maxUtil.all." + t.peakKey + ".start", t.peakStart);
    tile.stats.put("maxUtil.all." + t.peakKey + ".end", t.peakEnd);
    return tile;
  }

  private static Tile settledTile(Trace t) {
    String hours = t.simHours > 0 ? num(t.simHours) + " simulated hours" : "no simulated time passed";
    String failures = t.failures > 0 ? "; " + count(t.failures, "rebalance failure") : "";
    Tile tile;
    if ("PASS".equals(t.status)) {
      tile = new Tile("Settled", t.reason.startsWith("completed") ? "ran " + count(t.round, "round")
          : "at round " + t.round, hours + failures, t.failures > 0 ? WARN : OK);
    } else if ("FAIL".equals(t.status)) {
      tile = new Tile("Settled", "no", Plain.cut(t.reason, 120), BAD);
    } else {
      tile = new Tile("Settled", "error", Plain.cut(t.reason, 120), BAD);
    }
    tile.stats.put("round", t.round);
    tile.stats.put("simTime.hours", t.simHours);
    tile.stats.put("rebalanceFailures", t.failures);
    return tile;
  }

  /** Several variants without a search: the same key numbers side by side. */
  private static void compare(ReportContent.Summary summary, RunData data, Double limit) {
    List<Trace> traces = new ArrayList<>();
    for (Map<String, Object> variant : data.variants()) {
      traces.add(trace(data, variant));
    }
    boolean events = !data.list(data.map(data.summary.get("scenario")).get("events")).isEmpty();
    String focus = data.focusKey();
    List<String> header = new ArrayList<>(Arrays.asList("Alternative", "Changes", "Result",
        focus != null ? "Leader balance (top state), " + focus : "Leader count balance", "Busiest node, peak",
        "Replicas moved", "Leaders moved"));
    if (events) {
      header.add("Partitions without a leader, worst");
    }
    ReportContent.Table table = new ReportContent.Table(header.toArray(new String[0]));
    int passed = 0;
    Trace best = null;
    Trace fewest = null;
    List<String> unchanged = new ArrayList<>();
    List<String> failed = new ArrayList<>();
    List<String> lostLeaders = new ArrayList<>();
    for (int i = 0; i < traces.size(); i++) {
      Trace t = traces.get(i);
      Map<String, Object> settings = data.map(data.variants().get(i).get("settings"));
      boolean pass = "PASS".equals(t.status);
      if (pass) {
        passed++;
        if (t.balanceEnd != null && (best == null || t.balanceEnd < best.balanceEnd - 1e-9
            || (Math.abs(t.balanceEnd - best.balanceEnd) < 1e-9 && t.replicas + t.leaders < best.replicas
            + best.leaders))) {
          best = t;
        }
        if (t.replicas == 0 && t.leaders == 0) {
          unchanged.add(t.name);
        }
      } else {
        failed.add(t.name + " (" + Plain.cut(t.reason, 80) + ")");
      }
      if (t.worstMissing > 0) {
        lostLeaders.add(t.name + " (" + num(t.worstMissing) + ")");
      }
      List<String> row = new ArrayList<>(Arrays.asList(t.name, Plain.changes(settings), t.status,
          balance(t), t.peak == null ? "" : pct(t.peak) + " " + t.peakKey + limitWords(t.peak, limit)
              .replace(", above your", "; above the").replace(", within your", "; within the")
              .replace(", above its", "; above"), num(t.replicas), num(t.leaders)));
      if (events) {
        row.add(num(t.worstMissing));
      }
      table.row(row);
    }
    for (Trace t : traces) {
      if ("PASS".equals(t.status) && t.replicas + t.leaders > 0 && t != best && (fewest == null
          || t.replicas < fewest.replicas || (t.replicas == fewest.replicas && t.leaders < fewest.leaders))) {
        fewest = t;
      }
    }
    summary.status = passed == traces.size() ? OK : passed == 0 ? BAD : WARN;
    summary.badge = passed + " of " + traces.size() + " passed";
    boolean evener = best != null && best.balanceStart != null
        && Double.parseDouble(Plain.ratio(best.balanceEnd)) < Double.parseDouble(Plain.ratio(best.balanceStart));
    if (evener) {
      table.highlight = traces.indexOf(best);
      summary.answer.add("Most even leader (top state) load at the end: " + best.name + " ("
          + balance(best) + (focus != null ? " on " + focus : "") + "), moving " + num(best.replicas)
          + " replicas and " + num(best.leaders) + " leaders.");
      summary.comparedNote = "Highlighted: the most even leader load at the end (busiest node ÷ average, "
          + "1.0 is even).";
    } else if (best != null && best.balanceStart != null) {
      summary.answer.add("None of them makes leader (top state) load more even than at the start ("
          + Plain.ratio(best.balanceStart) + (focus != null ? " on " + focus : "") + ", where 1.0 is even).");
      best = null;
    }
    if (fewest != null && fewest != best) {
      String balance = balance(fewest);
      summary.answer.add("Least movement among " + (best != null ? "the others" : "those") + " that change "
          + "anything: " + fewest.name + " ("
          + num(fewest.replicas) + " replicas, " + num(fewest.leaders) + " leaders; leader balance "
          + (balance.endsWith(" (no change)") ? "stays at " + balance.replace(" (no change)", "") : balance) + ").");
    }
    if (!unchanged.isEmpty()) {
      summary.answer.add((unchanged.size() == traces.size() ? "None of them moves anything: "
          : "No change from the start: ") + Plain.and(unchanged) + ".");
    }
    if (events) {
      summary.answer.add(lostLeaders.isEmpty() ? "No partition lost its leader in any alternative."
          : "Partitions without a leader (worst round): " + Plain.and(lostLeaders) + ".");
    }
    if (!failed.isEmpty()) {
      summary.answer.add("Failed: " + Plain.and(failed) + ".");
    }
    summary.compared = table;
  }

  private static String balance(Trace t) {
    if (t.balanceStart == null || t.balanceEnd == null) {
      return "";
    }
    String from = Plain.ratio(t.balanceStart);
    String to = Plain.ratio(t.balanceEnd);
    return from.equals(to) ? to + " (no change)" : from + " → " + to;
  }

  /** A scale-down search: the first variant is the headline answer. */
  private static void scaleDown(ReportContent.Summary summary, RunData data, Double limit) {
    List<Map<String, Object>> variants = data.variants();
    Map<String, Object> headline = variants.get(0);
    Map<String, Object> result = data.map(headline.get("search"));
    String status = String.valueOf(headline.get("status"));
    String reason = String.valueOf(headline.get("reason"));
    if (result.isEmpty()) {
      summary.status = BAD;
      summary.badge = "Error";
      summary.answer.add("The search for " + headline.get("name") + " stopped with an error: "
          + Plain.cut(reason, 300));
      return;
    }
    int k = intOf(result.get("maxRemovable"), -1);
    long serving = whole(result.get(result.get("listedInstances") != null ? "listedInstances" : "servingInstances"));
    String requirement = requirement(data, result);
    Map<String, Object> failure = data.map(result.get("firstInfeasible"));
    Plain.Cause cause = !failure.isEmpty() ? Plain.cause(String.valueOf(failure.get("reason")))
        : k < 0 ? Plain.cause(reason) : null;
    summary.badge = k < 0 ? "Answer: none" : "Answer: " + count(k, "node");
    summary.status = "PASS".equals(status) && k > 0 ? OK : k == 0 && "PASS".equals(status) ? WARN : BAD;
    String nodes = result.get("listedInstances") != null ? " listed" : "";
    if (k > 0) {
      summary.answer.add("You can remove " + (k == serving && !nodes.isEmpty() ? "all " + k : k + " of " + serving)
          + nodes + " nodes (" + perZone(data, result) + ")" + (requirement.isEmpty()
          ? " and WAGED still places every replica." : " and still " + requirement + "."));
      summary.answer.add(("list".equals(result.get("strategy")) ? "In the order given: "
          : "Removal order " + result.get("strategy") + " takes ") + names(data.list(result.get("removed"))) + ".");
    } else if (k == 0) {
      summary.answer.add("No node can go" + (requirement.isEmpty() ? "" : " if the cluster must " + requirement)
          + ".");
    } else {
      summary.answer.add("No node can go: even as it is, the cluster does not meet the requirement"
          + (requirement.isEmpty() ? "" : " (" + requirement + ")") + ".");
    }
    if (cause != null) {
      String which = k >= 0 && failure.get("k") != null ? "Removing " + failure.get("k") + " fails" : "It fails";
      summary.answer.add(which + ": " + (cause.where.isEmpty() ? "" : cause.where + ", ") + cause.plain + ".");
    }
    Map.Entry<String, Double> busiest = hottest(data, result);
    if (limit != null && busiest != null && k > 0) {
      summary.answer.add("The busiest node would be at " + pct(busiest.getValue()) + " " + busiest.getKey()
          + (busiest.getValue() >= limit ? ", above your " : ", within your ") + num(limit) + "% limit.");
    }
    String range = range(data);
    if (range != null) {
      summary.answer.add(range);
    }
    if ("FAIL".equals(status) && reason.contains("(needs at least ")) {
      summary.answer.add("That is fewer than the " + reason.replaceAll(".*\\(needs at least (\\d+)\\).*", "$1")
          + " you need.");
    } else if ("FAIL".equals(status) && reason.startsWith("timeout")) {
      summary.answer.add("The search ran out of time; this is the best it found.");
    }

    Map<String, Object> perZoneAfter = data.map(result.get("servingPerZoneAfter"));
    Tile removable = new Tile("Nodes that can go", k < 0 ? "none" : k + " of " + serving + nodes,
        k > 0 ? perZone(data, result) + left(perZoneAfter) : k == 0 ? "the first removal already fails"
            : "fails even as it is", summary.status);
    removable.stats.put("maxRemovable", k);
    removable.stats.put("servingInstances", serving);
    summary.tiles.add(removable);
    Tile stop = cause == null ? new Tile("What stops one more", "nothing found",
        "search stopped at " + num(result.getOrDefault("searchedUpTo", serving)), INFO)
        : new Tile("What stops one more", cause.brief, (k >= 0 && failure.get("k") != null ? "removing "
            + failure.get("k") : "as it is") + (cause.where.isEmpty() ? "" : ", " + cause.where), INFO);
    if (cause != null) {
      stop.stats.put("failsAt", failure.get("k"));
      stop.stats.put("reason", !failure.isEmpty() ? failure.get("reason") : reason);
    }
    summary.tiles.add(stop);
    summary.tiles.add(hottestTile(data, result, limit, k));
    summary.tiles.add(inflightTile(data, result, limit, k));
    Map<String, Object> end = data.map(headline.get("end"));
    summary.tiles.add(movedTile(whole(end.get("moves.replicas")), whole(end.get("moves.topState")),
        "Data moved by the removal", "by the removal"));
    summary.tiles.add(balanceTile(data, trace(data, headline)));

    if (variants.size() > 1) {
      ReportContent.Table table = new ReportContent.Table("Alternative", "Removal order", "Also required",
          "Nodes that can go", "Busiest node after", "What stops one more");
      for (Map<String, Object> variant : variants) {
        Map<String, Object> r = data.map(variant.get("search"));
        if (r.isEmpty()) {
          table.row(Arrays.asList(String.valueOf(variant.get("name")), "", "", "error", "",
              Plain.cut(String.valueOf(variant.get("reason")), 80)));
          continue;
        }
        int removed = intOf(r.get("maxRemovable"), -1);
        Map<String, Object> f = data.map(r.get("firstInfeasible"));
        Plain.Cause c = !f.isEmpty() ? Plain.cause(String.valueOf(f.get("reason")))
            : removed < 0 ? Plain.cause(String.valueOf(variant.get("reason"))) : null;
        String req = requirement(data, r);
        Map.Entry<String, Double> hot = hottest(data, r);
        table.row(Arrays.asList(String.valueOf(variant.get("name")), String.valueOf(r.get("strategy")),
            req.isEmpty() ? "nothing more" : req, removed < 0 ? "none" : removed + " of "
                + num(r.get("servingInstances")), hot == null ? "" : pct(hot.getValue()) + " " + hot.getKey()
                + (limit != null && hot.getValue() >= limit ? " (above the limit)" : ""),
            c == null ? "" : c.brief + (c.where.isEmpty() ? "" : ", " + c.where)));
      }
      table.highlight = 0;
      summary.compared = table;
      summary.comparedNote = "Highlighted: the headline answer above (the scenario's first alternative).";
    }
  }

  /** @return "1 per zone" or "z00 2, z01 1" */
  private static String perZone(RunData data, Map<String, Object> result) {
    Map<String, Object> removed = data.map(result.get("removedPerZone"));
    Map<String, Object> before = data.map(result.get("servingPerZoneBefore"));
    Set<Long> counts = new LinkedHashSet<>();
    for (String zone : before.keySet()) {
      counts.add(whole(removed.getOrDefault(zone, 0)));
    }
    if (counts.size() == 1 && before.size() > 1) {
      return counts.iterator().next() + " per zone";
    }
    Set<Long> nonZero = new LinkedHashSet<>();
    List<String> zones = new ArrayList<>();
    removed.forEach((zone, n) -> {
      if (whole(n) > 0) {
        nonZero.add(whole(n));
        zones.add(zone);
      }
    });
    if (nonZero.size() == 1 && zones.size() > 1) {
      boolean numbered = zones.stream().allMatch(z -> z.matches("\\d+"));
      return nonZero.iterator().next() + " each from " + (numbered ? "zones " + Plain.and(zones) : Plain.and(zones));
    }
    List<String> parts = new ArrayList<>();
    removed.forEach((zone, n) -> parts.add(Plain.zone(zone) + ": " + num(n)));
    return String.join(", ", parts);
  }

  /** @return "; 5 left in each zone" or "; left: z00 5, z01 4" */
  private static String left(Map<String, Object> after) {
    if (after.isEmpty()) {
      return "";
    }
    Set<Long> counts = new LinkedHashSet<>();
    after.values().forEach(n -> counts.add(whole(n)));
    if (counts.size() == 1) {
      return "; " + counts.iterator().next() + " left in each zone";
    }
    List<String> parts = new ArrayList<>();
    after.forEach((zone, n) -> parts.add(Plain.zone(zone) + ": " + num(n)));
    return "; left: " + String.join(", ", parts);
  }

  private static String names(List<Object> nodes) {
    List<String> names = new ArrayList<>();
    for (Object node : nodes) {
      names.add(String.valueOf(node));
    }
    if (names.size() > 8) {
      return String.join(", ", names.subList(0, 8)) + " and " + (names.size() - 8) + " more";
    }
    return Plain.and(names);
  }

  /** @return what a removal must still allow, in plain words, or "" for placement only */
  static String requirement(RunData data, Map<String, Object> result) {
    List<String> parts = new ArrayList<>();
    String outage = String.valueOf(result.getOrDefault("tolerateZoneOutage", "none"));
    String loss = String.valueOf(result.getOrDefault("tolerateZoneLoss", "none"));
    if (!"none".equals(outage)) {
      parts.add("ride out an outage of " + ("every".equals(outage) ? "any one zone" : "the largest zone")
          + " (back within the delay window)");
    }
    if (!"none".equals(loss)) {
      parts.add("survive losing " + ("every".equals(loss) ? "any one zone" : "the largest zone") + " for good");
    }
    List<String> reserve = new ArrayList<>();
    data.map(result.get("reserve")).forEach((key, percent) -> reserve.add(num(percent) + "% " + key));
    if (!reserve.isEmpty()) {
      parts.add("keep " + Plain.and(reserve) + " free on every node");
    }
    if (result.get("scaleCapacity") != null) {
      parts.add("resize capacity as it goes (" + result.get("scaleCapacity").toString().replace("instances", "nodes")
          + ")");
    }
    return Plain.and(parts);
  }

  /** @return the key with the highest utilization on the busiest node after the removal (full capacity) */
  private static Map.Entry<String, Double> hottest(RunData data, Map<String, Object> result) {
    Map.Entry<String, Double> top = null;
    for (Map.Entry<String, Object> entry : data.map(result.get("hottest")).entrySet()) {
      Double util = real(data.map(entry.getValue()).get("utilPct"));
      if (util != null && (top == null || util > top.getValue())) {
        top = new java.util.AbstractMap.SimpleEntry<>(entry.getKey(), util);
      }
    }
    return top;
  }

  private static Tile hottestTile(RunData data, Map<String, Object> result, Double limit, int k) {
    String label = "Busiest node after removal" + (limit != null ? " (limit " + num(limit) + "%)" : "");
    Map<String, Object> hottest = data.map(result.get("hottest"));
    Map.Entry<String, Double> top = hottest(data, result);
    if (top == null) {
      return new Tile(label, "", k > 0 ? "not measured" : "no removal passed", INFO);
    }
    List<String> others = new ArrayList<>();
    hottest.forEach((key, value) -> {
      if (!key.equals(top.getKey())) {
        others.add(key + " " + pct(data.map(value).get("utilPct")));
      }
    });
    Map<String, Object> node = data.map(hottest.get(top.getKey()));
    String detail = node.get("instance") + (others.isEmpty() ? "" : "; busiest on " + String.join(", ", others))
        + (limit == null && top.getValue() > 100 ? "; above full capacity" : "");
    Tile tile = new Tile(label, pct(top.getValue()) + " " + top.getKey(), detail,
        limit == null ? INFO : top.getValue() >= limit ? BAD : OK);
    hottest.forEach((key, value) -> tile.stats.put("hottest." + key, data.map(value).get("utilPct")));
    return tile;
  }

  private static Tile inflightTile(RunData data, Map<String, Object> result, Double limit, int k) {
    String label = "Peak while replicas move" + (limit != null ? " (limit " + num(limit) + "%)" : "");
    String key = null;
    Double peak = null;
    for (String capacityKey : data.capacityKeys()) {
      Double value = real(result.get("inflight.maxUtil.all." + capacityKey));
      if (value != null && (peak == null || value > peak)) {
        peak = value;
        key = capacityKey;
      }
    }
    if (peak == null || k <= 0) {
      return new Tile(label, "", k <= 0 ? "nothing removed" : "not measured", INFO);
    }
    Tile tile = new Tile(label, pct(peak) + " " + key, "the old replicas serve until the new ones are up"
        + (limit == null && peak > 100 ? "; above full capacity" : ""),
        limit == null ? INFO : peak >= limit ? BAD : OK);
    tile.stats.put("inflight.maxUtil.all." + key, peak);
    return tile;
  }

  /** @return the lowest and highest answer across removal orders with the headline's requirement, if several */
  private static String range(RunData data) {
    List<Map<String, Object>> variants = data.variants();
    String signature = signature(data, variants.get(0));
    List<Object[]> answers = new ArrayList<>();
    for (Map<String, Object> variant : variants) {
      Map<String, Object> r = data.map(variant.get("search"));
      if (!r.isEmpty() && signature.equals(signature(data, variant)) && r.get("maxRemovable") instanceof Number) {
        String order = String.valueOf(r.get("strategy"));
        String name = String.valueOf(variant.get("name"));
        answers.add(new Object[]{((Number) r.get("maxRemovable")).intValue(), name.equals(order) ? order
            : name + ", " + order + " order"});
      }
    }
    List<Object> orders = new ArrayList<>();
    answers.forEach(a -> orders.add(a[1]));
    if (orders.size() < 2) {
      return null;
    }
    answers.sort(Comparator.comparingInt((Object[] a) -> (Integer) a[0]));
    Object[] low = answers.get(0);
    Object[] high = answers.get(answers.size() - 1);
    if (low[0].equals(high[0])) {
      return "Every one of the " + orders.size() + " removal orders tried with this requirement gives " + low[0]
          + ".";
    }
    return "Across the " + orders.size() + " removal orders tried with this requirement, the answer is " + low[0]
        + " (" + low[1] + ") to " + high[0] + " (" + high[1] + "); if you cannot choose which nodes go, count on "
        + low[0] + ".";
  }

  /** @return what makes two searches answer the same question, apart from the removal order */
  static String signature(RunData data, Map<String, Object> variant) {
    Map<String, Object> result = data.map(variant.get("search"));
    return result.getOrDefault("tolerateZoneLoss", "none") + "|" + result.getOrDefault("tolerateZoneOutage", "none")
        + "|" + result.getOrDefault("nonServing", "kept") + "|" + data.map(result.get("reserve")) + "|"
        + result.get("listedInstances") + "|" + result.get("scaleCapacity") + "|"
        + Plain.changes(data.map(variant.get("settings")));
  }

  /** At most three caveats, picked by rules, most important first. */
  private static void caveats(ReportContent.Summary summary, RunData data) {
    List<String> caveats = new ArrayList<>();
    Map<String, Object> cluster = data.map(data.summary.get("cluster"));
    List<String> flags = new ArrayList<>();
    data.list(cluster.get("fidelity")).forEach(flag -> flags.add(String.valueOf(flag)));
    int fidelity = 0;
    for (Map.Entry<String, String> entry : Plain.FIDELITY.entrySet()) {
      if (flags.contains(entry.getKey()) && fidelity < 2) {
        caveats.add(entry.getValue());
        fidelity++;
      }
    }
    data.rounds.forEach((variant, records) -> {
      List<Integer> rounds = new ArrayList<>();
      for (Map<String, Object> record : records) {
        if (whole(data.map(record.get("stats")).get("maintenance")) > 0) {
          rounds.add(((Number) record.get("round")).intValue());
        }
      }
      if (!rounds.isEmpty()) {
        caveats.add("The controller was in maintenance mode in " + ("scale-down".equals(summary.type) ? "probe"
            : "round") + (rounds.size() > 1 ? "s " : " ") + ReportBuilder.ranges(rounds)
            + (data.variants().size() > 1 ? " (" + variant + ")" : "") + ": it moves nothing then.");
      }
    });
    for (Map<String, Object> variant : data.variants()) {
      Map<String, Object> result = data.map(variant.get("search"));
      long unset = whole(result.get("minActiveUnset"));
      if (unset > 0 && !"none".equals(result.getOrDefault("tolerateZoneOutage", "none"))) {
        long total = whole(result.get("minActiveResources"));
        caveats.add((unset == total ? "None of the " + count(total, "resource") + " sets"
            : count(unset, "resource") + " of " + num(total) + " do not set") + " MIN_ACTIVE_REPLICAS, so Helix "
            + "wants all their replicas up: in a zone outage it adds temporary replicas right away, even within the "
            + "delay window. A lower MIN_ACTIVE_REPLICAS may allow more removals; not simulated here.");
        break;
      }
    }
    Object controller = cluster.get("controllerHelixVersion");
    Object tool = data.summary.get("toolHelixVersion");
    if (controller != null && tool != null && !controller.equals(tool)) {
      caveats.add("Simulated with Helix " + tool + "; your controller runs " + controller
          + ", so results may differ.");
    }
    if ("spec".equals(cluster.get("source"))) {
      caveats.add("This is a generated cluster, not a copy of yours: use a copy of your cluster for numbers you "
          + "can act on.");
    }
    if (!"local".equals(data.map(data.summary.get("scenario")).get("mode"))) {
      caveats.add("Dry run: each round is one controller pass with every change applied at once, not production "
          + "time; in production, copying replicas takes longer.");
    } else {
      caveats.add("Local cluster: a real controller and nodes run in one process with time compressed, so "
          + "simulated hours also count the time rounds take to settle.");
    }
    summary.caveats.addAll(caveats.subList(0, Math.min(MAX_CAVEATS, caveats.size())));
  }

  /** @return the summary as data, for summary.json */
  static Map<String, Object> toJson(ReportContent report, RunData data, Double capacityLimit) {
    ReportContent.Summary summary = report.summary;
    Map<String, Object> json = new LinkedHashMap<>();
    json.put("format", 1);
    json.put("type", summary.type);
    json.put("question", report.title);
    json.put("cluster", report.subtitle);
    json.put("status", summary.status);
    json.put("badge", summary.badge);
    json.put("headlineAlternative", data.variants().isEmpty() ? null : data.variants().get(0).get("name"));
    json.put("capacityLimitPct", capacityLimit);
    json.put("answer", summary.answer);
    List<Map<String, Object>> tiles = new ArrayList<>();
    for (Tile tile : summary.tiles) {
      Map<String, Object> map = new LinkedHashMap<>();
      map.put("label", tile.label);
      map.put("value", tile.value);
      map.put("detail", tile.detail);
      map.put("status", tile.status);
      map.put("stats", tile.stats);
      tiles.add(map);
    }
    json.put("keyNumbers", tiles);
    if (summary.compared != null) {
      Map<String, Object> compared = new LinkedHashMap<>();
      compared.put("columns", summary.compared.header);
      compared.put("rows", summary.compared.rows);
      compared.put("highlightedRow", summary.compared.highlight);
      compared.put("note", summary.comparedNote);
      json.put("compared", compared);
    }
    json.put("goodToKnow", summary.caveats);
    List<String> files = new ArrayList<>(Arrays.asList("run.json", "rounds.jsonl"));
    files.addAll(report.files.keySet());
    json.put("files", files);
    return json;
  }

  static long whole(Object value) {
    return value instanceof Number ? ((Number) value).longValue() : 0;
  }

  static Double real(Object value) {
    return value instanceof Number ? ((Number) value).doubleValue() : null;
  }

  private static int intOf(Object value, int fallback) {
    return value instanceof Number ? ((Number) value).intValue() : fallback;
  }
}
