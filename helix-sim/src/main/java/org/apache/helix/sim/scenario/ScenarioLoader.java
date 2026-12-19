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

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.helix.sim.engine.EngineSettings;
import org.apache.helix.sim.run.Condition;
import org.apache.helix.sim.util.Durations;
import org.yaml.snakeyaml.Yaml;

/** Reads scenario YAML files and bundled presets ({@code preset:<name>}). */
public final class ScenarioLoader {
  public static final Set<String> EVENT_KINDS = Collections.unmodifiableSet(new LinkedHashSet<>(Arrays.asList(
      "disable", "enable", "setOperation", "kill", "revive", "restart", "addNode", "removeNode",
      "capacity", "weights", "addResource", "removeResource", "partitions", "replicas",
      "clusterConfig", "constraintWeights", "maintenance", "advanceClock", "restartController",
      "onDemandRebalance", "random")));
  public static final List<String> PRESETS = Collections.unmodifiableList(
      Arrays.asList("replay", "rca", "levers", "rehome", "converge", "restart-all", "scale-down",
          "scale-down-worst-case"));
  private static final Set<String> TIMING = new LinkedHashSet<>(Arrays.asList("at", "every", "from", "times"));

  private ScenarioLoader() {
  }

  public static Scenario load(String pathOrPreset) throws IOException {
    Map<String, Object> map;
    if (pathOrPreset.startsWith("preset:")) {
      String name = pathOrPreset.substring("preset:".length());
      try (InputStream in = ScenarioLoader.class.getResourceAsStream("/presets/" + name + ".yaml")) {
        if (in == null) {
          throw new IOException("Unknown preset '" + name + "'; presets: " + PRESETS);
        }
        map = yaml(new InputStreamReader(in, StandardCharsets.UTF_8), pathOrPreset);
      }
    } else {
      Path path = Paths.get(pathOrPreset);
      try (Reader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
        map = yaml(reader, pathOrPreset);
      }
    }
    return fromMap(map);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> yaml(Reader reader, String name) throws IOException {
    Object loaded = new Yaml().load(reader);
    if (!(loaded instanceof Map)) {
      throw new IOException(name + " does not contain a YAML map");
    }
    return (Map<String, Object>) loaded;
  }

  @SuppressWarnings("unchecked")
  public static Scenario fromMap(Map<String, Object> map) {
    Scenario scenario = new Scenario();
    scenario.source = map;
    for (String key : map.keySet()) {
      if (!Arrays.asList("name", "description", "requires", "mode", "focusKey", "seed", "settings",
          "clusterConfig", "variants", "events", "exit", "report", "search").contains(key)) {
        throw new IllegalArgumentException("Unknown scenario field '" + key + "'");
      }
    }
    scenario.name = string(map.get("name"), scenario.name);
    scenario.description = string(map.get("description"), null);
    if (map.get("requires") != null) {
      String requires = string(map.get("requires"), null);
      if (!"waged".equals(requires)) {
        throw new IllegalArgumentException("requires must be waged");
      }
      scenario.requiresWaged = true;
    }
    scenario.mode = string(map.get("mode"), scenario.mode).toLowerCase(Locale.ROOT);
    if (!scenario.mode.equals("dry-run") && !scenario.mode.equals("local")) {
      throw new IllegalArgumentException("mode must be dry-run or local");
    }
    scenario.focusKey = string(map.get("focusKey"), null);
    if (map.get("seed") != null) {
      scenario.seed = ((Number) map.get("seed")).longValue();
    }
    if (map.get("settings") != null) {
      settings(scenario.settings, (Map<String, Object>) map.get("settings"));
    }
    if (map.get("clusterConfig") != null) {
      scenario.clusterConfig = (Map<String, Object>) map.get("clusterConfig");
    }
    Map<String, Object> variants = map.get("variants") == null ? null : (Map<String, Object>) map.get("variants");
    if (variants == null || variants.isEmpty()) {
      Scenario.Variant variant = new Scenario.Variant();
      variant.name = "default";
      scenario.variants.put(variant.name, variant);
    } else {
      variants.forEach((name, value) -> scenario.variants.put(name,
          variant(name, value == null ? Collections.emptyMap() : (Map<String, Object>) value)));
    }
    if (map.get("events") != null) {
      for (Object item : (List<Object>) map.get("events")) {
        scenario.events.add(event((Map<String, Object>) item));
      }
    }
    if (map.get("exit") != null) {
      exit(scenario, (Map<String, Object>) map.get("exit"));
    }
    if (map.get("report") != null) {
      report(scenario.report, (Map<String, Object>) map.get("report"));
    }
    if (map.get("search") != null) {
      scenario.search = search((Map<String, Object>) map.get("search"));
      if (!scenario.mode.equals("dry-run")) {
        throw new IllegalArgumentException("A scale-down search runs in dry-run mode only");
      }
      if (!scenario.events.isEmpty()) {
        throw new IllegalArgumentException(
            "A scale-down search does not take events; set the cluster up with clusterConfig or variants");
      }
    } else {
      for (Scenario.Variant variant : scenario.variants.values()) {
        if (variant.reserve != null) {
          throw new IllegalArgumentException("reserve in variant " + variant.name + " needs a scale-down search");
        }
      }
    }
    return scenario;
  }

  @SuppressWarnings("unchecked")
  static void settings(EngineSettings settings, Map<String, Object> map) {
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      switch (entry.getKey()) {
        case "pass":
          settings.pass = enumValue(EngineSettings.Pass.class, value);
          break;
        case "activeNodes":
          settings.activeNodes = enumValue(EngineSettings.ActiveNodes.class, value);
          break;
        case "firstRound":
          settings.firstRound = enumValue(EngineSettings.FirstRound.class, value);
          break;
        case "constraintWeights":
          settings.constraintWeights.putAll(weights((Map<String, Object>) value));
          break;
        case "local":
          local(settings, (Map<String, Object>) value);
          break;
        default:
          throw new IllegalArgumentException("Unknown settings field '" + entry.getKey() + "'");
      }
    }
  }

  private static void local(EngineSettings settings, Map<String, Object> map) {
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      switch (entry.getKey()) {
        case "timeCompression":
          settings.timeCompression = ((Number) value).longValue();
          break;
        case "roundTimeout":
          settings.roundTimeoutMillis = Durations.parseMillis(value);
          break;
        case "settleQuiet":
          settings.settleQuietMillis = Durations.parseMillis(value);
          break;
        case "transitionLatency":
          settings.transitionLatencyMillis = Durations.parseMillis(value);
          break;
        case "participants":
          settings.participants = value.toString();
          break;
        case "realParticipantLimit":
          settings.realParticipantLimit = ((Number) value).intValue();
          break;
        default:
          throw new IllegalArgumentException("Unknown settings.local field '" + entry.getKey() + "'");
      }
    }
  }

  public static Map<String, Float> weights(Map<String, Object> map) {
    Map<String, Float> weights = new LinkedHashMap<>();
    map.forEach((k, v) -> {
      float weight;
      try {
        weight = Float.parseFloat(String.valueOf(v));
      } catch (NumberFormatException e) {
        weight = Float.NaN;
      }
      if (!Float.isFinite(weight) || weight < 0) {
        throw new IllegalArgumentException("Constraint weight " + k + " must be a finite number of at least 0, got "
            + v);
      }
      weights.put(EngineSettings.constraintName(k), weight);
    });
    return weights;
  }

  @SuppressWarnings("unchecked")
  private static Scenario.Variant variant(String name, Map<String, Object> map) {
    Scenario.Variant variant = new Scenario.Variant();
    variant.name = name;
    variant.source = map;
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      switch (entry.getKey()) {
        case "constraintWeights":
          variant.constraintWeights.putAll(weights((Map<String, Object>) value));
          break;
        case "clusterConfig":
          variant.clusterConfig = (Map<String, Object>) value;
          break;
        case "pass":
          variant.pass = enumValue(EngineSettings.Pass.class, value);
          break;
        case "activeNodes":
          variant.activeNodes = enumValue(EngineSettings.ActiveNodes.class, value);
          break;
        case "firstRound":
          variant.firstRound = enumValue(EngineSettings.FirstRound.class, value);
          break;
        case "searchStrategy":
          variant.searchStrategy = RemovalOrder.Strategy.parse(value.toString());
          break;
        case "tolerateZoneLoss":
          variant.zoneLoss = zoneLoss(value);
          break;
        case "tolerateZoneOutage":
          variant.zoneOutage = zoneLoss(value);
          break;
        case "outageFeasibleIf":
          variant.outageFeasibleIf = Condition.parse(value.toString());
          break;
        case "nonServing":
          variant.nonServing = nonServing(value);
          break;
        case "seed":
          variant.seed = ((Number) value).longValue();
          break;
        case "scaleCapacity":
          variant.scaleCapacity = capacityScaling(name, (Map<String, Object>) value);
          break;
        case "reserve":
          variant.reserve = reserve("variant " + name, value);
          break;
        default:
          throw new IllegalArgumentException("Unknown field '" + entry.getKey() + "' in variant " + name);
      }
    }
    return variant;
  }

  private static Scenario.CapacityScaling capacityScaling(String variant, Map<String, Object> map) {
    Scenario.CapacityScaling scaling = new Scenario.CapacityScaling();
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      switch (entry.getKey()) {
        case "key":
          scaling.key = entry.getValue().toString();
          break;
        case "factor":
          scaling.factor = Double.parseDouble(entry.getValue().toString());
          break;
        case "min":
          scaling.min = Long.parseLong(entry.getValue().toString());
          break;
        default:
          throw new IllegalArgumentException("Unknown scaleCapacity field '" + entry.getKey() + "' in variant "
              + variant + " (key, factor, min)");
      }
    }
    if (scaling.factor <= 0) {
      throw new IllegalArgumentException("scaleCapacity in variant " + variant + " needs a factor above 0");
    }
    return scaling;
  }

  /** @return capacity key to a percent from 0 up to, not including, 100 */
  @SuppressWarnings("unchecked")
  private static Map<String, Double> reserve(String where, Object value) {
    if (!(value instanceof Map)) {
      throw new IllegalArgumentException("reserve in " + where + " must map capacity keys to a percent, "
          + "for example {CU: 10}");
    }
    Map<String, Double> reserve = new LinkedHashMap<>();
    for (Map.Entry<String, Object> entry : ((Map<String, Object>) value).entrySet()) {
      double percent = Double.parseDouble(entry.getValue().toString());
      if (percent < 0 || percent >= 100) {
        throw new IllegalArgumentException("reserve " + entry.getKey() + " in " + where
            + " must be a percent from 0 to below 100, got " + entry.getValue());
      }
      reserve.put(entry.getKey(), percent);
    }
    return reserve;
  }

  /** @return keep, remove, revive or window */
  private static String nonServing(Object value) {
    String mode = String.valueOf(value);
    if (!"keep".equals(mode) && !"remove".equals(mode) && !"revive".equals(mode) && !"window".equals(mode)) {
      throw new IllegalArgumentException("nonServing must be keep, remove, revive or window");
    }
    return mode;
  }

  /** @return largest, every, or none for no zone-loss check */
  private static String zoneLoss(Object value) {
    String zoneLoss = String.valueOf(value).toLowerCase(Locale.ROOT);
    if (zoneLoss.equals("false") || zoneLoss.equals("none")) {
      return "none";
    }
    if (zoneLoss.equals("largest") || zoneLoss.equals("every")) {
      return zoneLoss;
    }
    throw new IllegalArgumentException("tolerateZoneLoss and tolerateZoneOutage must be largest, every or none");
  }

  @SuppressWarnings("unchecked")
  private static Scenario.SearchSpec search(Map<String, Object> map) {
    Scenario.SearchSpec search = new Scenario.SearchSpec();
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      switch (entry.getKey()) {
        case "removeNodes":
          for (Map.Entry<String, Object> option : ((Map<String, Object>) value).entrySet()) {
            Object v = option.getValue();
            switch (option.getKey()) {
              case "strategy":
                search.strategy = RemovalOrder.Strategy.parse(v.toString());
                break;
              case "method":
                search.method = v.toString().toLowerCase(Locale.ROOT);
                if (!search.method.equals("binary") && !search.method.equals("linear")) {
                  throw new IllegalArgumentException("search method must be binary or linear");
                }
                break;
              case "step":
                search.step = Math.max(1, ((Number) v).intValue());
                break;
              case "max":
                search.max = ((Number) v).intValue();
                break;
              case "as":
                if (!"evacuate".equals(v) && !"delete".equals(v)) {
                  throw new IllegalArgumentException("search.removeNodes.as must be evacuate or delete");
                }
                search.evacuate = "evacuate".equals(v);
                break;
              case "maxEvacuationRounds":
                search.maxEvacuationRounds = Math.max(1, ((Number) v).intValue());
                break;
              case "nodes":
                search.nodes = new ArrayList<>();
                for (Object node : v instanceof List ? (List<Object>) v : Arrays.asList(v.toString().split(","))) {
                  if (!node.toString().trim().isEmpty()) {
                    search.nodes.add(node.toString().trim());
                  }
                }
                if (search.nodes.isEmpty()) {
                  throw new IllegalArgumentException("search.removeNodes.nodes needs at least one instance");
                }
                break;
              default:
                throw new IllegalArgumentException("Unknown search.removeNodes field '" + option.getKey() + "'");
            }
          }
          break;
        case "feasibleIf":
          search.feasibleIf = Condition.parse(value.toString());
          break;
        case "requireAtLeast":
          search.requireAtLeast = ((Number) value).intValue();
          break;
        case "tolerateZoneLoss":
          search.zoneLoss = zoneLoss(value);
          break;
        case "tolerateZoneOutage":
          search.zoneOutage = zoneLoss(value);
          break;
        case "outageFeasibleIf":
          search.outageFeasibleIf = Condition.parse(value.toString());
          break;
        case "nonServing":
          search.nonServing = nonServing(value);
          break;
        case "reserve":
          search.reserve = reserve("search", value);
          break;
        default:
          throw new IllegalArgumentException("Unknown search field '" + entry.getKey() + "'");
      }
    }
    return search;
  }

  private static EventSpec event(Map<String, Object> map) {
    EventSpec event = new EventSpec();
    event.source = map;
    List<String> kinds = new ArrayList<>();
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      if (TIMING.contains(entry.getKey())) {
        continue;
      }
      if (!EVENT_KINDS.contains(entry.getKey())) {
        throw new IllegalArgumentException("Unknown event '" + entry.getKey() + "'; events: " + EVENT_KINDS);
      }
      kinds.add(entry.getKey());
    }
    if (kinds.size() != 1) {
      throw new IllegalArgumentException("Each event needs exactly one kind, got " + kinds + " in " + map);
    }
    event.kind = kinds.get(0);
    event.args = map.get(event.kind);
    if (map.get("at") != null) {
      event.at = ((Number) map.get("at")).intValue();
    } else if (map.get("every") != null) {
      event.every = ((Number) map.get("every")).intValue();
      if (map.get("from") != null) {
        event.from = ((Number) map.get("from")).intValue();
      }
      if (map.get("times") != null) {
        event.times = ((Number) map.get("times")).intValue();
      }
    } else {
      throw new IllegalArgumentException("Event needs 'at' or 'every': " + map);
    }
    if ((event.at != null && event.at < 1) || (event.every != null && event.every < 1)) {
      throw new IllegalArgumentException("Event rounds start at 1: " + map);
    }
    return event;
  }

  private static void exit(Scenario scenario, Map<String, Object> map) {
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      switch (entry.getKey()) {
        case "until":
          scenario.exit.until = Condition.parse(value.toString());
          break;
        case "failIf":
          scenario.exit.failIf = Condition.parse(value.toString());
          break;
        case "stableFor":
          scenario.exit.stableFor = ((Number) value).intValue();
          if (scenario.exit.stableFor < 1) {
            throw new IllegalArgumentException("exit.stableFor must be at least 1");
          }
          break;
        case "minRounds":
          scenario.exit.minRounds = ((Number) value).intValue();
          break;
        case "maxRounds":
          scenario.exit.maxRounds = ((Number) value).intValue();
          break;
        case "timeout":
          scenario.exit.timeoutMillis = Durations.parseMillis(value);
          break;
        case "maxSimTime":
          scenario.exit.maxSimTimeMillis = Durations.parseMillis(value);
          break;
        case "failOnRebalanceFailure":
          scenario.exit.failOnRebalanceFailure = Boolean.parseBoolean(value.toString());
          break;
        default:
          throw new IllegalArgumentException("Unknown exit field '" + entry.getKey() + "'");
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static void report(Scenario.ReportSpec report, Map<String, Object> map) {
    for (Map.Entry<String, Object> entry : map.entrySet()) {
      Object value = entry.getValue();
      switch (entry.getKey()) {
        case "formats":
          report.formats = ClusterConfigOverrides.strings(value);
          break;
        case "stats":
          report.stats = ClusterConfigOverrides.strings(value);
          break;
        case "perNode":
          report.perNode = ClusterConfigOverrides.strings(value);
          break;
        case "top":
          report.top = ((Number) value).intValue();
          break;
        case "capacityLimit":
          report.capacityLimit = capacityLimit(value);
          break;
        default:
          throw new IllegalArgumentException("Unknown report field '" + entry.getKey() + "'");
      }
    }
  }

  /** @return a utilization limit in percent, such as 85 or "85%", above 0 */
  public static Double capacityLimit(Object value) {
    String text = String.valueOf(value).trim();
    double limit;
    try {
      limit = Double.parseDouble(text.endsWith("%") ? text.substring(0, text.length() - 1).trim() : text);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("capacityLimit must be a percentage such as 85, not '" + value + "'");
    }
    if (!(limit > 0) || Double.isInfinite(limit)) {
      throw new IllegalArgumentException("capacityLimit must be above 0, not '" + value + "'");
    }
    return limit;
  }

  static String string(Object value, String defaultValue) {
    return value == null ? defaultValue : value.toString();
  }

  static <E extends Enum<E>> E enumValue(Class<E> type, Object value) {
    String text = value.toString().trim().toUpperCase(Locale.ROOT).replace('-', '_');
    try {
      return Enum.valueOf(type, text);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid value '" + value + "' for " + type.getSimpleName()
          + "; use one of " + Arrays.toString(type.getEnumConstants()).toLowerCase(Locale.ROOT).replace('_', '-'));
    }
  }
}
