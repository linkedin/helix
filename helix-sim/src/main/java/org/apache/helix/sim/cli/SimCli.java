package org.apache.helix.sim.cli;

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

import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.helix.sim.cluster.ClusterFolder;
import org.apache.helix.sim.cluster.ClusterNormalizer;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Manifest;
import org.apache.helix.sim.engine.Engine;
import org.apache.helix.sim.engine.dryrun.DryRunEngine;
import org.apache.helix.sim.engine.local.LocalCluster;
import org.apache.helix.sim.engine.local.LocalClusterEngine;
import org.apache.helix.sim.report.Reports;
import org.apache.helix.sim.run.Condition;
import org.apache.helix.sim.run.RunOutput;
import org.apache.helix.sim.run.Runner;
import org.apache.helix.sim.run.Verdict;
import org.apache.helix.sim.scenario.ClusterConfigOverrides;
import org.apache.helix.sim.scenario.EventSpec;
import org.apache.helix.sim.scenario.Scenario;
import org.apache.helix.sim.scenario.ScenarioLoader;
import org.apache.helix.sim.source.FolderSource;
import org.apache.helix.sim.source.RestSource;
import org.apache.helix.sim.source.SpecSource;
import org.apache.helix.sim.source.ZkDumpImporter;
import org.apache.helix.sim.stats.NodeStats;
import org.apache.helix.sim.stats.StatsCollector;
import org.apache.helix.sim.util.Durations;
import org.apache.helix.sim.util.Json;

/** The {@code helix-sim} command line. */
public final class SimCli {
  private static final String USAGE = String.join("\n",
      "helix-sim: set up a Helix cluster locally, run rebalance scenarios, and report.",
      "",
      "Commands:",
      "  setup  --from spec --spec FILE                       cluster from given constraints",
      "  setup  --from folder --path PATH                     cluster folder, ZooKeeper dump, legacy snapshot or spec",
      "  setup  --from rest --url BASE --cluster NAME         copy through helix-rest (BASE is the part before /clusters)",
      "         [--current-states] [--header 'Name: value'] [-j 8]",
      "  setup  --from zk-dump --dump DIR [--cluster NAME] [--captured-at TIME]",
      "                                                       import a ZooKeeper dump folder (see the README)",
      "         common: [-o DIR] [--set clusterConfigKey=value ...]",
      "  inspect DIR [--focus-key CU]                         stats of the cluster as it is, no simulation",
      "  run    DIR --scenario FILE|preset:NAME [--mode dry-run|local] [--focus-key KEY] [-o RUN_DIR] [-j N]",
      "         [--until COND] [--fail-if COND] [--max-rounds N] [--timeout 20m] [--variant NAME] [--format md,html]",
      "         [--capacity-limit 85]                        mark the busiest node against this utilization %",
      "  report RUN_DIR [--format md,html] [--capacity-limit 85]",
      "                                                       re-render reports and summary.json from the raw results",
      "  up     DIR [--zk-port 2199] [--compression 3600] [--latency-ms 0]",
      "                                                       start the cluster as a real local Helix cluster",
      "  presets                                              list bundled scenario presets",
      "",
      "Exit codes for run: 0 all variants passed, 1 a variant failed, 2 an error.",
      "Data stays local: the default workspace is ~/.helix-sim (outside any repository).");

  private final PrintStream _out;
  private final PrintStream _err;

  public SimCli(PrintStream out, PrintStream err) {
    _out = out;
    _err = err;
  }

  public static void main(String[] args) {
    int code = new SimCli(System.out, System.err).execute(args);
    System.exit(code);
  }

  public int execute(String[] args) {
    if (args.length == 0 || args[0].equals("help") || args[0].equals("--help") || args[0].equals("-h")) {
      _out.println(USAGE);
      return args.length == 0 ? 2 : 0;
    }
    try {
      Args options = new Args(args, 1);
      if (options.flag("help")) {
        _out.println(USAGE);
        return 0;
      }
      checkOptions(args[0], options);
      switch (args[0]) {
        case "setup":
          return setup(options);
        case "inspect":
          return inspect(options);
        case "run":
          return run(options, args);
        case "report":
          return report(options);
        case "up":
          return up(options);
        case "presets":
          return presets();
        default:
          _err.println("Unknown command '" + args[0] + "'.\n\n" + USAGE);
          return 2;
      }
    } catch (Throwable t) {
      _err.println("error: " + t.getMessage());
      if (System.getenv("HELIX_SIM_DEBUG") != null) {
        t.printStackTrace(_err);
      }
      return 2;
    }
  }

  /** The options each command takes; for setup, the common ones plus those of the source. */
  private static final Map<String, List<String>> OPTIONS = new LinkedHashMap<>();

  static {
    OPTIONS.put("setup", Arrays.asList("from", "out", "set"));
    OPTIONS.put("setup spec", Arrays.asList("spec"));
    OPTIONS.put("setup folder", Arrays.asList("path"));
    OPTIONS.put("setup rest", Arrays.asList("url", "cluster", "current-states", "header", "parallel"));
    OPTIONS.put("setup zk-dump", Arrays.asList("dump", "cluster", "captured-at"));
    OPTIONS.put("inspect", Arrays.asList("focus-key", "out"));
    OPTIONS.put("run", Arrays.asList("scenario", "mode", "focus-key", "out", "parallel", "until", "fail-if",
        "max-rounds", "timeout", "variant", "format", "no-report", "capacity-limit"));
    OPTIONS.put("report", Arrays.asList("format", "capacity-limit"));
    OPTIONS.put("up", Arrays.asList("zk-port", "compression", "latency-ms"));
    OPTIONS.put("presets", Collections.emptyList());
  }

  /** Rejects options the command does not take, so a typo fails instead of being ignored. */
  private static void checkOptions(String command, Args options) {
    List<String> allowed = new ArrayList<>(OPTIONS.getOrDefault(command, Collections.emptyList()));
    String where = command;
    if (command.equals("setup") && options.get("from") != null) {
      List<String> source = OPTIONS.get("setup " + options.get("from"));
      if (source == null) {
        throw new IllegalArgumentException("--from must be spec, folder, rest or zk-dump");
      }
      allowed.addAll(source);
      where = "setup --from " + options.get("from");
    }
    if (OPTIONS.containsKey(command)) {
      options.allowOnly(allowed, where);
    }
  }

  static Path workspace() {
    String home = System.getenv("HELIX_SIM_HOME");
    return home != null ? Paths.get(home) : Paths.get(System.getProperty("user.home"), ".helix-sim");
  }

  private int setup(Args options) throws Exception {
    String from = options.require("from");
    ClusterState state;
    switch (from) {
      case "spec":
        state = SpecSource.load(Paths.get(options.require("spec")));
        break;
      case "folder":
        state = FolderSource.open(Paths.get(options.require("path")));
        break;
      case "rest": {
        Map<String, String> headers = new LinkedHashMap<>();
        for (String header : options.all("header")) {
          int colon = header.indexOf(':');
          if (colon < 0) {
            throw new IllegalArgumentException("--header needs 'Name: value'");
          }
          headers.put(header.substring(0, colon).trim(), header.substring(colon + 1).trim());
        }
        state = new RestSource(options.require("url"), headers,
            Integer.parseInt(options.get("parallel", "8")), _out)
            .copy(options.require("cluster"), options.flag("current-states"));
        break;
      }
      case "zk-dump": {
        Long capturedAt = options.get("captured-at") == null ? null
            : Instant.parse(options.get("captured-at")).toEpochMilli();
        state = ZkDumpImporter.importDump(Paths.get(options.require("dump")), options.get("cluster"), capturedAt);
        break;
      }
      default:
        throw new IllegalArgumentException("--from must be spec, folder, rest or zk-dump");
    }
    if (!options.all("set").isEmpty()) {
      Map<String, Object> overrides = new LinkedHashMap<>();
      for (String set : options.all("set")) {
        int eq = set.indexOf('=');
        if (eq < 0) {
          throw new IllegalArgumentException("--set needs key=value");
        }
        overrides.put(set.substring(0, eq).trim(), set.substring(eq + 1).trim());
      }
      for (String change : ClusterConfigOverrides.apply(state, overrides)) {
        state.getManifest().notes.add("setup override: " + change);
      }
    }
    ClusterNormalizer.updateCounts(state);
    Path out = Paths.get(options.get("out",
        workspace().resolve("clusters").resolve(state.getClusterName()).toString()));
    ClusterFolder.write(state, out);
    printManifest(state);
    List<String> problems = ClusterNormalizer.validate(state);
    if (!problems.isEmpty()) {
      _out.println("WARNING: the controller cannot run on this cluster yet:");
      problems.forEach(p -> _out.println("  - " + p));
    }
    _out.println("Cluster folder: " + out.toAbsolutePath());
    _out.println("Next: helix-sim inspect " + out + "   or   helix-sim run " + out + " --scenario preset:replay");
    return problems.isEmpty() ? 0 : 1;
  }

  private void printManifest(ClusterState state) {
    Manifest manifest = state.getManifest();
    _out.println("Cluster " + state.getClusterName() + " (source " + manifest.source
        + (manifest.capturedAt != null ? ", captured " + manifest.capturedAt : "") + ")");
    _out.println("  " + manifest.counts);
    if (manifest.controllerHelixVersion != null) {
      _out.println("  controller Helix " + manifest.controllerHelixVersion + "; tool Helix " + manifest.toolHelixVersion);
    }
    for (String flag : manifest.fidelity) {
      _out.println("  fidelity: " + flag);
    }
    for (String note : manifest.notes) {
      _out.println("  note: " + note);
    }
  }

  private ClusterState open(Args options) throws Exception {
    if (options.positional.isEmpty()) {
      throw new IllegalArgumentException("Give the cluster folder (or a snapshot, dump or spec) as the first argument");
    }
    return FolderSource.open(Paths.get(options.positional.get(0)));
  }

  private int inspect(Args options) throws Exception {
    ClusterState state = open(options);
    printManifest(state);
    List<String> problems = ClusterNormalizer.validate(state);
    problems.forEach(p -> _out.println("  problem: " + p));
    StatsCollector collector = new StatsCollector(state, options.get("focus-key"));
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    Map<String, NodeStats> nodes = collector.nodes(served);
    Map<String, Object> stats = collector.stats(served, null, state.getBaseline(), nodes);
    _out.println();
    if (!collector.keys().isEmpty()) {
      _out.printf("%-10s %14s %14s %9s %9s %9s %9s %8s %8s %9s%n", "key", "capacity", "required", "util%",
          "topUtil%", "maxHost%", "maxTop%", "skewAll", "skewTop", "exposure");
    }
    for (String key : collector.keys()) {
      _out.printf("%-10s %14s %14s %9s %9s %9s %9s %8s %8s %9s%n", key, fmt(stats.get("capacity." + key)),
          fmt(stats.get("required.all." + key)), fmt(stats.get("util.required." + key)),
          fmt(stats.get("util.top." + key)), fmt(stats.get("maxUtil.all." + key)), fmt(stats.get("maxUtil.top." + key)),
          fmt(stats.get("skew.all." + key)), fmt(stats.get("skew.top." + key)), fmt(stats.get("exposure." + key)));
    }
    _out.println();
    for (String name : new String[]{"floor.top." + collector.focusKey(), "skew.topCount", "skew.replicaCount",
        "yardstick.targetKey", "yardstick.misrated", "drift.baseline", "missingTopState", "underReplicated",
        "violations.capacity", "nodes.serving", "nodes.total", "peak.top." + collector.focusKey()}) {
      if (stats.get(name) != null) {
        _out.println("  " + name + " = " + fmt(stats.get(name)));
      }
    }
    if (options.get("out") != null) {
      Json.write(Paths.get(options.get("out")), stats);
      _out.println("Stats written to " + options.get("out"));
    }
    return problems.isEmpty() ? 0 : 1;
  }

  private static String fmt(Object value) {
    return org.apache.helix.sim.report.ReportContent.number(value);
  }

  private int run(Args options, String[] rawArgs) throws Exception {
    ClusterState state = open(options);
    Scenario scenario = ScenarioLoader.load(options.require("scenario"));
    if (scenario.requiresWaged && state.getWagedIdealStates().isEmpty()) {
      throw new IllegalArgumentException("Scenario '" + scenario.name
          + "' needs WAGED resources, and this cluster has none");
    }
    if (options.get("mode") != null) {
      scenario.mode = options.get("mode").trim().toLowerCase(java.util.Locale.ROOT);
      if (!scenario.mode.equals("dry-run") && !scenario.mode.equals("local")) {
        throw new IllegalArgumentException("--mode must be dry-run or local");
      }
    }
    if (options.get("until") != null) {
      scenario.exit.until = Condition.parse(options.get("until"));
    }
    if (options.get("fail-if") != null) {
      scenario.exit.failIf = Condition.parse(options.get("fail-if"));
    }
    if (options.get("max-rounds") != null) {
      scenario.exit.maxRounds = Integer.parseInt(options.get("max-rounds"));
    }
    if (options.get("timeout") != null) {
      scenario.exit.timeoutMillis = Durations.parseMillis(options.get("timeout"));
    }
    if (options.get("format") != null) {
      scenario.report.formats = ClusterConfigOverrides.strings(options.get("format"));
    }
    if (options.get("capacity-limit") != null) {
      scenario.report.capacityLimit = ScenarioLoader.capacityLimit(options.get("capacity-limit"));
    }
    // Checked before the run, not after it.
    Reports.checkFormats(scenario.report.formats);
    if (scenario.search != null) {
      if (!"dry-run".equals(scenario.mode)) {
        throw new IllegalArgumentException("A scale-down search runs in dry-run mode only");
      }
      if (options.get("until") != null || options.get("fail-if") != null || options.get("max-rounds") != null) {
        _out.println("--until, --fail-if and --max-rounds do not apply to a scale-down search; ignoring them");
      }
    }
    if (!options.all("variant").isEmpty()) {
      scenario.variants.keySet().retainAll(options.all("variant"));
      if (scenario.variants.isEmpty()) {
        throw new IllegalArgumentException("No variant matches " + options.all("variant"));
      }
    }
    List<String> keys = state.getClusterConfig().getInstanceCapacityKeys() == null ? new ArrayList<>()
        : state.getClusterConfig().getInstanceCapacityKeys();
    String focusKey = options.get("focus-key", scenario.focusKey);
    if (focusKey == null || !keys.contains(focusKey)) {
      String fallback = keys.isEmpty() ? null : keys.get(0);
      if (focusKey != null) {
        _out.println("Focus key " + focusKey + " is not a capacity key; using "
            + (fallback == null ? "replica counts" : fallback));
      }
      focusKey = fallback;
    }
    List<String> stats = new ArrayList<>();
    for (String stat : scenario.report.stats) {
      if (focusKey != null || !stat.contains("${focusKey}")) {
        stats.add(focusKey == null ? stat : stat.replace("${focusKey}", focusKey));
      }
    }
    scenario.report.stats = stats;
    // Before the output folder is touched: a scenario mistake leaves an earlier run's files alone.
    Runner.check(scenario, state, focusKey);
    String stamp = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").format(LocalDateTime.now());
    Path out = Paths.get(options.get("out", workspace().resolve("runs")
        .resolve(state.getClusterName() + "-" + scenario.name + "-" + stamp).toString()));
    RunOutput output = new RunOutput(out);
    Supplier<Engine> engines = "local".equals(scenario.mode) ? LocalClusterEngine::new : DryRunEngine::new;
    String started = Instant.now().toString();
    _out.println("Running '" + scenario.name + "' (" + scenario.mode + ") on " + state.getClusterName() + ", "
        + scenario.variants.size() + " variant(s), "
        + (focusKey == null ? "no capacity keys (replica and leader counts)" : "focus key " + focusKey)
        + " -> " + out);
    Runner runner = new Runner(scenario, output, _out, engines, focusKey);
    List<Runner.VariantResult> results = runner.run(state, Integer.parseInt(options.get("parallel", "1")));

    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("tool", "helix-sim");
    summary.put("toolHelixVersion", ClusterNormalizer.toolHelixVersion());
    summary.put("command", "helix-sim " + String.join(" ", rawArgs));
    summary.put("startedAt", started);
    summary.put("finishedAt", Instant.now().toString());
    summary.put("cluster", Json.MAPPER.convertValue(state.getManifest(), new TypeReference<Map<String, Object>>() {
    }));
    summary.put("scenario", scenarioSummary(scenario));
    summary.put("focusKey", focusKey);
    summary.put("capacityKeys", keys);
    try {
      summary.put("start", runner.startStats(state));
    } catch (RuntimeException e) {
      // The scenario's cluster config fails the same way in every variant, which reports it as an ERROR;
      // the run's files and report are still written.
      _out.println("Cluster at start not computed: " + e.getMessage());
    }
    List<Map<String, Object>> variants = new ArrayList<>();
    int exit = 0;
    for (Runner.VariantResult result : results) {
      Map<String, Object> variant = new LinkedHashMap<>();
      variant.put("name", result.name);
      variant.put("status", result.verdict.status.name());
      variant.put("round", result.verdict.round);
      variant.put("reason", result.verdict.reason);
      variant.put("rounds", result.rounds);
      variant.put("elapsedMs", result.elapsedMillis);
      variant.put("elapsed", Durations.format(result.elapsedMillis));
      variant.put("settings", result.settings);
      variant.put("start", result.start);
      variant.put("end", result.end);
      if (result.search != null) {
        variant.put("search", result.search);
      }
      variants.add(variant);
      if (result.verdict.status == Verdict.Status.ERROR) {
        exit = 2;
      } else if (result.verdict.status == Verdict.Status.FAIL && exit == 0) {
        exit = 1;
      }
    }
    summary.put("variants", variants);
    output.summary(summary);
    if (!options.flag("no-report")) {
      for (Path file : Reports.render(out, scenario.report.formats)) {
        _out.println("Report: " + file.toAbsolutePath());
      }
      _out.println("Summary: " + out.resolve(RunOutput.SUMMARY_JSON).toAbsolutePath());
      if (scenario.report.formats.contains("xlsx")) {
        _out.println("xlsx: python3 <skill>/scripts/render_xlsx.py " + out.toAbsolutePath());
      }
    }
    _out.println("Raw results: " + out.toAbsolutePath());
    return exit;
  }

  private static Map<String, Object> scenarioSummary(Scenario scenario) throws Exception {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("name", scenario.name);
    map.put("description", scenario.description);
    map.put("mode", scenario.mode);
    map.put("seed", scenario.seed);
    MessageDigest digest = MessageDigest.getInstance("SHA-256");
    byte[] hash = digest.digest(Json.compact(scenario.source).getBytes(StandardCharsets.UTF_8));
    StringBuilder hex = new StringBuilder();
    for (byte b : hash) {
      hex.append(String.format("%02x", b));
    }
    map.put("sha256", hex.toString());
    Map<String, Object> exit = scenario.exit.describe();
    List<String> conditionStats = new ArrayList<>();
    if (scenario.exit.until != null) {
      conditionStats.addAll(scenario.exit.until.stats());
    }
    if (scenario.exit.failIf != null) {
      conditionStats.addAll(scenario.exit.failIf.stats());
    }
    exit.put("conditionStats", conditionStats);
    map.put("exit", exit);
    List<String> events = new ArrayList<>();
    for (EventSpec event : scenario.events) {
      events.add(event.describe());
    }
    map.put("events", events);
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("formats", scenario.report.formats);
    report.put("stats", scenario.report.stats);
    if (scenario.report.capacityLimit != null) {
      report.put("capacityLimit", scenario.report.capacityLimit);
    }
    map.put("report", report);
    map.put("variants", new ArrayList<>(scenario.variants.keySet()));
    if (scenario.search != null) {
      map.put("search", scenario.search.describe());
    }
    map.put("source", scenario.source);
    return map;
  }

  private int report(Args options) throws Exception {
    if (options.positional.isEmpty()) {
      throw new IllegalArgumentException("Give the run folder");
    }
    Path dir = Paths.get(options.positional.get(0));
    List<String> formats = ClusterConfigOverrides.strings(options.get("format", "md,html"));
    Reports.checkFormats(formats);
    Double limit = options.get("capacity-limit") == null ? null
        : ScenarioLoader.capacityLimit(options.get("capacity-limit"));
    for (Path file : Reports.render(dir, formats, limit)) {
      _out.println("Report: " + file.toAbsolutePath());
    }
    _out.println("Summary: " + dir.resolve(RunOutput.SUMMARY_JSON).toAbsolutePath());
    return 0;
  }

  private int up(Args options) throws Exception {
    ClusterState state = open(options);
    int port = Integer.parseInt(options.get("zk-port", "0"));
    long compression = Long.parseLong(options.get("compression", "3600"));
    Path work = workspace().resolve("local").resolve(state.getClusterName());
    try (LocalCluster cluster = new LocalCluster(work, port)) {
      LocalCluster.rebaseTimestamps(state, compression);
      cluster.load(state, compression);
      cluster.startController(new LinkedHashMap<>());
      cluster.startParticipants(state, Long.parseLong(options.get("latency-ms", "0")));
      _out.println("Local cluster " + state.getClusterName() + " is up.");
      _out.println("  ZooKeeper: " + cluster.zkAddress());
      _out.println("  Inspect with helix-rest: run-rest-admin.sh --zkSvr " + cluster.zkAddress() + " --port 8100");
      _out.println("  Time compression: delays divided by " + compression + ". Press Ctrl-C to stop.");
      Runtime.getRuntime().addShutdownHook(new Thread(cluster::close));
      Thread.currentThread().join();
    }
    return 0;
  }

  private int presets() throws Exception {
    for (String preset : ScenarioLoader.PRESETS) {
      try (InputStream in = SimCli.class.getResourceAsStream("/presets/" + preset + ".yaml")) {
        String description = "";
        if (in != null) {
          Map<String, Object> map = new org.yaml.snakeyaml.Yaml().load(in);
          description = String.valueOf(map.getOrDefault("description", ""));
        }
        _out.printf("preset:%-12s %s%n", preset, description.replace("\n", " ").trim());
      }
    }
    return 0;
  }
}
