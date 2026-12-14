package org.apache.helix.sim.engine.local;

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

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.helix.AccessOption;
import org.apache.helix.HelixConstants;
import org.apache.helix.HelixManager;
import org.apache.helix.HelixManagerFactory;
import org.apache.helix.InstanceType;
import org.apache.helix.controller.rebalancer.waged.AssignmentMetadataStore;
import org.apache.helix.manager.zk.ZKHelixAdmin;
import org.apache.helix.manager.zk.ZKHelixDataAccessor;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.manager.zk.ZkBucketDataAccessor;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Layouts;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.NIOServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

/**
 * A real Helix cluster on this machine: an embedded ZooKeeper, the production controller in a child
 * process, and in-process participants whose state model completes every transition. It binds to
 * localhost only and keeps its data under the work folder.
 */
public class LocalCluster implements AutoCloseable {
  /** How long close() waits for participants to disconnect before it stops ZooKeeper anyway. */
  static final long PARTICIPANT_CLOSE_SECONDS = 60;

  private final Path _work;
  private final ZooKeeperServer _zk;
  private final NIOServerCnxnFactory _zkConnections;
  private final String _zkAddress;
  private final ZkBaseDataAccessor<ZNRecord> _accessor;
  private final ZKHelixAdmin _admin;
  private ZkBucketDataAccessor _buckets;
  private String _cluster;
  private Process _controller;
  private final Map<String, HelixManager> _participants = new ConcurrentHashMap<>();
  /** State model and factory name pairs ("model|factory") every participant registers. */
  private final Set<String> _factories = new TreeSet<>();
  private long _latency;
  private long _compression = 1;

  public LocalCluster(Path work, int port) throws Exception {
    _work = work;
    deleteRecursively(work.resolve("zk"));
    Files.createDirectories(work);
    int zkPort = port > 0 ? port : freePort();
    File data = work.resolve("zk/data").toFile();
    File log = work.resolve("zk/log").toFile();
    data.mkdirs();
    log.mkdirs();
    // Bind to the loopback address only: the copy holds real host names and configs, and ZooKeeper
    // has no authentication here. (ZkServer binds every interface.)
    InetAddress loopback = InetAddress.getLoopbackAddress();
    _zk = new ZooKeeperServer(data, log, 2000);
    _zkConnections = new NIOServerCnxnFactory();
    _zkConnections.configure(new InetSocketAddress(loopback, zkPort), 0);
    _zkConnections.startup(_zk);
    _zkAddress = loopback.getHostAddress() + ":" + zkPort;
    _accessor = new ZkBaseDataAccessor<>(_zkAddress);
    _admin = new ZKHelixAdmin(_zkAddress);
  }

  public String zkAddress() {
    return _zkAddress;
  }

  public String cluster() {
    return _cluster;
  }

  public long compression() {
    return _compression;
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      return socket.getLocalPort();
    }
  }

  /**
   * Writes the cluster definition into ZooKeeper, with delay settings divided by {@code compression}.
   * Call {@link #rebaseTimestamps} on the definition first. Live instances and current states are
   * left to the participants.
   */
  public void load(ClusterState source, long compression) throws Exception {
    _cluster = source.getClusterName();
    _compression = Math.max(1, compression);
    ClusterState state = source.copy();
    compressDelays(state, _compression);
    _admin.addCluster(_cluster, true);
    for (Map.Entry<String, ZNRecord> entry : state.getZnodes().entrySet()) {
      String path = entry.getKey();
      if (path.startsWith(ClusterState.CONFIGS_PARTICIPANT + "/")) {
        _admin.addInstance(_cluster, new InstanceConfig(entry.getValue()));
      }
    }
    java.util.Set<String> simulated = state.getSimulatedIdealStates().keySet();
    for (Map.Entry<String, ZNRecord> entry : state.getZnodes().entrySet()) {
      if ((isControllerInput(entry.getKey()) || entry.getKey().endsWith("/HISTORY"))
          && ClusterState.isSimulated(entry.getKey(), simulated)) {
        write(entry.getKey(), entry.getValue());
      }
    }
    ensureFactories(state);
    _buckets = new ZkBucketDataAccessor(_zkAddress);
    Store store = new Store(_buckets, _cluster);
    Map<String, Map<String, Map<String, String>>> baseline = state.getBaseline();
    Map<String, Map<String, Map<String, String>>> best = state.getBestPossible();
    if (baseline == null && best == null && !state.getWagedIdealStates().isEmpty()) {
      // Participants start with no current states, so without a saved assignment WAGED would place from
      // scratch. Start it from the served layout, as the dry run does.
      Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
      served.keySet().retainAll(state.getWagedIdealStates().keySet());
      baseline = served;
      best = served;
    }
    if (baseline != null) {
      store.persistBaseline(Layouts.toAssignments(baseline));
    }
    if (best != null) {
      store.persistBestPossibleAssignment(Layouts.toAssignments(best));
    }
  }

  /**
   * Registers, on every participant, a state model factory for each state model and factory name the
   * definition's resources use (and every model under the default name), including resources added
   * after the participants started.
   */
  public synchronized void ensureFactories(ClusterState state) {
    Set<String> wanted = new TreeSet<>();
    state.getStateModelDefs().keySet().forEach(model -> wanted.add(model + "|" + HelixConstants.DEFAULT_STATE_MODEL_FACTORY));
    for (IdealState idealState : state.getSimulatedIdealStates().values()) {
      String factory = idealState.getStateModelFactoryName();
      wanted.add(idealState.getStateModelDefRef() + "|"
          + (factory == null || factory.isEmpty() ? HelixConstants.DEFAULT_STATE_MODEL_FACTORY : factory));
    }
    wanted.removeAll(_factories);
    for (String pair : wanted) {
      for (HelixManager manager : _participants.values()) {
        register(manager, pair);
      }
      _factories.add(pair);
    }
  }

  private void register(HelixManager manager, String pair) {
    String[] parts = pair.split("\\|", 2);
    manager.getStateMachineEngine().registerStateModelFactory(parts[0], new SimulatedStateModelFactory(_latency),
        parts[1]);
  }

  /** @return true for znodes the controller reads as configuration and the simulation writes */
  public static boolean isControllerInput(String path) {
    return path.startsWith(ClusterState.CONFIGS_CLUSTER + "/") || path.startsWith(ClusterState.CONFIGS_PARTICIPANT + "/")
        || path.startsWith(ClusterState.CONFIGS_RESOURCE + "/") || path.startsWith(ClusterState.IDEALSTATES + "/")
        || path.startsWith(ClusterState.STATEMODELDEFS + "/") || path.equals(StateOps.MAINTENANCE_PATH);
  }

  /** Divides the delay settings of a cluster definition by the compression factor. */
  static void compressDelays(ClusterState state, long compression) {
    if (compression <= 1) {
      return;
    }
    ZNRecord cluster = state.get(ClusterState.clusterConfigPath(state.getClusterName()));
    if (cluster != null) {
      divide(cluster, "DELAY_REBALANCE_TIME", compression, 1);
      divide(cluster, "REBALANCE_TIMER_PERIOD", compression, 1000);
    }
    for (String resource : state.getIdealStates().keySet()) {
      ZNRecord idealState = state.get(ClusterState.idealStatePath(resource));
      divide(idealState, "REBALANCE_DELAY", compression, 1);
    }
  }

  private static void divide(ZNRecord record, String field, long compression, long minimum) {
    String value = record.getSimpleField(field);
    if (value == null) {
      return;
    }
    try {
      long time = Long.parseLong(value.trim());
      if (time > 0) {
        record.setSimpleField(field, String.valueOf(Math.max(minimum, time / compression)));
      }
    } catch (NumberFormatException ignored) {
      // Leave unparsable values alone.
    }
  }

  /**
   * Moves the timestamps the controller compares with its clock (enable and instance operation times,
   * maintenance expiries, offline times, the last on-demand rebalance) from the capture's clock to this
   * machine's clock, so that at the start the same fraction of each (compressed) window has passed, or
   * is left, as at capture time. Applies with any compression factor, including 1.
   */
  public static void rebaseTimestamps(ClusterState state, long compression) {
    long k = Math.max(1, compression);
    long now = System.currentTimeMillis();
    Long captured = state.getManifest().capturedAtMillis;
    long reference = captured != null && captured > 0 ? captured : now;
    // Past times (offline, enabled) and future ones (maintenance expiries) keep their distance from the
    // capture time, divided by the compression.
    StateOps.mapTimestamps(state, time -> now + (time - reference) / k);
  }

  public void write(String relativePath, ZNRecord record) {
    _accessor.set("/" + _cluster + "/" + relativePath, record, AccessOption.PERSISTENT);
  }

  public void remove(String relativePath) {
    _accessor.remove("/" + _cluster + "/" + relativePath, AccessOption.PERSISTENT);
  }

  /** Adds an instance the way an operator does, so that a participant can join it. */
  public void addInstance(InstanceConfig config) {
    _admin.addInstance(_cluster, config);
  }

  /** @return the session of the leading controller, or 0 when no controller leads */
  public long leaderSession() {
    Stat stat = _accessor.getStat("/" + _cluster + "/CONTROLLER/LEADER", 0);
    return stat == null ? 0 : stat.getEphemeralOwner();
  }

  /** Starts the controller process with the given base constraint weights. */
  public void startController(Map<String, Float> weights) throws IOException {
    stopController();
    Path conf = _work.resolve("controller-conf");
    Files.createDirectories(conf);
    List<String> lines = new ArrayList<>();
    lines.add("# Written by helix-sim for the local controller.");
    weights.forEach((name, weight) -> lines.add(name + "=" + weight));
    Files.write(conf.resolve("soft-constraint-weight.properties"), lines, StandardCharsets.UTF_8);
    // The engine reads rebalance failures from the controller's log, so WAGED's errors stay on here even
    // though the tool's own logging turns them off.
    Path logConfig = conf.resolve("log4j2-controller.properties");
    Files.write(logConfig, Arrays.asList(
        "status = error",
        "name = helix-sim-controller",
        "appender.console.type = Console",
        "appender.console.name = STDOUT",
        "appender.console.layout.type = PatternLayout",
        "appender.console.layout.pattern = %d{HH:mm:ss} %-5p %c{1} - %m%n",
        "rootLogger.level = error",
        "rootLogger.appenderRef.stdout.ref = STDOUT",
        "logger.rebalanceutil.name = org.apache.helix.util.RebalanceUtil",
        "logger.rebalanceutil.level = off",
        // Instance tag isolation reports the resources it skipped as a warning.
        "logger.wagedutil.name = org.apache.helix.controller.rebalancer.util.WagedRebalanceUtil",
        "logger.wagedutil.level = warn",
        // A round waits for WAGED's background passes to finish: their start and end lines tell when one runs.
        "logger.globalrebalance.name = org.apache.helix.controller.rebalancer.waged.GlobalRebalanceRunner",
        "logger.globalrebalance.level = info",
        "logger.partialrebalance.name = org.apache.helix.controller.rebalancer.waged.PartialRebalanceRunner",
        "logger.partialrebalance.level = info"), StandardCharsets.UTF_8);
    String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
    String classpath = conf.toAbsolutePath() + File.pathSeparator + System.getProperty("java.class.path");
    List<String> command = new ArrayList<>();
    command.add(java);
    command.add("-Xmx" + System.getenv().getOrDefault("HELIX_SIM_CONTROLLER_XMX", "2g"));
    command.add("-Dlog4j2.formatMsgNoLookups=true");
    command.add("-Dlog4j2.configurationFile=" + logConfig.toAbsolutePath());
    command.add("-cp");
    command.add(classpath);
    command.add(ControllerMain.class.getName());
    command.add(_zkAddress);
    command.add(_cluster);
    File log = _work.resolve("controller.log").toFile();
    _controller = new ProcessBuilder(command).redirectErrorStream(true)
        .redirectOutput(ProcessBuilder.Redirect.appendTo(log)).start();
  }

  public void stopController() {
    if (_controller != null) {
      _controller.destroy();
      try {
        if (!_controller.waitFor(10, TimeUnit.SECONDS)) {
          _controller.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      _controller = null;
    }
  }

  public boolean controllerAlive() {
    return _controller != null && _controller.isAlive();
  }

  public Path controllerLog() {
    return _work.resolve("controller.log");
  }

  /** Starts participants for every instance the definition marks live. */
  public void startParticipants(ClusterState state, long latency) throws Exception {
    _latency = latency;
    for (String instance : state.getLiveInstances().keySet()) {
      if (state.getInstanceConfig(instance) != null) {
        startParticipant(instance);
      }
    }
  }

  public void startParticipant(String instance) throws Exception {
    if (_participants.containsKey(instance)) {
      return;
    }
    HelixManager manager = HelixManagerFactory.getZKHelixManager(_cluster, instance, InstanceType.PARTICIPANT,
        _zkAddress);
    synchronized (this) {
      for (String pair : _factories) {
        register(manager, pair);
      }
    }
    manager.connect();
    _participants.put(instance, manager);
  }

  public void stopParticipant(String instance) {
    HelixManager manager = _participants.remove(instance);
    if (manager != null) {
      manager.disconnect();
    }
  }

  /**
   * Disconnects every participant in parallel and waits at most the timeout. A disconnect waits for
   * ZooKeeper to close its session; one that hangs is left to ZooKeeper's shutdown, which ends it.
   *
   * @return the number of participants still disconnecting when the wait ended
   */
  int stopParticipants(long timeoutSeconds) {
    List<HelixManager> managers = new ArrayList<>(_participants.values());
    _participants.clear();
    if (managers.isEmpty()) {
      return 0;
    }
    ExecutorService pool = Executors.newFixedThreadPool(Math.min(8, managers.size()), runnable -> {
      Thread thread = new Thread(runnable, "helix-sim-participant-close");
      thread.setDaemon(true);
      return thread;
    });
    List<Future<?>> disconnects = new ArrayList<>();
    for (HelixManager manager : managers) {
      disconnects.add(pool.submit(manager::disconnect));
    }
    pool.shutdown();
    try {
      pool.awaitTermination(timeoutSeconds, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    int pending = (int) disconnects.stream().filter(f -> !f.isDone()).count();
    if (pending > 0) {
      System.err.println(pending + " participant(s) still disconnecting after " + timeoutSeconds
          + "s; stopping ZooKeeper anyway");
      pool.shutdownNow();
    }
    return pending;
  }

  public Set<String> participants() {
    return new TreeSet<>(_participants.keySet());
  }

  /** @return live instance name to session id, as ZooKeeper has them */
  public Map<String, String> liveSessions() {
    Map<String, String> sessions = new TreeMap<>();
    String parent = "/" + _cluster + "/LIVEINSTANCES";
    for (String instance : _accessor.getChildNames(parent, 0)) {
      ZNRecord record = _accessor.get(parent + "/" + instance, null, 0);
      if (record != null) {
        sessions.put(instance, new LiveInstance(record).getEphemeralOwner());
      }
    }
    return sessions;
  }

  /**
   * @return the served layout: current states of live instances' sessions, read through Helix's data
   *         accessor, which merges bucketized current states
   */
  public Map<String, Map<String, Map<String, String>>> servedLayout() {
    Map<String, Map<String, Map<String, String>>> layout = new TreeMap<>();
    ZKHelixDataAccessor helix = new ZKHelixDataAccessor(_cluster, _accessor);
    for (Map.Entry<String, String> live : liveSessions().entrySet()) {
      Map<String, CurrentState> states =
          helix.getChildValuesMap(helix.keyBuilder().currentStates(live.getKey(), live.getValue()), true);
      for (CurrentState currentState : states.values()) {
        currentState.getPartitionStateMap().forEach((partition, state) -> {
          if (!"DROPPED".equals(state)) {
            layout.computeIfAbsent(currentState.getResourceName(), k -> new TreeMap<>())
                .computeIfAbsent(partition, k -> new TreeMap<>()).put(live.getKey(), state);
          }
        });
      }
    }
    return layout;
  }

  public int pendingMessages() {
    int count = 0;
    for (String instance : liveSessions().keySet()) {
      count += _accessor.getChildNames("/" + _cluster + "/INSTANCES/" + instance + "/MESSAGES", 0).size();
    }
    return count;
  }

  /** @return modification ids of the baseline and best possible writes, to detect new passes */
  public long[] assignmentVersions() {
    long[] versions = new long[2];
    String[] kinds = {"BASELINE", "BEST_POSSIBLE"};
    for (int i = 0; i < 2; i++) {
      Stat stat = _accessor.getStat("/" + _cluster + "/ASSIGNMENT_METADATA/" + kinds[i] + "/LAST_SUCCESSFUL_WRITE", 0);
      versions[i] = stat == null ? -1 : stat.getMzxid();
    }
    return versions;
  }

  public Map<String, Map<String, Map<String, String>>> baseline() {
    return Layouts.fromAssignments(new Store(_buckets, _cluster).getBaseline());
  }

  public Map<String, Map<String, Map<String, String>>> bestPossible() {
    return Layouts.fromAssignments(new Store(_buckets, _cluster).getBestPossibleAssignment());
  }

  /** @return records under a relative path written by the controller (for example histories) */
  public ZNRecord read(String relativePath) {
    return _accessor.get("/" + _cluster + "/" + relativePath, null, 0);
  }

  @Override
  public void close() {
    // The controller goes first, so it doesn't rebalance and send messages while participants leave.
    stopController();
    stopParticipants(PARTICIPANT_CLOSE_SECONDS);
    if (_buckets != null) {
      _buckets.disconnect();
    }
    _admin.close();
    _accessor.close();
    _zkConnections.shutdown();
    try {
      _zkConnections.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    _zk.shutdown(true);
  }

  static void deleteRecursively(Path path) throws IOException {
    if (!Files.exists(path)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(path)) {
      for (Path p : (Iterable<Path>) walk.sorted(Comparator.reverseOrder())::iterator) {
        Files.delete(p);
      }
    }
  }

  /**
   * The production assignment store, reading and writing ZooKeeper buckets. The store disconnects its
   * accessor when closed or finalized, so it gets a view of the shared accessor that cannot disconnect it.
   */
  static class Store extends AssignmentMetadataStore {
    Store(ZkBucketDataAccessor buckets, String cluster) {
      super(new SharedBuckets(buckets), cluster);
    }
  }

  /** Delegates to a shared bucket accessor; {@link #disconnect()} leaves it open. */
  static final class SharedBuckets implements org.apache.helix.BucketDataAccessor {
    private final ZkBucketDataAccessor _delegate;

    SharedBuckets(ZkBucketDataAccessor delegate) {
      _delegate = delegate;
    }

    @Override
    public <T extends org.apache.helix.HelixProperty> boolean compressedBucketWrite(String path, T value)
        throws IOException {
      return _delegate.compressedBucketWrite(path, value);
    }

    @Override
    public <T extends org.apache.helix.HelixProperty> org.apache.helix.HelixProperty compressedBucketRead(
        String path, Class<T> helixPropertySubType) {
      return _delegate.compressedBucketRead(path, helixPropertySubType);
    }

    @Override
    public void compressedBucketDelete(String path) {
      _delegate.compressedBucketDelete(path);
    }

    @Override
    public void disconnect() {
      // The shared accessor is closed by LocalCluster#close.
    }
  }

  /** @return per-instance names known to ZooKeeper, for diagnostics */
  public Map<String, Integer> counts() {
    Map<String, Integer> counts = new HashMap<>();
    counts.put("instances", _accessor.getChildNames("/" + _cluster + "/CONFIGS/PARTICIPANT", 0).size());
    counts.put("live", liveSessions().size());
    counts.put("participants", _participants.size());
    return counts;
  }
}
