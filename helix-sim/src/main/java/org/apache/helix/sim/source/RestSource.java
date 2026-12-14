package org.apache.helix.sim.source;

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
import java.io.PrintStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.sim.cluster.ClusterNormalizer;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Manifest;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.sim.util.Json;
import org.apache.helix.zookeeper.datamodel.ZNRecord;

/**
 * Copies a cluster through helix-rest read endpoints. It does not read the WAGED assignments yet
 * (newer helix-rest serves them under {@code /clusters/{c}/wagedAssignment}), so the baseline and best
 * possible start from the served layout (flagged in the manifest). Current states come from the
 * external views unless per-instance current states are requested. It also copies the maintenance
 * signal, and uses helix-rest's ZooKeeper endpoint to count pending messages and to flag a copy taken
 * while the cluster changed (a copy is many requests, not one point in time).
 */
public class RestSource {
  /** Version recorded for a znode that did not exist. */
  private static final Long ABSENT = -1L;
  private final String _base;
  private final Map<String, String> _headers;
  private final HttpClient _client;
  private final PrintStream _log;
  private final int _parallelism;

  /**
   * @param base helix-rest base URL, the part before {@code /clusters}, for example
   *          {@code http://localhost:8100/admin/v2}
   */
  public RestSource(String base, Map<String, String> headers, int parallelism, PrintStream log) {
    _base = base.endsWith("/") ? base.substring(0, base.length() - 1) : base;
    _headers = headers == null ? new LinkedHashMap<>() : headers;
    _parallelism = Math.max(1, parallelism);
    _log = log;
    _client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(20))
        .followRedirects(HttpClient.Redirect.NORMAL).build();
  }

  public ClusterState copy(String cluster, boolean currentStates) throws Exception {
    String root = "/clusters/" + encode(cluster);
    ClusterState state = new ClusterState(cluster);
    long start = System.currentTimeMillis();
    // Versions read before what they guard, so a change between the two is caught at the end.
    String configZnode = cluster + "/CONFIGS/CLUSTER/" + cluster;
    Long configBefore = version(configZnode);
    Long liveBefore = childVersion(cluster + "/LIVEINSTANCES");
    state.put(ClusterState.clusterConfigPath(cluster), record(get(root + "/configs")));

    JsonNode models = get(root + "/statemodeldefs");
    for (JsonNode name : models.path("stateModelDefinitions")) {
      state.put(ClusterState.stateModelDefPath(name.asText()),
          record(get(root + "/statemodeldefs/" + encode(name.asText()))));
    }

    JsonNode instances = get(root + "/instances");
    List<String> instanceNames = texts(instances.path("instances"));
    List<String> online = texts(instances.path("online"));
    JsonNode resources = get(root + "/resources");
    List<String> idealStates = texts(resources.path("idealStates"));
    List<String> externalViews = texts(resources.path("externalViews"));
    log("copying " + instanceNames.size() + " instances (" + online.size() + " online) and "
        + idealStates.size() + " resources from " + _base);
    Manifest manifest = state.getManifest();
    Map<String, Long> versionsBefore = new ConcurrentHashMap<>();
    Map<String, Future<JsonNode>> messages = new LinkedHashMap<>();

    ExecutorService pool = Executors.newFixedThreadPool(_parallelism);
    try {
      Map<String, Future<JsonNode>> pending = new LinkedHashMap<>();
      for (String instance : instanceNames) {
        String path = root + "/instances/" + encode(instance);
        pending.put(ClusterState.instanceConfigPath(instance), pool.submit(watched(versionsBefore,
            cluster + "/CONFIGS/PARTICIPANT/" + instance, () -> get(path + "/configs"))));
        pending.put(ClusterState.historyPath(instance), pool.submit(() -> getOrNull(path + "/history")));
        messages.put(instance, pool.submit(() -> stat(cluster + "/INSTANCES/" + instance + "/MESSAGES")));
      }
      for (String resource : idealStates) {
        String path = root + "/resources/" + encode(resource);
        pending.put(ClusterState.idealStatePath(resource), pool.submit(watched(versionsBefore,
            cluster + "/IDEALSTATES/" + resource, () -> get(path + "/idealState"))));
        pending.put(ClusterState.resourceConfigPath(resource), pool.submit(watched(versionsBefore,
            cluster + "/CONFIGS/RESOURCE/" + resource, () -> getOrNull(path + "/configs"))));
      }
      for (String resource : externalViews) {
        String path = root + "/resources/" + encode(resource) + "/externalView";
        pending.put(ClusterState.externalViewPath(resource), pool.submit(watched(versionsBefore,
            cluster + "/EXTERNALVIEW/" + resource, () -> getOrNull(path))));
      }
      if (currentStates) {
        for (String instance : online) {
          for (String resource : idealStates) {
            String path = root + "/instances/" + encode(instance) + "/resources/" + encode(resource);
            pending.put(ClusterState.currentStatePath(instance, resource), pool.submit(() -> getOrNull(path)));
          }
        }
      }
      for (Map.Entry<String, Future<JsonNode>> entry : pending.entrySet()) {
        JsonNode node = entry.getValue().get();
        if (node != null && node.has("id")) {
          state.put(entry.getKey(), record(node));
        }
      }
      copyMessageCounts(messages, manifest);
      checkForChanges(cluster, pool, versionsBefore, configZnode, configBefore, liveBefore, new TreeSet<>(online),
          root, manifest);
    } finally {
      pool.shutdownNow();
    }
    for (String instance : online) {
      LiveInstance liveInstance = new LiveInstance(instance);
      liveInstance.setSessionId(ClusterNormalizer.syntheticSession(instance, 0));
      state.putLiveInstance(liveInstance);
    }
    copyMaintenance(state, root, manifest);
    JsonNode controller = getOrNull(root + "/controller");
    manifest.source = "rest";
    manifest.sourceDetail = _base + root;
    manifest.capturedAtMillis = start;
    manifest.capturedAt = java.time.Instant.ofEpochMilli(start).toString();
    if (controller != null && controller.has("HELIX_VERSION")) {
      manifest.controllerHelixVersion = controller.get("HELIX_VERSION").asText();
    }
    manifest.notes.add("Copied through helix-rest in " + (System.currentTimeMillis() - start) / 1000 + "s"
        + (currentStates ? " with per-instance current states" : "; current states from external views"));
    ClusterNormalizer.normalize(state, true);
    return state;
  }

  /** Notes messages pending at capture: the copy starts with no transition in flight. */
  private static void copyMessageCounts(Map<String, Future<JsonNode>> messages, Manifest manifest)
      throws Exception {
    long pending = 0;
    int instances = 0;
    int known = 0;
    for (Future<JsonNode> future : messages.values()) {
      JsonNode stat = future.get();
      if (stat != null && stat.has("numChildren")) {
        known++;
        long count = stat.get("numChildren").asLong();
        pending += count;
        instances += count > 0 ? 1 : 0;
      }
    }
    if (known == 0 && !messages.isEmpty()) {
      manifest.addFidelity(Manifest.PENDING_MESSAGES_UNKNOWN);
    } else if (pending > 0) {
      manifest.addFidelity(Manifest.PENDING_MESSAGES);
      manifest.notes.add(pending + " message(s) were pending on " + instances + " instance(s) at capture; the copy "
          + "starts with no transition in flight.");
    }
  }

  /**
   * @return a read that first records the znode's version (ABSENT when it has none), to compare once
   *         the whole copy is done
   */
  private Callable<JsonNode> watched(Map<String, Long> versionsBefore, String znode, Callable<JsonNode> read) {
    return () -> {
      Long before = version(znode);
      versionsBefore.put(znode, before == null ? ABSENT : before);
      return read.call();
    };
  }

  /**
   * Flags a copy taken while the cluster changed: a cluster config, instance config, ideal state,
   * resource config or external view whose version moved between just before it was read and the end
   * of the copy, or live instances that joined, left or restarted (the live instances' child version).
   * Current states are not checked one by one: transitions show in the external views.
   */
  private void checkForChanges(String cluster, ExecutorService pool, Map<String, Long> versionsBefore,
      String configZnode, Long configBefore, Long liveBefore, Set<String> onlineBefore, String root,
      Manifest manifest) throws Exception {
    if (configBefore == null) {
      manifest.addFidelity(Manifest.CHANGE_CHECK_UNAVAILABLE);
      return;
    }
    Map<String, Future<Long>> after = new TreeMap<>();
    for (String znode : versionsBefore.keySet()) {
      after.put(znode, pool.submit(() -> version(znode)));
    }
    Map<String, int[]> byKind = new LinkedHashMap<>();
    for (String kind : new String[]{"CONFIGS/PARTICIPANT", "IDEALSTATES", "CONFIGS/RESOURCE", "EXTERNALVIEW"}) {
      byKind.put(kind, new int[2]);
    }
    for (Map.Entry<String, Future<Long>> entry : after.entrySet()) {
      String znode = entry.getKey();
      String relative = znode.substring(cluster.length() + 1);
      int[] counts = byKind.get(relative.substring(0, relative.lastIndexOf('/')));
      Long now = entry.getValue().get();
      counts[1]++;
      if (!Objects.equals(now == null ? ABSENT : now, versionsBefore.get(znode))) {
        counts[0]++;
      }
    }
    List<String> what = new ArrayList<>();
    if (!Objects.equals(configBefore, version(configZnode))) {
      what.add("the cluster config");
    }
    String[] names = {"instance configs", "ideal states", "resource configs", "external views"};
    int index = 0;
    for (int[] counts : byKind.values()) {
      if (counts[0] > 0) {
        what.add(counts[0] + " of " + counts[1] + " " + names[index]);
      }
      index++;
    }
    Long liveAfter = childVersion(cluster + "/LIVEINSTANCES");
    JsonNode instances = getOrNullQuietly(root + "/instances");
    if (instances == null || liveBefore == null || liveAfter == null) {
      manifest.addFidelity(Manifest.CHANGE_CHECK_UNAVAILABLE);
    }
    if ((instances != null && !new TreeSet<>(texts(instances.path("online"))).equals(onlineBefore))
        || (liveBefore != null && liveAfter != null && !liveBefore.equals(liveAfter))) {
      what.add("the live instances (joined, left or restarted)");
    }
    if (!what.isEmpty()) {
      manifest.addFidelity(Manifest.CHANGED_DURING_COPY);
      manifest.notes.add("Changed while the copy ran: " + String.join(", ", what) + ".");
    }
  }

  /**
   * Copies the maintenance signal, so the simulated controller is in maintenance mode when the cluster was.
   * Without an answer from helix-rest the copy is out of maintenance mode, and the manifest says so.
   */
  private void copyMaintenance(ClusterState state, String root, Manifest manifest) {
    try {
      JsonNode flag = getOrNull(root + "/maintenance");
      if (flag == null || !flag.has("maintenance")) {
        manifest.addFidelity(Manifest.MAINTENANCE_UNKNOWN);
        return;
      }
      if (!flag.get("maintenance").asBoolean()) {
        return;
      }
      ZNRecord signal = new ZNRecord("maintenance");
      JsonNode fields = getOrNull(root + "/controller/maintenanceSignal");
      if (fields != null) {
        fields.fields().forEachRemaining(field -> {
          if (!"clusterName".equals(field.getKey())) {
            signal.setSimpleField(field.getKey(), field.getValue().asText());
          }
        });
      }
      state.put(StateOps.MAINTENANCE_PATH, signal);
      String reason = signal.getSimpleField("REASON");
      manifest.notes.add("In maintenance mode at capture" + (reason == null ? "" : " (" + reason + ")")
          + ": the controller moves nothing until it leaves; a maintenance: off event ends it.");
    } catch (IOException e) {
      manifest.addFidelity(Manifest.MAINTENANCE_UNKNOWN);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      manifest.addFidelity(Manifest.MAINTENANCE_UNKNOWN);
    }
  }

  /** @return the stat of the znode, relative to the ZooKeeper root, through helix-rest; null if unavailable */
  private JsonNode stat(String znode) {
    StringBuilder path = new StringBuilder("/zookeeper");
    for (String segment : znode.split("/")) {
      path.append('/').append(encode(segment));
    }
    return getOrNullQuietly(path + "?command=getStat");
  }

  /** @return the response, or null when it is not found or the request fails */
  private JsonNode getOrNullQuietly(String path) {
    try {
      return getOrNull(path);
    } catch (IOException e) {
      return null;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    }
  }

  /** @return the data version of the znode, or null if unavailable */
  private Long version(String znode) {
    JsonNode stat = stat(znode);
    return stat != null && stat.has("version") ? stat.get("version").asLong() : null;
  }

  /** @return the znode's child version, which every child created or deleted moves */
  private Long childVersion(String znode) {
    JsonNode stat = stat(znode);
    return stat != null && stat.has("cversion") ? stat.get("cversion").asLong() : null;
  }

  private JsonNode get(String path) throws IOException, InterruptedException {
    JsonNode node = getOrNull(path);
    if (node == null) {
      throw new IOException("GET " + _base + path + " returned not found");
    }
    return node;
  }

  private JsonNode getOrNull(String path) throws IOException, InterruptedException {
    HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(_base + path))
        .timeout(Duration.ofSeconds(60)).header("Accept", "application/json").GET();
    _headers.forEach(request::header);
    HttpResponse<String> response = _client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    if (response.statusCode() == 404 || response.statusCode() == 400) {
      return null;
    }
    if (response.statusCode() / 100 != 2) {
      throw new IOException("GET " + _base + path + " returned HTTP " + response.statusCode() + ": "
          + Json.abbreviate(response.body()));
    }
    return Json.MAPPER.readTree(response.body());
  }

  private static ZNRecord record(JsonNode node) throws IOException {
    return Json.toRecord(node);
  }

  private static List<String> texts(JsonNode array) {
    List<String> result = new ArrayList<>();
    for (JsonNode item : array) {
      result.add(item.asText());
    }
    return result;
  }

  private static String encode(String segment) {
    return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
  }

  private void log(String message) {
    if (_log != null) {
      _log.println(message);
    }
  }
}
