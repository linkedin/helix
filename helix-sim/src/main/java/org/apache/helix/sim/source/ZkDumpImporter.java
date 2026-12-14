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

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.helix.HelixProperty;
import org.apache.helix.controller.rebalancer.waged.AssignmentMetadataStore;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.sim.cluster.ClusterNormalizer;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Layouts;
import org.apache.helix.sim.cluster.Manifest;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.sim.util.Json;
import org.apache.helix.zookeeper.datamodel.ZNRecord;

/**
 * Imports a ZooKeeper dump folder: the znodes of one Helix cluster at one point in time, from any tool
 * that can read ZooKeeper or its snapshots. The format:
 * <ul>
 * <li>One or more {@code *.jsonl} files, read in name order. Each line is one znode:
 * {@code {"path": "/MyCluster/IDEALSTATES/db", "data": "<text>"}}, or {@code "dataBase64"} for binary
 * data. Data may be gzip-compressed, as Helix writes large records. Znodes without data can be left
 * out. A path may appear once. Live instances may carry their session as {@code "ephemeralOwner"}
 * (the znode's stat, decimal or 0x-prefixed hex); otherwise their SESSION_ID field is used.</li>
 * <li>An optional {@code dump.json}: {@code {"cluster": "MyCluster", "capturedAt": "<ISO-8601 time or
 * epoch millis>", "covers": ["/MyCluster/CONTROLLER", "/MyCluster/INSTANCES"]}}. {@code covers} lists
 * the subtrees the dump holds completely, so a znode missing under them did not exist (for example no
 * maintenance signal: the cluster was not in maintenance mode).</li>
 * </ul>
 * It reads, under {@code /<cluster>}: CONFIGS (cluster, participants, resources), IDEALSTATES,
 * EXTERNALVIEW, STATEMODELDEFS, LIVEINSTANCES, INSTANCES/&lt;instance&gt;/HISTORY, the current states
 * of each live instance's live session, the MESSAGES (counted), CONTROLLER/LEADER and MAINTENANCE, and
 * the WAGED assignments under ASSIGNMENT_METADATA (BASELINE and BEST_POSSIBLE, as ZkBucketDataAccessor
 * writes them). Bucketized ideal states, external views and current states are merged from their
 * bucket znodes.
 */
public final class ZkDumpImporter {
  public static final String META = "dump.json";
  private static final String BUCKET_SIZE = "BUCKET_SIZE";

  private ZkDumpImporter() {
  }

  /** @return true if the folder holds a ZooKeeper dump: a dump.json or a .jsonl file */
  public static boolean looksLikeDump(Path dir) throws IOException {
    if (Files.isRegularFile(dir.resolve(META))) {
      return true;
    }
    return !dumpFiles(dir).isEmpty();
  }

  private static List<Path> dumpFiles(Path dir) throws IOException {
    try (Stream<Path> files = Files.list(dir)) {
      return files.filter(f -> f.getFileName().toString().endsWith(".jsonl") && Files.isRegularFile(f))
          .sorted().collect(Collectors.toList());
    }
  }

  /** The znodes of a dump: path to raw data, and what the dump says about itself. */
  static final class Dump {
    final Map<String, byte[]> data = new TreeMap<>();
    final Map<String, Long> owners = new TreeMap<>();
    final List<String> covers = new ArrayList<>();
    String cluster;
    Long capturedAt;

    boolean covers(String path) {
      return covers.stream().anyMatch(c -> path.equals(c) || path.startsWith(c.endsWith("/") ? c : c + "/"));
    }
  }

  /**
   * @param cluster the cluster to import; from dump.json, else inferred from the znodes, when null
   * @param capturedAt overrides the dump's capture time when not null
   */
  public static ClusterState importDump(Path dir, String cluster, Long capturedAt) throws IOException {
    Dump dump = read(dir);
    if (cluster == null) {
      cluster = dump.cluster != null ? dump.cluster : inferCluster(dump);
    }
    String root = "/" + cluster + "/";
    if (!dump.data.containsKey(root + "CONFIGS/CLUSTER/" + cluster)) {
      throw new IOException("The dump has no cluster config at " + root + "CONFIGS/CLUSTER/" + cluster);
    }
    ClusterState state = new ClusterState(cluster);
    Manifest manifest = state.getManifest();
    List<String> unreadable = new ArrayList<>();
    Map<String, ZNRecord> live = new TreeMap<>();
    for (Map.Entry<String, byte[]> entry : dump.data.entrySet()) {
      String[] parts = relative(entry.getKey(), root);
      if (parts != null && parts.length == 2 && parts[0].equals("LIVEINSTANCES")) {
        ZNRecord record = record(entry.getKey(), entry.getValue(), unreadable);
        if (record != null) {
          Long owner = dump.owners.get(entry.getKey());
          if (owner != null) {
            // The znode's owner is the live session; SESSION_ID keeps it once the record is written out.
            record.setEphemeralOwner(owner);
            record.setSimpleField(LiveInstance.LiveInstanceProperty.SESSION_ID.name(), Long.toHexString(owner));
          }
          live.put(parts[1], record);
        }
      }
    }
    int currentStates = 0;
    int staleSessions = 0;
    long messages = 0;
    for (Map.Entry<String, byte[]> entry : dump.data.entrySet()) {
      String path = entry.getKey();
      String[] parts = relative(path, root);
      if (parts == null) {
        continue;
      }
      String top = parts[0];
      String target = null;
      if (top.equals("CONFIGS") && parts.length == 3
          && (parts[1].equals("CLUSTER") || parts[1].equals("PARTICIPANT") || parts[1].equals("RESOURCE"))) {
        target = String.join("/", parts);
      } else if ((top.equals("IDEALSTATES") || top.equals("EXTERNALVIEW") || top.equals("STATEMODELDEFS")
          || top.equals("LIVEINSTANCES")) && parts.length == 2) {
        target = String.join("/", parts);
      } else if (top.equals("INSTANCES") && parts.length == 3 && parts[2].equals("HISTORY")) {
        target = String.join("/", parts);
      } else if (top.equals("INSTANCES") && parts.length == 4 && parts[2].equals("MESSAGES")) {
        messages++;
      } else if (top.equals("INSTANCES") && parts.length == 5 && parts[2].equals("CURRENTSTATES")) {
        // Current states of an instance's live session only: older sessions' are left-overs.
        String session = live.containsKey(parts[1]) ? new LiveInstance(live.get(parts[1])).getEphemeralOwner() : null;
        if (session == null || !session.equals(parts[3])) {
          staleSessions++;
          continue;
        }
        target = ClusterState.currentStatePath(parts[1], parts[4]);
        currentStates++;
      }
      if (target == null) {
        continue;
      }
      ZNRecord record = top.equals("LIVEINSTANCES") ? live.get(parts[1]) : record(path, entry.getValue(), unreadable);
      if (record != null) {
        state.put(target, mergeBuckets(dump, path, record, unreadable));
      }
    }
    state.setBaseline(assignment(dump, root + "ASSIGNMENT_METADATA/BASELINE"));
    state.setBestPossible(assignment(dump, root + "ASSIGNMENT_METADATA/BEST_POSSIBLE"));

    manifest.source = "zk-dump";
    manifest.sourceDetail = dir.toAbsolutePath().toString();
    manifest.capturedAtMillis = capturedAt != null ? capturedAt : dump.capturedAt;
    if (manifest.capturedAtMillis != null) {
      manifest.capturedAt = Instant.ofEpochMilli(manifest.capturedAtMillis).toString();
    } else {
      manifest.addFidelity(Manifest.CAPTURED_AT_UNKNOWN);
    }
    byte[] leader = dump.data.get(root + "CONTROLLER/LEADER");
    ZNRecord leaderRecord = leader == null ? null : record(root + "CONTROLLER/LEADER", leader, unreadable);
    if (leaderRecord != null) {
      manifest.controllerHelixVersion = leaderRecord.getSimpleField("HELIX_VERSION");
    }
    String maintenancePath = root + "CONTROLLER/MAINTENANCE";
    ZNRecord maintenance = dump.data.containsKey(maintenancePath)
        ? record(maintenancePath, dump.data.get(maintenancePath), unreadable) : null;
    if (maintenance != null) {
      state.put(StateOps.MAINTENANCE_PATH, maintenance);
      String reason = maintenance.getSimpleField("REASON");
      manifest.notes.add("In maintenance mode at capture" + (reason == null ? "" : " (" + reason + ")")
          + ": the controller moves nothing until it leaves; a maintenance: off event ends it.");
    } else if (!dump.covers(maintenancePath)) {
      manifest.addFidelity(Manifest.MAINTENANCE_UNKNOWN);
    }
    boolean instancesCovered = dump.covers(root + "INSTANCES")
        || dump.data.keySet().stream().anyMatch(p -> p.startsWith(root + "INSTANCES/"));
    if (!instancesCovered) {
      manifest.addFidelity(Manifest.PENDING_MESSAGES_UNKNOWN);
    } else if (messages > 0) {
      manifest.addFidelity(Manifest.PENDING_MESSAGES);
      manifest.notes.add(messages + " message(s) were pending at capture; the copy starts with no transition "
          + "in flight.");
    }
    if (staleSessions > 0) {
      manifest.notes.add("Skipped " + staleSessions + " current state(s) of sessions other than the live ones.");
    }
    if (!unreadable.isEmpty()) {
      manifest.addFidelity(Manifest.UNREADABLE_ZNODES);
      manifest.notes.add(unreadable.size() + " znode(s) could not be read as Helix records and were skipped: "
          + describe(unreadable));
    }
    manifest.notes.add("Imported " + dump.data.size() + " znodes" + (currentStates > 0 ? ", " + currentStates
        + " of them current states" : "") + ", from a ZooKeeper dump.");
    ClusterNormalizer.normalize(state, true);
    return state;
  }

  static Dump read(Path dir) throws IOException {
    Dump dump = new Dump();
    Path meta = dir.resolve(META);
    if (Files.isRegularFile(meta)) {
      JsonNode node = Json.MAPPER.readTree(meta.toFile());
      if (node.hasNonNull("cluster")) {
        dump.cluster = node.get("cluster").asText();
      }
      if (node.hasNonNull("capturedAt")) {
        JsonNode at = node.get("capturedAt");
        dump.capturedAt = at.isNumber() ? Long.valueOf(at.asLong()) : Long.valueOf(Instant.parse(at.asText()).toEpochMilli());
      }
      for (JsonNode cover : node.path("covers")) {
        dump.covers.add(cover.asText());
      }
    }
    List<Path> files = dumpFiles(dir);
    if (files.isEmpty()) {
      throw new IOException(dir + " has no .jsonl files of znodes");
    }
    for (Path file : files) {
      int lineNumber = 0;
      try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
        String line;
        while ((line = reader.readLine()) != null) {
          lineNumber++;
          if (line.trim().isEmpty()) {
            continue;
          }
          String where = file.getFileName() + ":" + lineNumber;
          JsonNode node;
          try {
            node = Json.MAPPER.readTree(line);
          } catch (IOException e) {
            throw new IOException(where + ": not a JSON object: " + e.getMessage(), e);
          }
          String path = node.path("path").asText(null);
          if (path == null || !path.startsWith("/")) {
            throw new IOException(where + ": each line needs an absolute \"path\"");
          }
          byte[] bytes;
          if (node.hasNonNull("dataBase64")) {
            bytes = Base64.getDecoder().decode(node.get("dataBase64").asText());
          } else if (node.hasNonNull("data")) {
            bytes = node.get("data").asText().getBytes(StandardCharsets.UTF_8);
          } else {
            continue;
          }
          JsonNode owner = node.get("ephemeralOwner");
          if (owner != null && !owner.isNull()) {
            String text = owner.asText().trim();
            dump.owners.put(path, text.startsWith("0x") ? Long.parseUnsignedLong(text.substring(2), 16)
                : Long.parseLong(text));
          }
          if (dump.data.put(path, bytes) != null) {
            throw new IOException(where + ": " + path + " appears more than once");
          }
        }
      }
    }
    return dump;
  }

  private static String[] relative(String path, String root) {
    return path.startsWith(root) ? path.substring(root.length()).split("/") : null;
  }

  /** @return the znode's data, gunzipped when Helix compressed it */
  static byte[] uncompressed(byte[] bytes) throws IOException {
    if (bytes.length > 2 && (bytes[0] & 0xff) == 0x1f && (bytes[1] & 0xff) == 0x8b) {
      try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(bytes))) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        int read;
        while ((read = in.read(buffer)) > 0) {
          out.write(buffer, 0, read);
        }
        return out.toByteArray();
      }
    }
    return bytes;
  }

  /** @return the znode as a ZNRecord, or null (listed as unreadable) when it is not one */
  private static ZNRecord record(String path, byte[] bytes, List<String> unreadable) {
    try {
      return Json.toRecord(Json.MAPPER.readTree(uncompressed(bytes)));
    } catch (IOException | RuntimeException e) {
      unreadable.add(path);
      return null;
    }
  }

  /** Merges the bucket znodes of a bucketized record, as Helix's data accessor reads them. */
  private static ZNRecord mergeBuckets(Dump dump, String path, ZNRecord record, List<String> unreadable) {
    String bucketSize = record.getSimpleField(BUCKET_SIZE);
    if (bucketSize == null || bucketSize.trim().equals("0")) {
      return record;
    }
    List<String> buckets = dump.data.keySet().stream()
        .filter(p -> p.startsWith(path + "/") && p.indexOf('/', path.length() + 1) < 0)
        .collect(Collectors.toList());
    if (buckets.isEmpty()) {
      // Left for the normalizer, which flags a bucketized record without its buckets.
      return record;
    }
    record.getMapFields().clear();
    record.getListFields().clear();
    for (String bucket : buckets) {
      ZNRecord part = record(bucket, dump.data.get(bucket), unreadable);
      if (part != null) {
        record.getSimpleFields().putAll(part.getSimpleFields());
        record.getListFields().putAll(part.getListFields());
        record.getMapFields().putAll(part.getMapFields());
      }
    }
    record.getSimpleFields().remove(BUCKET_SIZE);
    return record;
  }

  /**
   * Reassembles a WAGED assignment as ZkBucketDataAccessor wrote it: LAST_SUCCESSFUL_WRITE names the
   * version, {@code <version>/METADATA} holds BUCKET_SIZE and DATA_SIZE, and buckets {@code 0..n-1}
   * hold the gzip-compressed record.
   *
   * @return the assignment, or null when the dump has none
   */
  static Map<String, Map<String, Map<String, String>>> assignment(Dump dump, String base) throws IOException {
    byte[] lastWrite = dump.data.get(base + "/LAST_SUCCESSFUL_WRITE");
    if (lastWrite == null) {
      return null;
    }
    String version = new String(lastWrite, StandardCharsets.UTF_8).trim();
    byte[] metadata = dump.data.get(base + "/" + version + "/METADATA");
    if (metadata == null) {
      throw new IOException("No " + base + "/" + version + "/METADATA in the dump");
    }
    JsonNode sizes = Json.MAPPER.readTree(metadata);
    int bucketSize = Integer.parseInt(sizes.path("BUCKET_SIZE").asText("0"));
    int dataSize = Integer.parseInt(sizes.path("DATA_SIZE").asText("-1"));
    if (bucketSize <= 0 || dataSize < 0) {
      throw new IOException(base + "/" + version + "/METADATA has no BUCKET_SIZE or DATA_SIZE");
    }
    ByteArrayOutputStream blob = new ByteArrayOutputStream();
    int buckets = (dataSize + bucketSize - 1) / bucketSize;
    for (int bucket = 0; bucket < buckets; bucket++) {
      byte[] data = dump.data.get(base + "/" + version + "/" + bucket);
      if (data == null) {
        throw new IOException("No bucket " + base + "/" + version + "/" + bucket + " in the dump");
      }
      blob.write(data, 0, Math.min(data.length, dataSize - blob.size()));
    }
    if (blob.size() != dataSize) {
      throw new IOException(base + ": the buckets hold " + blob.size() + " bytes, expected " + dataSize);
    }
    ZNRecord combined = Json.toRecord(Json.MAPPER.readTree(uncompressed(blob.toByteArray())));
    return Layouts.fromAssignments(AssignmentMetadataStore.splitAssignments(new HelixProperty(combined)));
  }

  private static String inferCluster(Dump dump) throws IOException {
    Set<String> clusters = new TreeSet<>();
    for (String path : dump.data.keySet()) {
      String[] parts = path.split("/");
      if (parts.length == 5 && parts[2].equals("CONFIGS") && parts[3].equals("CLUSTER") && parts[1].equals(parts[4])) {
        clusters.add(parts[1]);
      }
    }
    if (clusters.size() != 1) {
      throw new IOException(clusters.isEmpty() ? "The dump has no cluster config (/<cluster>/CONFIGS/CLUSTER/<cluster>)"
          : "The dump holds several clusters " + clusters + "; name one with --cluster");
    }
    return clusters.iterator().next();
  }

  private static String describe(List<String> items) {
    int shown = Math.min(5, items.size());
    return String.join(", ", items.subList(0, shown)) + (items.size() > shown ? " and " + (items.size() - shown)
        + " more" : "");
  }
}
