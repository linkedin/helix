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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

import org.apache.helix.model.ExternalView;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.sim.cluster.ClusterState;
import org.apache.helix.sim.cluster.Layouts;
import org.apache.helix.sim.cluster.Manifest;
import org.apache.helix.sim.engine.StateOps;
import org.apache.helix.sim.util.Json;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.ZNRecordBucketizer;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordJacksonSerializer;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestZkDumpImporter {
  private static final ZNRecordJacksonSerializer SERIALIZER = new ZNRecordJacksonSerializer();

  /** Collects dump lines: one JSON object per znode. */
  private static class Writer {
    final List<String> lines = new ArrayList<>();

    void text(String path, ZNRecord record) {
      line(path, "data", Json.compact(record), null);
    }

    void binary(String path, byte[] bytes) {
      line(path, "dataBase64", Base64.getEncoder().encodeToString(bytes), null);
    }

    void line(String path, String field, String value, Long ephemeralOwner) {
      Map<String, Object> line = new LinkedHashMap<>();
      line.put("path", path);
      line.put(field, value);
      if (ephemeralOwner != null) {
        line.put("ephemeralOwner", "0x" + Long.toHexString(ephemeralOwner));
      }
      lines.add(Json.compact(line));
    }

    void write(Path file) throws IOException {
      Files.write(file, String.join("\n", lines).concat("\n").getBytes(StandardCharsets.UTF_8));
    }
  }

  private static byte[] gzip(byte[] bytes) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
      gzip.write(bytes);
    }
    return out.toByteArray();
  }

  /**
   * Writes a cluster as a dump, the way Helix lays it out in ZooKeeper: db0's external view
   * bucketized, db1's gzip-compressed, current states under each live instance's session (node_0 also
   * has a stale session), and the WAGED assignments in two buckets each.
   */
  private static Writer dump(ClusterState state) throws IOException {
    String root = "/" + state.getClusterName();
    Writer out = new Writer();
    Map<String, Long> owners = new LinkedHashMap<>();
    state.getZnodes().forEach((path, record) -> {
      if (path.startsWith("CONFIGS/") || path.startsWith("IDEALSTATES/") || path.startsWith("STATEMODELDEFS/")
          || path.endsWith("/HISTORY")) {
        out.text(root + "/" + path, record);
      }
    });
    long owner = 0x1000000000L;
    for (Map.Entry<String, LiveInstance> live : state.getLiveInstances().entrySet()) {
      owners.put(live.getKey(), ++owner);
      out.line(root + "/LIVEINSTANCES/" + live.getKey(), "data", Json.compact(live.getValue().getRecord()), owner);
    }
    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    Map<String, Map<String, Map<String, String>>> byInstance = new java.util.TreeMap<>();
    served.forEach((resource, partitions) -> partitions.forEach((partition, replicas) -> replicas.forEach(
        (instance, st) -> TestClusters.place(byInstance, instance, resource + "|" + partition, "x", st))));
    for (String instance : owners.keySet()) {
      Map<String, ZNRecord> records = new java.util.TreeMap<>();
      byInstance.getOrDefault(instance, java.util.Collections.emptyMap()).forEach((key, value) -> {
        String[] rp = key.split("\\|");
        records.computeIfAbsent(rp[0], ZNRecord::new).setMapField(rp[1],
            java.util.Collections.singletonMap("CURRENT_STATE", value.get("x")));
      });
      String session = Long.toHexString(owners.get(instance));
      records.forEach((resource, record) -> out.text(root + "/INSTANCES/" + instance + "/CURRENTSTATES/" + session
          + "/" + resource, record));
    }
    ZNRecord stale = new ZNRecord("db0");
    stale.setMapField("db0_0", java.util.Collections.singletonMap("CURRENT_STATE", "ERROR"));
    out.text(root + "/INSTANCES/node_0/CURRENTSTATES/deadbeef/db0", stale);
    for (Map.Entry<String, Map<String, Map<String, String>>> resource : served.entrySet()) {
      ExternalView view = new ExternalView(resource.getKey());
      resource.getValue().forEach(view::setStateMap);
      String path = root + "/EXTERNALVIEW/" + resource.getKey();
      if (resource.getKey().equals("db0")) {
        ZNRecord parent = new ZNRecord(resource.getKey());
        parent.setSimpleField("BUCKET_SIZE", "4");
        out.text(path, parent);
        new ZNRecordBucketizer(4).bucketize(view.getRecord()).forEach((bucket, part) -> out.text(path + "/" + bucket,
            part));
      } else {
        out.binary(path, gzip(SERIALIZER.serialize(view.getRecord())));
      }
    }
    assignment(out, root + "/ASSIGNMENT_METADATA/BASELINE", state.getBaseline(), 7);
    assignment(out, root + "/ASSIGNMENT_METADATA/BEST_POSSIBLE", state.getBestPossible(), 9);
    return out;
  }

  /** As ZkBucketDataAccessor writes an assignment: version, metadata and gzip-compressed buckets. */
  private static void assignment(Writer out, String base, Map<String, Map<String, Map<String, String>>> layout,
      int version) throws IOException {
    ZNRecord combined = new ZNRecord("assignment");
    Layouts.toAssignments(layout).forEach((resource, assignment) ->
        combined.setSimpleField(resource, new String(SERIALIZER.serialize(assignment.getRecord()), StandardCharsets.UTF_8)));
    byte[] data = gzip(SERIALIZER.serialize(combined));
    int bucketSize = data.length / 2 + 1;
    out.binary(base + "/LAST_SUCCESSFUL_WRITE", String.valueOf(version).getBytes(StandardCharsets.UTF_8));
    out.binary(base + "/" + version + "/METADATA", ("{\"BUCKET_SIZE\":\"" + bucketSize + "\",\"DATA_SIZE\":\""
        + data.length + "\"}").getBytes(StandardCharsets.UTF_8));
    out.binary(base + "/" + version + "/0", Arrays.copyOfRange(data, 0, bucketSize));
    out.binary(base + "/" + version + "/1", Arrays.copyOfRange(data, bucketSize, data.length));
  }

  @Test
  public void testImportMatchesSource() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_ZK_DUMP", 9, 2, 12, true));
    Path dir = Files.createTempDirectory("helix-sim-zkdump");
    dump(source).write(dir.resolve("znodes.jsonl"));

    Assert.assertTrue(ZkDumpImporter.looksLikeDump(dir));
    ClusterState imported = FolderSource.open(dir);
    Assert.assertEquals(imported.getClusterName(), "TEST_ZK_DUMP");
    Assert.assertEquals(imported.getManifest().source, "zk-dump");
    Assert.assertEquals(imported.getBaseline(), source.getBaseline());
    Assert.assertEquals(imported.getBestPossible(), source.getBestPossible());
    Assert.assertEquals(imported.getIdealStates(), source.getIdealStates());
    Assert.assertEquals(imported.getInstanceConfigs().keySet(), source.getInstanceConfigs().keySet());
    // Current states of the live sessions only: node_0's stale session (db0_0 in ERROR) is skipped.
    Assert.assertEquals(imported.getServedLayout(), source.getServedLayout());
    Assert.assertEquals(imported.getExternalViews().get("db0").getPartitionSet().size(), 12, "buckets merged");
    Assert.assertEquals(imported.getExternalViews().get("db1").getPartitionSet().size(), 12, "gzip decoded");
    Manifest manifest = imported.getManifest();
    Assert.assertFalse(manifest.fidelity.contains(Manifest.CURRENT_STATES_FROM_EXTERNAL_VIEW), manifest.fidelity.toString());
    Assert.assertFalse(manifest.fidelity.contains(Manifest.UNREADABLE_ZNODES), manifest.notes.toString());
    // Without dump.json, nothing says the dump covers the maintenance signal.
    Assert.assertTrue(manifest.fidelity.contains(Manifest.MAINTENANCE_UNKNOWN));
    Assert.assertTrue(String.join(" | ", manifest.notes).contains("Skipped 1 current state"), manifest.notes.toString());
    // The live session survives a round trip through a cluster folder.
    Path folder = Files.createTempDirectory("helix-sim-zkdump-folder");
    org.apache.helix.sim.cluster.ClusterFolder.write(imported, folder);
    Assert.assertEquals(FolderSource.open(folder).getServedLayout(), source.getServedLayout());
    Assert.assertEquals(imported.getLiveInstances().get("node_0").getSessionId(),
        imported.getCurrentStates().get("node_0").values().iterator().next().getSessionId());
  }

  @Test
  public void testMetadataCoverageMaintenanceAndMessages() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_ZK_DUMP_MM", 9, 2, 12, true));
    String root = "/" + source.getClusterName();
    Path dir = Files.createTempDirectory("helix-sim-zkdump");
    Writer out = dump(source);
    out.text(root + "/INSTANCES/node_0/MESSAGES/msg-1", new ZNRecord("msg-1"));
    out.text(root + "/INSTANCES/node_1/MESSAGES/msg-2", new ZNRecord("msg-2"));
    out.write(dir.resolve("a.jsonl"));
    Files.write(dir.resolve(ZkDumpImporter.META), ("{\"cluster\": \"TEST_ZK_DUMP_MM\", \"capturedAt\": "
        + "\"2026-09-22T07:25:34Z\", \"covers\": [\"" + root + "/CONTROLLER\", \"" + root + "/INSTANCES\"]}")
        .getBytes(StandardCharsets.UTF_8));

    ClusterState imported = ZkDumpImporter.importDump(dir, null, null);
    Manifest manifest = imported.getManifest();
    Assert.assertEquals(manifest.capturedAt, "2026-09-22T07:25:34Z");
    Assert.assertFalse(manifest.fidelity.contains(Manifest.CAPTURED_AT_UNKNOWN), manifest.fidelity.toString());
    Assert.assertNull(imported.get(StateOps.MAINTENANCE_PATH));
    Assert.assertFalse(manifest.fidelity.contains(Manifest.MAINTENANCE_UNKNOWN), manifest.fidelity.toString());
    Assert.assertTrue(manifest.fidelity.contains(Manifest.PENDING_MESSAGES), manifest.fidelity.toString());
    Assert.assertTrue(String.join(" | ", manifest.notes).contains("2 message(s) were pending"), manifest.notes.toString());

    ZNRecord signal = new ZNRecord("maintenance");
    signal.setSimpleField("REASON", "host upgrade");
    new Writer() {
      {
        text(root + "/CONTROLLER/MAINTENANCE", signal);
        write(dir.resolve("b.jsonl"));
      }
    };
    imported = ZkDumpImporter.importDump(dir, null, null);
    Assert.assertEquals(imported.get(StateOps.MAINTENANCE_PATH).getSimpleField("REASON"), "host upgrade");
  }

  @Test
  public void testUnreadableZnodesAreFlaggedAndBadDumpsRejected() throws Exception {
    ClusterState source = SpecSource.build(TestClusters.spec("TEST_ZK_DUMP_BAD", 6, 1, 6, false));
    String root = "/" + source.getClusterName();
    Path dir = Files.createTempDirectory("helix-sim-zkdump");
    Writer out = dump(source);
    out.binary(root + "/CONFIGS/RESOURCE/broken", gzip("not json".getBytes(StandardCharsets.UTF_8)));
    out.write(dir.resolve("znodes.jsonl"));
    Manifest manifest = ZkDumpImporter.importDump(dir, null, null).getManifest();
    Assert.assertTrue(manifest.fidelity.contains(Manifest.UNREADABLE_ZNODES), manifest.fidelity.toString());
    // No dump.json and no --captured-at: the run starts now, which the copy says.
    Assert.assertTrue(manifest.fidelity.contains(Manifest.CAPTURED_AT_UNKNOWN), manifest.fidelity.toString());
    Assert.assertFalse(ZkDumpImporter.importDump(dir, null, 1_700_000_000_000L).getManifest().fidelity
        .contains(Manifest.CAPTURED_AT_UNKNOWN));
    Assert.assertTrue(String.join(" | ", manifest.notes).contains(root + "/CONFIGS/RESOURCE/broken"));

    out.text(root + "/CONFIGS/RESOURCE/broken", new ZNRecord("broken"));
    out.write(dir.resolve("znodes.jsonl"));
    try {
      ZkDumpImporter.importDump(dir, null, null);
      Assert.fail("a path given twice was accepted");
    } catch (IOException expected) {
      Assert.assertTrue(expected.getMessage().contains("more than once"), expected.getMessage());
    }

    Path empty = Files.createTempDirectory("helix-sim-zkdump");
    new Writer() {
      {
        text("/OTHER/IDEALSTATES/x", new ZNRecord("x"));
        write(empty.resolve("znodes.jsonl"));
      }
    };
    try {
      ZkDumpImporter.importDump(empty, null, null);
      Assert.fail("a dump without a cluster config was accepted");
    } catch (IOException expected) {
      Assert.assertTrue(expected.getMessage().contains("no cluster config"), expected.getMessage());
    }
  }
}
