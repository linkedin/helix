package org.apache.helix.sim.cluster;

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

import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.helix.sim.TestClusters;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestClusterFolder {

  @Test
  public void testRoundTrip() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_FOLDER");
    state.getManifest().source = "spec";
    java.util.Map<String, java.util.Map<String, java.util.Map<String, String>>> layout = new java.util.TreeMap<>();
    TestClusters.place(layout, "db", "db_0", "n0", "MASTER");
    TestClusters.place(layout, "db", "db_0", "n1", "SLAVE");
    state.replaceCurrentStates(layout);
    state.setBaseline(layout);
    state.setBestPossible(layout);
    Path dir = Files.createTempDirectory("helix-sim-folder");
    ClusterFolder.write(state, dir);
    ClusterState read = ClusterFolder.read(dir);
    Assert.assertEquals(read.getClusterName(), "TEST_FOLDER");
    Assert.assertEquals(read.getZnodes(), state.getZnodes());
    Assert.assertEquals(read.getBaseline(), state.getBaseline());
    Assert.assertEquals(read.getBestPossible(), state.getBestPossible());
    Assert.assertEquals(ClusterFolder.contentHash(read), ClusterFolder.contentHash(state));
    Assert.assertEquals(read.getManifest().source, "spec");
    Assert.assertEquals(read.getServedLayout(), state.getServedLayout());
  }

  @Test
  public void testRefusesToOverwriteOtherFolders() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-other");
    Files.write(dir.resolve("important.txt"), "keep".getBytes());
    try {
      ClusterFolder.write(TestClusters.tiny("TEST_X"), dir);
      Assert.fail("Expected a refusal");
    } catch (java.io.IOException expected) {
      Assert.assertTrue(Files.exists(dir.resolve("important.txt")));
    }
  }

  @Test
  public void testRefusesForeignManifest() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-foreign");
    Files.write(dir.resolve("manifest.json"), "{\"name\": \"some web app\"}".getBytes());
    Files.write(dir.resolve("index.html"), "<html/>".getBytes());
    try {
      ClusterFolder.write(TestClusters.tiny("TEST_Y"), dir);
      Assert.fail("Expected a refusal");
    } catch (java.io.IOException expected) {
      Assert.assertTrue(Files.exists(dir.resolve("index.html")));
    }
  }

  @Test
  public void testRewriteKeepsUnrelatedFiles() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-rewrite");
    ClusterState state = TestClusters.tiny("TEST_Z");
    ClusterFolder.write(state, dir);
    Files.write(dir.resolve("notes.txt"), "mine".getBytes());
    ClusterFolder.write(state, dir);
    Assert.assertTrue(Files.exists(dir.resolve("notes.txt")));
    Assert.assertEquals(ClusterFolder.read(dir).getZnodes(), state.getZnodes());
  }

  @Test
  public void testFailedRewriteKeepsTheFolder() throws Exception {
    Path dir = Files.createTempDirectory("helix-sim-failed-rewrite");
    ClusterState state = TestClusters.tiny("TEST_W");
    ClusterFolder.write(state, dir);
    String hash = ClusterFolder.contentHash(ClusterFolder.read(dir));
    ClusterState broken = state.copy();
    // Written after the configs: fails part way.
    broken.put("ZZZ_NOT_A_CLUSTER_ENTRY/x", new org.apache.helix.zookeeper.datamodel.ZNRecord("x"));
    try {
      ClusterFolder.write(broken, dir);
      Assert.fail("Expected a failure");
    } catch (IllegalArgumentException expected) {
      // expected
    }
    Assert.assertEquals(ClusterFolder.contentHash(ClusterFolder.read(dir)), hash);
    assertNoWorkingFolders(dir);
  }

  @Test
  public void testWritesAndReadsThroughASymlink() throws Exception {
    Path real = Files.createTempDirectory("helix-sim-symlink-target");
    Path link = Files.createTempDirectory("helix-sim-symlink").resolve("cluster");
    Files.createSymbolicLink(link, real);
    ClusterState state = TestClusters.tiny("TEST_SYMLINK");
    ClusterFolder.write(state, link);
    String hash = ClusterFolder.contentHash(ClusterFolder.read(link));
    Assert.assertEquals(hash, ClusterFolder.contentHash(ClusterFolder.read(real)));
    Assert.assertEquals(hash, ClusterFolder.contentHash(state));
    ClusterFolder.write(state, link);
    Assert.assertEquals(ClusterFolder.contentHash(ClusterFolder.read(link)), hash);
    Assert.assertTrue(Files.isSymbolicLink(link), "the link stays a link");
  }

  @Test
  public void testFailedSwapMovesTheOldFilesBack() throws Exception {
    // The real path: the folder is written there (a temporary folder can sit behind a symlink).
    Path dir = Files.createTempDirectory("helix-sim-failed-swap").toRealPath();
    ClusterState state = TestClusters.tiny("TEST_SWAP");
    ClusterFolder.write(state, dir);
    String hash = ClusterFolder.contentHash(ClusterFolder.read(dir));
    java.util.List<Path[]> moves = new java.util.ArrayList<>();
    ClusterFolder.Mover real = ClusterFolder._mover;
    ClusterFolder._mover = (from, to) -> {
      moves.add(new Path[] {from, to});
      if (to.getParent().equals(dir) && from.getParent().getFileName().toString().startsWith(".helix-sim-writing-")) {
        throw new java.io.IOException("injected failure moving " + from.getFileName() + " in");
      }
      real.move(from, to);
    };
    try {
      ClusterFolder.write(state, dir);
      Assert.fail("Expected a failure");
    } catch (java.io.IOException expected) {
      Assert.assertTrue(expected.getMessage().startsWith("injected"), expected.getMessage());
    } finally {
      ClusterFolder._mover = real;
    }
    // The manifest leaves first, so a folder stopped half way is not read as a cluster folder, and every
    // rename stays inside the folder (its own file system).
    Assert.assertEquals(moves.get(0)[0].getFileName().toString(), ClusterFolder.MANIFEST);
    for (Path[] move : moves) {
      Assert.assertTrue(move[0].startsWith(dir) && move[1].startsWith(dir), move[0] + " -> " + move[1]);
    }
    Assert.assertEquals(ClusterFolder.contentHash(ClusterFolder.read(dir)), hash);
    assertNoWorkingFolders(dir);
  }

  @Test
  public void testFailedRestoreKeepsTheOldFiles() throws Exception {
    // The real path: the folder is written there (a temporary folder can sit behind a symlink).
    Path dir = Files.createTempDirectory("helix-sim-failed-restore").toRealPath();
    ClusterState state = TestClusters.tiny("TEST_RESTORE");
    ClusterFolder.write(state, dir);
    String hash = ClusterFolder.contentHash(ClusterFolder.read(dir));
    ClusterFolder.Mover real = ClusterFolder._mover;
    ClusterFolder._mover = (from, to) -> {
      if (to.getParent().equals(dir)) {
        throw new java.io.IOException("injected failure moving " + from.getFileName() + " to " + dir);
      }
      real.move(from, to);
    };
    try {
      ClusterFolder.write(state, dir);
      Assert.fail("Expected a failure");
    } catch (java.io.IOException expected) {
      Assert.assertTrue(expected.getMessage().contains(".helix-sim-old-"), expected.getMessage());
    } finally {
      ClusterFolder._mover = real;
    }
    Path kept;
    try (java.util.stream.Stream<Path> entries = Files.list(dir)) {
      kept = entries.filter(p -> p.getFileName().toString().startsWith(".helix-sim-old-")).findFirst().orElse(null);
    }
    Assert.assertNotNull(kept, "the earlier files are kept");
    Assert.assertEquals(ClusterFolder.contentHash(ClusterFolder.read(kept)), hash);
    // Without its manifest the folder is not a cluster folder, so nothing overwrites the kept files by mistake.
    Assert.assertFalse(ClusterFolder.isClusterFolder(dir));
  }

  private static void assertNoWorkingFolders(Path dir) throws java.io.IOException {
    try (java.util.stream.Stream<Path> entries = Files.list(dir);
        java.util.stream.Stream<Path> siblings = Files.list(dir.getParent())) {
      Assert.assertTrue(entries.noneMatch(p -> p.getFileName().toString().startsWith(".helix-sim-")),
          "working folders are removed");
      Assert.assertTrue(siblings.noneMatch(p -> p.getFileName().toString().startsWith("." + dir.getFileName())),
          "nothing is written next to the folder");
    }
  }

  @Test
  public void testRejectsUnsafeClusterNames() {
    for (String name : new String[]{"../escape", "a/b", "..", ".", "/abs", "a\\b", ""}) {
      try {
        new ClusterState(name);
        Assert.fail("Accepted " + name);
      } catch (IllegalArgumentException expected) {
        // expected
      }
    }
    Assert.assertEquals(new ClusterState("MY_CLUSTER-1").getClusterName(), "MY_CLUSTER-1");
  }

  @Test
  public void testPathEncoding() {
    String path = "CONFIGS/PARTICIPANT/host:1234/odd name%";
    Assert.assertEquals(ClusterFolder.decodePath(ClusterFolder.encodePath(path)), path);
    Assert.assertFalse(ClusterFolder.encodePath(path).contains(":"));
  }
}
