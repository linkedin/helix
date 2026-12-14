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

import java.util.Collections;
import java.util.Map;

import org.apache.helix.model.CurrentState;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.sim.TestClusters;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestClusterNormalizer {

  /** n0 and n1 hold db_0 in the external view; only n0 has (an empty) current state. */
  private static ClusterState withView(String name) throws Exception {
    ClusterState state = TestClusters.tiny(name);
    ExternalView view = new ExternalView("db");
    view.setState("db_0", "n0", "MASTER");
    view.setState("db_0", "n1", "SLAVE");
    state.put(ClusterState.externalViewPath("db"), view.getRecord());
    return state;
  }

  @Test
  public void testLiveInstancesWithoutCurrentStatesGetThemFromTheExternalView() throws Exception {
    ClusterState state = withView("TEST_NORM_CS");
    // n0 has a current state of another resource; n1 has none.
    CurrentState other = new CurrentState("semi");
    other.setState("semi_0", "ONLINE");
    state.putCurrentState("n0", other);

    ClusterNormalizer.normalize(state, true);

    Map<String, Map<String, Map<String, String>>> served = state.getServedLayout();
    Assert.assertEquals(served.get("db").get("db_0"), Collections.singletonMap("n1", "SLAVE"),
        "n1 gets its replica from the external view; n0 keeps its own current states");
    Assert.assertEquals(served.get("semi").get("semi_0"), Collections.singletonMap("n0", "ONLINE"));
    Assert.assertTrue(state.getManifest().fidelity.contains(Manifest.CURRENT_STATES_FROM_EXTERNAL_VIEW));
    Assert.assertTrue(state.getManifest().notes.stream().anyMatch(n -> n.contains("n1")),
        state.getManifest().notes.toString());
  }

  @Test
  public void testBucketizedRecordsWithoutBucketsAreFlagged() throws Exception {
    ClusterState state = withView("TEST_NORM_BUCKETS");
    ZNRecord parent = new ZNRecord("db");
    parent.setSimpleField("BUCKET_SIZE", "10");
    state.put(ClusterState.externalViewPath("db"), parent);
    ZNRecord merged = state.get(ClusterState.idealStatePath("db"));
    merged.setSimpleField("BUCKET_SIZE", "10");

    ClusterNormalizer.normalize(state, true);

    Assert.assertTrue(state.getManifest().fidelity.contains(Manifest.UNMERGED_BUCKETS));
    Assert.assertTrue(state.getManifest().notes.stream().anyMatch(n -> n.contains("EXTERNALVIEW/db")
        && !n.contains("IDEALSTATES")), state.getManifest().notes.toString());
    // Helix accessors look for bucket znodes while BUCKET_SIZE is set: it is dropped everywhere.
    Assert.assertNull(state.get(ClusterState.idealStatePath("db")).getSimpleField("BUCKET_SIZE"));
    Assert.assertEquals(state.getIdealStates().get("db").getPartitionSet().size(), 3);
  }

  @Test
  public void testDisabledResourcesAreNoted() throws Exception {
    ClusterState state = TestClusters.tiny("TEST_NORM_DISABLED");
    IdealState semi = state.getIdealStates().get("semi");
    semi.enable(false);
    state.put(ClusterState.idealStatePath("semi"), semi.getRecord());

    ClusterNormalizer.normalize(state, true);

    Assert.assertTrue(state.getManifest().notes.stream().anyMatch(n -> n.startsWith("1 resource(s) disabled")
        && n.endsWith(": semi")), state.getManifest().notes.toString());
  }
}
