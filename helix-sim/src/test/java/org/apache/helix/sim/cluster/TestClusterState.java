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

import org.apache.helix.model.ParticipantHistory;
import org.apache.helix.sim.TestClusters;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestClusterState {
  @Test
  public void testCopiesShareNoListsOrMaps() throws Exception {
    ClusterState base = TestClusters.tiny("TEST_COPY");
    ParticipantHistory history = new ParticipantHistory("n0");
    history.reportOnline("session0", "test");
    base.putHistory("n0", history);
    int sessions = base.getHistory("n0").getRecord().getListField("HISTORY").size();
    ClusterState copy = base.copy();
    // As a variant's kill and revive do: ParticipantHistory changes its lists in place.
    ParticipantHistory copied = copy.getHistory("n0");
    copied.reportOffline();
    copied.reportOnline("session1", "test");
    copy.putHistory("n0", copied);
    Assert.assertEquals(base.getHistory("n0").getRecord().getListField("HISTORY").size(), sessions);
    Assert.assertNull(base.getHistory("n0").getRecord().getListField("OFFLINE"));
    // Any list or map field changed in place in the copy leaves the base alone.
    base.get(ClusterState.idealStatePath("db")).setMapField("db_0", new java.util.TreeMap<>());
    ClusterState second = base.copy();
    second.get(ClusterState.idealStatePath("db")).getListField("db_0").add("n0");
    second.get(ClusterState.idealStatePath("db")).getMapField("db_0").put("n0", "MASTER");
    Assert.assertTrue(base.get(ClusterState.idealStatePath("db")).getListField("db_0").isEmpty());
    Assert.assertTrue(base.get(ClusterState.idealStatePath("db")).getMapField("db_0").isEmpty());
  }
}
