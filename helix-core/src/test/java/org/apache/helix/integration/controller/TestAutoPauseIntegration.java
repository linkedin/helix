package org.apache.helix.integration.controller;

/*
 * Licensed to the Apache Software Foundation (ASF) one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.HashMap;
import java.util.Map;

import org.apache.helix.ConfigAccessor;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.TestHelper;
import org.apache.helix.common.ZkTestBase;
import org.apache.helix.integration.manager.ClusterControllerManager;
import org.apache.helix.integration.manager.MockParticipantManager;
import org.apache.helix.manager.zk.ZKHelixDataAccessor;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.PauseSignal;
import org.apache.helix.tools.ClusterVerifiers.BestPossibleExternalViewVerifier;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestAutoPauseIntegration extends ZkTestBase {
  private static final int NODES = 10;

  private static Map<String, String> map(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put(kv[i], kv[i + 1]);
    }
    return m;
  }

  private void run(String mode, boolean expectPause) throws Exception {
    String cluster = TestHelper.getTestClassName() + "_" + mode;
    _gSetupTool.addCluster(cluster, true);
    _gSetupTool.addResourceToCluster(cluster, "db", 10, "MasterSlave");
    MockParticipantManager[] participants = new MockParticipantManager[NODES];
    for (int i = 0; i < NODES; i++) {
      _gSetupTool.addInstanceToCluster(cluster, "localhost_" + (12000 + i));
    }
    _gSetupTool.rebalanceStorageCluster(cluster, "db", 3);
    for (int i = 0; i < NODES; i++) {
      participants[i] = new MockParticipantManager(ZK_ADDR, cluster, "localhost_" + (12000 + i));
      participants[i].syncStart();
    }
    ClusterControllerManager controller =
        new ClusterControllerManager(ZK_ADDR, cluster, "controller_0");
    controller.syncStart();
    BestPossibleExternalViewVerifier verifier =
        new BestPossibleExternalViewVerifier.Builder(cluster).setZkAddr(ZK_ADDR).build();
    try {
      Assert.assertTrue(verifier.verifyByPolling());

      ConfigAccessor configAccessor = new ConfigAccessor(_gZkClient);
      ClusterConfig config = configAccessor.getClusterConfig(cluster);
      config.setAutoPauseMode(mode);
      config.setAutoPauseTrigger("DOWN_INSTANCES",
          map("mode", mode, "percent", "30", "durationMs", "0"));
      config.setAutoPauseRule("mass_loss",
          map("mode", mode, "operator", "ANY", "triggers", "DOWN_INSTANCES"));
      configAccessor.setClusterConfig(cluster, config);

      for (int i = 0; i < 4; i++) {
        participants[i].syncStop();
      }

      HelixDataAccessor accessor =
          new ZKHelixDataAccessor(cluster, new ZkBaseDataAccessor<>(_gZkClient));
      if (expectPause) {
        Assert.assertTrue(TestHelper.verify(
            () -> accessor.getProperty(accessor.keyBuilder().pause()) != null, 30000));
        PauseSignal signal = accessor.getProperty(accessor.keyBuilder().pause());
        Assert.assertTrue(signal.isAutoTriggered());
        Assert.assertFalse(signal.isClusterPause());
        Assert.assertTrue(signal.getReason().startsWith("AUTO_PAUSE"));
      } else {
        Thread.sleep(10000);
        Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));
      }
    } finally {
      verifier.close();
      controller.syncStop();
      for (MockParticipantManager p : participants) {
        if (p.isConnected()) {
          p.syncStop();
        }
      }
      deleteCluster(cluster);
    }
  }

  @Test
  public void testEnforcePausesOnMassLoss() throws Exception {
    run("ENFORCE", true);
  }

  @Test
  public void testLogOnlyDoesNotPause() throws Exception {
    run("LOG_ONLY", false);
  }
}
