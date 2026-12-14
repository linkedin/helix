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

import java.lang.management.ManagementFactory;
import java.util.HashMap;
import java.util.Map;
import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.apache.helix.ConfigAccessor;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.TestHelper;
import org.apache.helix.ZkTestHelper;
import org.apache.helix.common.ZkTestBase;
import org.apache.helix.controller.autopause.AutoPauseAction;
import org.apache.helix.controller.autopause.PauseAction;
import org.apache.helix.integration.manager.ClusterControllerManager;
import org.apache.helix.integration.manager.MockParticipantManager;
import org.apache.helix.manager.zk.ZKHelixDataAccessor;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.AutoPauseState;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.PauseSignal;
import org.apache.helix.tools.ClusterVerifiers.BestPossibleExternalViewVerifier;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import static org.mockito.Mockito.*;

public class TestAutoPauseIntegration extends ZkTestBase {
  private static final long SETTLE_MS = 8000L;
  private static final String SETTLE_PROPERTY = "helix.autopause.sessionSettleMs";
  private String _previousSettle;

  @BeforeClass
  public void shortenSettle() {
    _previousSettle = System.getProperty(SETTLE_PROPERTY);
    System.setProperty(SETTLE_PROPERTY, String.valueOf(SETTLE_MS));
  }

  @AfterClass(alwaysRun = true)
  public void restoreSettle() {
    if (_previousSettle == null) {
      System.clearProperty(SETTLE_PROPERTY);
    } else {
      System.setProperty(SETTLE_PROPERTY, _previousSettle);
    }
  }

  private static final int NODES = 10;

  private static Map<String, String> map(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put(kv[i], kv[i + 1]);
    }
    return m;
  }

  private static long counter(String cluster, String attribute) throws Exception {
    ObjectName name = new ObjectName("ClusterStatus:cluster=" + cluster);
    MBeanServer server = ManagementFactory.getPlatformMBeanServer();
    return server.isRegistered(name) ? (Long) server.getAttribute(name, attribute) : 0L;
  }

  private void run(String mode, boolean expectPause) throws Exception {
    run(mode, expectPause, "DOWN_INSTANCES");
  }

  // The trigger's name may differ from its type, which selects the implementation
  private void run(String mode, boolean expectPause, String triggerName) throws Exception {
    String cluster = TestHelper.getTestClassName() + "_" + mode + "_" + triggerName;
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
      Map<String, String> trigger = map("mode", mode, "percent", "30", "durationMs", "0");
      if (!"DOWN_INSTANCES".equals(triggerName)) {
        trigger.put("type", "DOWN_INSTANCES");
      }
      config.setAutoPauseTrigger(triggerName, trigger);
      config.setAutoPauseRule("mass_loss",
          map("mode", mode, "operator", "ANY", "triggers", triggerName));
      configAccessor.setClusterConfig(cluster, config);

      long failuresBefore = counter(cluster, "RebalanceFailureCounter");
      for (int i = 0; i < 4; i++) {
        participants[i].syncStop();
      }

      HelixDataAccessor accessor =
          new ZKHelixDataAccessor(cluster, new ZkBaseDataAccessor<>(_gZkClient));
      if (expectPause) {
        Assert.assertTrue(TestHelper.verify(
            () -> accessor.getProperty(accessor.keyBuilder().pause()) != null, 90000));
        PauseSignal signal = accessor.getProperty(accessor.keyBuilder().pause());
        Assert.assertTrue(signal.isAutoTriggered());
        Assert.assertFalse(signal.isClusterPause());
        Assert.assertTrue(signal.getReason().startsWith("AUTO_PAUSE"));
        AutoPauseState state = accessor.getProperty(accessor.keyBuilder().autoPauseState());
        Assert.assertNotNull(state);
        Assert.assertTrue(state.getLatchedRules().containsKey("mass_loss"));
        Assert.assertTrue(TestHelper.verify(() -> counter(cluster, "AutoPaused") == 1, 10000));
        // Resuming during the same outage must not re-pause: the fired rule is latched
        _gSetupTool.getClusterManagementTool().enableCluster(cluster, true);
        Assert.assertTrue(TestHelper.verify(
            () -> accessor.getProperty(accessor.keyBuilder().pause()) == null, 10000));
        // Losing one more instance forces a new evaluation. The cluster must rebalance around it
        // and the latched rule must not pause the cluster again.
        participants[4].syncStop();
        Assert.assertTrue(verifier.verifyByPolling());
        Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));
        Assert.assertEquals(counter(cluster, "RebalanceFailureCounter"), failuresBefore);
      } else {
        // Detection ran and the rule fired, but LOG_ONLY must not pause
        Assert.assertTrue(TestHelper.verify(
            () -> counter(cluster, "AutoPauseWouldFireCounter") > 0, 120000));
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
  public void testNamedTriggerResolvesImplementationByType() throws Exception {
    run("ENFORCE", true, "my_down");
  }

  @Test
  public void testLogOnlyDoesNotPause() throws Exception {
    run("LOG_ONLY", false);
  }

  @Test
  public void testAtomicPauseDoesNotOverwriteExistingPauseOrPartiallyCommit() {
    String cluster = TestHelper.getTestClassName() + "_atomic";
    _gSetupTool.addCluster(cluster, true);
    HelixDataAccessor accessor =
        new ZKHelixDataAccessor(cluster, new ZkBaseDataAccessor<>(_gZkClient));
    ZkBaseDataAccessor<org.apache.helix.zookeeper.datamodel.ZNRecord> base =
        new ZkBaseDataAccessor<>(_gZkClient);
    String pausePath = accessor.keyBuilder().pause().getPath();
    String statePath = accessor.keyBuilder().autoPauseState().getPath();
    try {
      AutoPauseState initial = new AutoPauseState();
      initial.setLatchedRules(new HashMap<>(java.util.Collections.singletonMap("prior", 0L)));
      Assert.assertTrue(accessor.setProperty(accessor.keyBuilder().autoPauseState(), initial));

      PauseSignal operatorPause = new PauseSignal();
      Assert.assertTrue(accessor.createPause(operatorPause));
      Assert.assertFalse(base.createAndUpdate(pausePath, new PauseSignal().getRecord(), statePath,
          record -> new AutoPauseState().getRecord()));
      AutoPauseState state = accessor.getProperty(accessor.keyBuilder().autoPauseState());
      Assert.assertTrue(state.getLatchedRules().containsKey("prior"));

      Assert.assertTrue(accessor.removeProperty(accessor.keyBuilder().pause()));
      HelixManager manager = mock(HelixManager.class);
      when(manager.getHelixDataAccessor()).thenReturn(accessor);
      when(manager.getClusterName()).thenReturn(cluster);
      when(manager.getInstanceName()).thenReturn("controller");

      // Without a leader node nothing is written
      Assert.assertEquals(new PauseAction().engage(manager, "no leader",
          java.util.Collections.singleton("fresh")), AutoPauseAction.Result.FAILED);
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));

      LiveInstance leader = new LiveInstance("controller");
      leader.setSessionId("session");
      Assert.assertTrue(accessor.createControllerLeader(leader));
      String leaderPath = accessor.keyBuilder().controllerLeader().getPath();
      int leaderVersion = _gZkClient.getStat(leaderPath).getVersion();

      // An already latched rule means the decision is stale
      Assert.assertEquals(new PauseAction().engage(manager, "stale decision",
          java.util.Collections.singleton("prior")), AutoPauseAction.Result.STALE);
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));

      // A leader node that changed since it was read fails the whole transaction
      Assert.assertFalse(base.createAndUpdate(pausePath, new PauseSignal().getRecord(), statePath,
          record -> new AutoPauseState().getRecord(), leaderPath, leaderVersion + 1));
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));
      Assert.assertTrue(((AutoPauseState) accessor.getProperty(
          accessor.keyBuilder().autoPauseState())).getLatchedRules().containsKey("prior"));

      Assert.assertFalse(base.createAndUpdate(pausePath, new PauseSignal().getRecord(),
          statePath + "/missing/state", record -> new AutoPauseState().getRecord()));
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));

      // A pause that is not this call's own write stays ALREADY_PAUSED
      Assert.assertTrue(accessor.createPause(new PauseSignal()));
      Assert.assertEquals(new PauseAction().engage(manager, "operator pause present",
          java.util.Collections.singleton("fresh")), AutoPauseAction.Result.ALREADY_PAUSED);
      Assert.assertTrue(accessor.removeProperty(accessor.keyBuilder().pause()));

      // A decision made on a session that does not own the LEADER node must not write
      String ownSession = Long.toHexString(_gZkClient.getSessionId());
      Assert.assertEquals(new PauseAction().engage(manager, "deposed leader",
          java.util.Collections.singleton("fresh"), "1234"), AutoPauseAction.Result.FAILED);
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));
      // The transaction itself is also bound to the session, not retried on another one
      Assert.assertFalse(base.createAndUpdate(pausePath, new PauseSignal().getRecord(), statePath,
          record -> new AutoPauseState().getRecord(), leaderPath, leaderVersion, "1234"));
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));

      // With the leader node unchanged, the pause and the new latch are written together
      Assert.assertEquals(new PauseAction().engage(manager, "fresh decision",
          java.util.Collections.singleton("fresh"), ownSession), AutoPauseAction.Result.APPLIED);
      Assert.assertTrue(((PauseSignal) accessor.getProperty(accessor.keyBuilder().pause()))
          .isAutoTriggered());
      Map<String, Long> latched = ((AutoPauseState) accessor.getProperty(
          accessor.keyBuilder().autoPauseState())).getLatchedRules();
      Assert.assertTrue(latched.containsKey("prior") && latched.containsKey("fresh"));
    } finally {
      deleteCluster(cluster);
    }
  }

  @Test
  public void testEmptyStateZnodeIsOverwrittenNotRecreated() {
    String cluster = TestHelper.getTestClassName() + "_emptyState";
    _gSetupTool.addCluster(cluster, true);
    HelixDataAccessor accessor =
        new ZKHelixDataAccessor(cluster, new ZkBaseDataAccessor<>(_gZkClient));
    ZkBaseDataAccessor<org.apache.helix.zookeeper.datamodel.ZNRecord> base =
        new ZkBaseDataAccessor<>(_gZkClient);
    String pausePath = accessor.keyBuilder().pause().getPath();
    String statePath = accessor.keyBuilder().autoPauseState().getPath();
    try {
      // An existing znode whose data cannot be parsed reads as null
      _gZkClient.createPersistent(statePath, null);
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().autoPauseState()));

      AutoPauseState fresh = new AutoPauseState();
      fresh.setLatchedRules(new HashMap<>(java.util.Collections.singletonMap("fresh", 0L)));
      Assert.assertTrue(base.createAndUpdate(pausePath, new PauseSignal().getRecord(), statePath,
          record -> fresh.getRecord()));
      Assert.assertNotNull(accessor.getProperty(accessor.keyBuilder().pause()));
      Assert.assertTrue(((AutoPauseState) accessor.getProperty(
          accessor.keyBuilder().autoPauseState())).getLatchedRules().containsKey("fresh"));

      // The stage's state write recovers from an unreadable znode the same way
      _gZkClient.delete(statePath);
      _gZkClient.createPersistent(statePath, null);
      HelixManager manager = mock(HelixManager.class);
      when(manager.getHelixDataAccessor()).thenReturn(accessor);
      LiveInstance leader = new LiveInstance("controller");
      Assert.assertTrue(accessor.createControllerLeader(leader));
      String session = Long.toHexString(_gZkClient.getSessionId());
      String leaderPath = accessor.keyBuilder().controllerLeader().getPath();
      org.apache.zookeeper.data.Stat leaderStat = _gZkClient.getStat(leaderPath);
      org.apache.helix.controller.stages.AutoPauseDetectionStage stage =
          new org.apache.helix.controller.stages.AutoPauseDetectionStage();
      Assert.assertFalse(stage.writeState(manager, null, new HashMap<>(), new HashMap<>(), 1000L,
          "1234", leaderStat));
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().autoPauseState()));
      Assert.assertTrue(stage.writeState(manager, null, new HashMap<>(), new HashMap<>(), 1000L,
          session, leaderStat));
      AutoPauseState saved = accessor.getProperty(accessor.keyBuilder().autoPauseState());
      Assert.assertEquals(saved.getLastEvaluatedMs(), 1000L);

      Assert.assertFalse(base.setWithSession(statePath, fresh.getRecord(),
          saved.getRecord().getVersion(), leaderPath, _gZkClient.getStat(leaderPath).getVersion(),
          "1234"));
      Assert.assertEquals(((AutoPauseState) accessor.getProperty(
          accessor.keyBuilder().autoPauseState())).getLastEvaluatedMs(), 1000L);
      Assert.assertTrue(accessor.removeProperty(accessor.keyBuilder().autoPauseState()));
      Assert.assertTrue(stage.writeState(manager, null, new HashMap<>(), new HashMap<>(), 1500L,
          session, leaderStat));
      saved = accessor.getProperty(accessor.keyBuilder().autoPauseState());
      Assert.assertTrue(accessor.removeProperty(accessor.keyBuilder().controllerLeader()));
      Assert.assertFalse(stage.writeState(manager, saved, new HashMap<>(), new HashMap<>(), 2000L,
          session, leaderStat));
      Assert.assertEquals(((AutoPauseState) accessor.getProperty(
          accessor.keyBuilder().autoPauseState())).getLastEvaluatedMs(), 1500L);
    } finally {
      deleteCluster(cluster);
    }
  }

  // Detection is skipped for the session settle period after the controller's session changes, then runs
  @Test
  public void testDetectionSkippedAfterControllerSessionChange() throws Exception {
    String cluster = TestHelper.getTestClassName() + "_sessionGuard";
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
      config.setAutoPauseMode("ENFORCE");
      config.setAutoPauseTrigger("DOWN_INSTANCES",
          map("mode", "ENFORCE", "percent", "30", "durationMs", "0"));
      config.setAutoPauseRule("mass_loss",
          map("mode", "ENFORCE", "operator", "ANY", "triggers", "DOWN_INSTANCES"));
      configAccessor.setClusterConfig(cluster, config);
      // Wait out the settle period that follows the controller's first session, so that every
      // later skip is caused by the session change below
      Thread.sleep(SETTLE_MS + 3000);
      long skippedBefore = counter(cluster, "AutoPauseSkippedUnhealthyCounter");
      ZkTestHelper.expireSession(controller.getZkClient());
      for (int i = 0; i < 4; i++) {
        participants[i].syncStop();
      }

      HelixDataAccessor accessor =
          new ZKHelixDataAccessor(cluster, new ZkBaseDataAccessor<>(_gZkClient));
      // Detection is skipped while the session settles
      Assert.assertTrue(TestHelper.verify(
          () -> counter(cluster, "AutoPauseSkippedUnhealthyCounter") > skippedBefore, 30000));
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));

      // The scheduled run after the settle period pauses the cluster
      Assert.assertTrue(TestHelper.verify(
          () -> accessor.getProperty(accessor.keyBuilder().pause()) != null, 90000));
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

  // Auto maintenance is the early response; auto pause escalates from it.
  @Test
  public void testPauseEscalatesFromAutoMaintenance() throws Exception {
    String cluster = TestHelper.getTestClassName() + "_escalation";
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
      config.setMaxOfflineInstancesAllowed(1);
      config.setAutoPauseMode("ENFORCE");
      config.setAutoPauseTrigger("DOWN_INSTANCES",
          map("mode", "ENFORCE", "percent", "30", "durationMs", "3000"));
      config.setAutoPauseRule("mass_loss",
          map("mode", "ENFORCE", "operator", "ANY", "triggers", "DOWN_INSTANCES"));
      configAccessor.setClusterConfig(cluster, config);

      HelixDataAccessor accessor =
          new ZKHelixDataAccessor(cluster, new ZkBaseDataAccessor<>(_gZkClient));

      // 2 of 10 down: above the maintenance limit, below the pause threshold
      participants[0].syncStop();
      participants[1].syncStop();
      Assert.assertTrue(TestHelper.verify(
          () -> accessor.getProperty(accessor.keyBuilder().maintenance()) != null, 30000));
      Assert.assertNull(accessor.getProperty(accessor.keyBuilder().pause()));

      // 4 of 10 down, held past durationMs: pause fires while maintenance is still entered
      participants[2].syncStop();
      participants[3].syncStop();
      Assert.assertTrue(TestHelper.verify(
          () -> accessor.getProperty(accessor.keyBuilder().pause()) != null, 90000));
      Assert.assertTrue(
          ((PauseSignal) accessor.getProperty(accessor.keyBuilder().pause())).isAutoTriggered());
      Assert.assertNotNull(accessor.getProperty(accessor.keyBuilder().maintenance()));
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
}
