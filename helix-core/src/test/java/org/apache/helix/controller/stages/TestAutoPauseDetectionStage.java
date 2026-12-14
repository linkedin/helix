package org.apache.helix.controller.stages;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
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

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.controller.dataproviders.BaseControllerDataProvider;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.Message;
import org.apache.helix.controller.pipeline.StageException;
import org.apache.helix.task.TaskConstants;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.Mockito.*;

public class TestAutoPauseDetectionStage {
  @Test
  public void testOnlyEnabledResourcesWithIdealStateAreCounted() {
    IdealState enabled = new IdealState("enabled");
    IdealState disabled = new IdealState("disabled");
    disabled.enable(false);
    BaseControllerDataProvider cache = mock(BaseControllerDataProvider.class);
    Assert.assertTrue(AutoPauseDetectionStage.isCountedResource(enabled, cache));
    Assert.assertFalse(AutoPauseDetectionStage.isCountedResource(disabled, cache));
    Assert.assertFalse(AutoPauseDetectionStage.isCountedResource(null, cache));
  }

  @Test
  public void testPartitionCountingByRebalanceMode() {
    IdealState custom = new IdealState("custom");
    custom.setRebalanceMode(IdealState.RebalanceMode.CUSTOMIZED);
    custom.setPartitionState("p0", "host1", "MASTER");
    custom.getRecord().setMapField("p1", new java.util.HashMap<>());
    Assert.assertTrue(AutoPauseDetectionStage.isCountedPartition(custom, "p0"));
    Assert.assertFalse(AutoPauseDetectionStage.isCountedPartition(custom, "p1"));
    Assert.assertFalse(AutoPauseDetectionStage.isCountedPartition(custom, "missing"));

    IdealState semi = new IdealState("semi");
    semi.setRebalanceMode(IdealState.RebalanceMode.SEMI_AUTO);
    semi.setPreferenceList("p0", java.util.Arrays.asList("host1", "host2"));
    semi.setPreferenceList("p1", new java.util.ArrayList<>());
    Assert.assertTrue(AutoPauseDetectionStage.isCountedPartition(semi, "p0"));
    Assert.assertFalse(AutoPauseDetectionStage.isCountedPartition(semi, "p1"));

    // FULL_AUTO lists may legitimately be empty, so they are always counted
    IdealState full = new IdealState("full");
    full.setRebalanceMode(IdealState.RebalanceMode.FULL_AUTO);
    full.setPreferenceList("p0", new java.util.ArrayList<>());
    Assert.assertTrue(AutoPauseDetectionStage.isCountedPartition(full, "p0"));

    IdealState userDefined = new IdealState("userDefined");
    userDefined.setRebalanceMode(IdealState.RebalanceMode.USER_DEFINED);
    userDefined.setPreferenceList("p0", Collections.emptyList());
    Assert.assertTrue(AutoPauseDetectionStage.isCountedPartition(userDefined, "p0"));
  }

  @Test
  public void testTaggedFullAutoResourceNeedsMatchingAssignableInstance() {
    IdealState tagged = new IdealState("tagged");
    tagged.setRebalanceMode(IdealState.RebalanceMode.FULL_AUTO);
    tagged.setInstanceGroupTag("groupX");
    BaseControllerDataProvider cache = mock(BaseControllerDataProvider.class);
    when(cache.getAssignableInstancesWithTag("groupX")).thenReturn(Collections.emptySet());
    Assert.assertFalse(AutoPauseDetectionStage.isCountedResource(tagged, cache));
    // A configured instance still counts when it is offline.
    when(cache.getAssignableInstancesWithTag("groupX"))
        .thenReturn(Collections.singleton("host1"));
    when(cache.getEnabledLiveInstancesWithTag("groupX")).thenReturn(Collections.emptySet());
    Assert.assertTrue(AutoPauseDetectionStage.isCountedResource(tagged, cache));
  }

  @Test
  public void testSlowPipelineRunDoesNotResetLatchRecovery() {
    Assert.assertFalse(AutoPauseDetectionStage.isEvaluationGapExceeded(-1L, 1_000_000L));
    // A 25s pipeline run on a large cluster is not a gap
    Assert.assertFalse(AutoPauseDetectionStage.isEvaluationGapExceeded(1_000_000L, 1_025_000L));
    Assert.assertTrue(AutoPauseDetectionStage.isEvaluationGapExceeded(1_000_000L, 1_200_000L));
  }

  @Test
  public void testOffTracksEventSessionWithoutManagerCalls() throws Exception {
    for (String mode : new String[] {null, "OFF"}) {
      AutoPauseDetectionStage stage = new AutoPauseDetectionStage();
      ClusterEvent event = new ClusterEvent("autoPauseEnable", ClusterEventType.OnDemandRebalance);
      ClusterConfig config = new ClusterConfig("autoPauseEnable");
      config.setAutoPauseMode(mode);
      BaseControllerDataProvider cache = mock(BaseControllerDataProvider.class);
      when(cache.getClusterConfig()).thenReturn(config);
      HelixManager manager = mock(HelixManager.class);
      event.addAttribute(AttributeName.ControllerDataProvider.name(), cache);
      event.addAttribute(AttributeName.helixmanager.name(), manager);
      event.addAttribute(AttributeName.EVENT_SESSION.name(), Optional.of("session0"));

      stage.process(event);
      AutoPauseDetectionStage sameSessionStage = new AutoPauseDetectionStage();
      sameSessionStage.process(event);
      verifyNoInteractions(manager);

      when(manager.getSessionId()).thenReturn("session0");
      long now = System.currentTimeMillis();
      Assert.assertFalse(sameSessionStage.skipForRecentSessionChange(event, manager, now));
      when(manager.getSessionId()).thenReturn("session1");
      Assert.assertTrue(stage.skipForRecentSessionChange(event, manager, now + 1));
    }
  }

  @Test
  public void testOffWithMissingOrEmptyEventSession() throws Exception {
    AutoPauseDetectionStage stage = new AutoPauseDetectionStage();
    ClusterEvent event = new ClusterEvent("autoPauseEnable", ClusterEventType.OnDemandRebalance);
    BaseControllerDataProvider cache = mock(BaseControllerDataProvider.class);
    when(cache.getClusterConfig()).thenReturn(new ClusterConfig("autoPauseEnable"));
    HelixManager manager = mock(HelixManager.class);
    event.addAttribute(AttributeName.ControllerDataProvider.name(), cache);
    event.addAttribute(AttributeName.helixmanager.name(), manager);

    stage.process(event);
    event.addAttribute(AttributeName.EVENT_SESSION.name(), Optional.empty());
    stage.process(event);
    verifyNoInteractions(manager);

    when(manager.getSessionId()).thenReturn("session0");
    Assert.assertFalse(stage.skipForRecentSessionChange(event, manager, System.currentTimeMillis()));
  }

  @Test
  public void testSessionSkipBoundAndReset() {
    AutoPauseDetectionStage stage = new AutoPauseDetectionStage();
    ClusterEvent event = new ClusterEvent("autoPauseSessionGuard", ClusterEventType.OnDemandRebalance);
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn("session0");
    Assert.assertFalse(stage.skipForRecentSessionChange(event, manager, 1000));
    for (int i = 1; i < 6; i++) {
      when(manager.getSessionId()).thenReturn("session" + i);
      Assert.assertTrue(stage.skipForRecentSessionChange(event, manager, 1000 + i * 50_000));
    }
    when(manager.getSessionId()).thenReturn("session6");
    // The skip run began at 51s, so it reaches the 5 minute bound at 351s
    Assert.assertFalse(stage.skipForRecentSessionChange(event, manager, 351_000));
    Assert.assertFalse(stage.skipForRecentSessionChange(event, manager, 411_000));
    when(manager.getSessionId()).thenReturn("session7");
    Assert.assertTrue(stage.skipForRecentSessionChange(event, manager, 411_001));
  }

  @Test
  public void testFreshStageDoesNotSettleButLaterSessionChangeDoes() {
    AutoPauseDetectionStage stage = new AutoPauseDetectionStage();
    ClusterEvent event = new ClusterEvent("autoPauseTakeover", ClusterEventType.OnDemandRebalance);
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn("session0");
    Assert.assertFalse(stage.skipForRecentSessionChange(event, manager, 1000));
    when(manager.getSessionId()).thenReturn("session1");
    Assert.assertTrue(stage.skipForRecentSessionChange(event, manager, 2000));
  }

  private static ClusterEvent zkFailureEvent(String mode) {
    ClusterConfig clusterConfig = new ClusterConfig("c");
    clusterConfig.setAutoPauseMode(mode);
    BaseControllerDataProvider cache = mock(BaseControllerDataProvider.class);
    when(cache.getClusterConfig()).thenReturn(clusterConfig);
    when(cache.getLiveInstances())
        .thenReturn(Collections.singletonMap("i0", new LiveInstance("i0")));
    ZkBaseDataAccessor<?> base = mock(ZkBaseDataAccessor.class);
    when(base.get(anyString(), any(), anyInt())).thenThrow(new RuntimeException("zk down"));
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    when(accessor.keyBuilder()).thenReturn(new PropertyKey.Builder("c"));
    when(accessor.getBaseDataAccessor()).thenReturn((ZkBaseDataAccessor) base);
    HelixManager manager = mock(HelixManager.class);
    when(manager.isConnected()).thenReturn(true);
    when(manager.getSessionId()).thenReturn("session0");
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    ClusterEvent event = new ClusterEvent("c", ClusterEventType.OnDemandRebalance);
    event.addAttribute(AttributeName.ControllerDataProvider.name(), cache);
    event.addAttribute(AttributeName.helixmanager.name(), manager);
    return event;
  }

  @Test
  public void testLogOnlyDoesNotFailThePipelineOnZkErrors() throws Exception {
    new AutoPauseDetectionStage().process(zkFailureEvent("LOG_ONLY"));
  }

  @Test(expectedExceptions = StageException.class)
  public void testEnforceStillFailsClosedOnZkErrors() throws Exception {
    new AutoPauseDetectionStage().process(zkFailureEvent("ENFORCE"));
  }

  @Test
  public void testBrokenSkipStreakDoesNotShortenLaterSettle() {
    AutoPauseDetectionStage stage = new AutoPauseDetectionStage();
    ClusterEvent event = new ClusterEvent("autoPauseStreak", ClusterEventType.OnDemandRebalance);
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn("session0");
    Assert.assertFalse(stage.skipForRecentSessionChange(event, manager, 0));
    when(manager.getSessionId()).thenReturn("session1");
    Assert.assertTrue(stage.skipForRecentSessionChange(event, manager, 1000));
    // ZK is lost and the streak ends; the controller returns 6 minutes later on a new session
    stage.resetSkipStreak();
    when(manager.getSessionId()).thenReturn("session2");
    Assert.assertTrue(stage.skipForRecentSessionChange(event, manager, 361_000));
  }

  @Test
  public void testOnlyReadNonTaskTransitionsAreEligible() {
    Message message = new Message(Message.MessageType.STATE_TRANSITION, "message");
    message.setCreateTimeStamp(1L);
    message.setStateModelDef("MasterSlave");
    message.setMsgState(Message.MessageState.NEW);
    Assert.assertFalse(AutoPauseDetectionStage.isReadTransition(message));

    message.setMsgState(Message.MessageState.READ);
    Assert.assertFalse(AutoPauseDetectionStage.isReadTransition(message));
    message.setReadTimeStamp(2L);
    Assert.assertTrue(AutoPauseDetectionStage.isReadTransition(message));
    message.setStateModelDef(TaskConstants.STATE_MODEL_NAME);
    Assert.assertFalse(AutoPauseDetectionStage.isReadTransition(message));
  }

  @Test
  public void testOldestReadTransitionIgnoresStaleAndOldSessionMessages() {
    Message stale = readTransition("stale", "a", 10L);
    Message oldSession = readTransition("old", "b", 20L);
    Message valid = readTransition("valid", "a", 40L);
    Message newer = readTransition("newer", "a", 50L);
    LiveInstance live = new LiveInstance("i0");
    live.getRecord().setEphemeralOwner(10L);
    Map<String, Collection<Message>> messages = new HashMap<>();
    messages.put("i0", Arrays.asList(stale, oldSession, valid, newer));
    BaseControllerDataProvider cache = mock(BaseControllerDataProvider.class);
    when(cache.getLiveInstances()).thenReturn(Collections.singletonMap("i0", live));
    when(cache.getEnabledLiveInstances()).thenReturn(Collections.singleton("i0"));
    when(cache.getAllInstancesMessages()).thenReturn(messages);
    when(cache.getStaleMessagesByInstance("i0")).thenReturn(Collections.singleton(stale));

    Assert.assertEquals(AutoPauseDetectionStage.oldestReadTransitions(cache),
        Collections.singletonMap("i0", 40L));
    when(cache.getEnabledLiveInstances()).thenReturn(Collections.emptySet());
    Assert.assertTrue(AutoPauseDetectionStage.oldestReadTransitions(cache).isEmpty());
  }

  private static Message readTransition(String id, String session, long readTime) {
    Message message = new Message(Message.MessageType.STATE_TRANSITION, id);
    message.setStateModelDef("MasterSlave");
    message.setMsgState(Message.MessageState.READ);
    message.setTgtSessionId(session);
    message.setReadTimeStamp(readTime);
    return message;
  }
}
