package org.apache.helix.controller.autopause;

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

import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

import org.apache.helix.AccessOption;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.AutoPauseState;
import org.apache.helix.model.PauseSignal;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pauses the controller by writing a plain (non-freeze) {@link PauseSignal}. Participants are
 * not touched. An existing pause or freeze is kept as is.
 */
public class PauseAction implements AutoPauseAction {
  private static final Logger LOG = LoggerFactory.getLogger(PauseAction.class);

  @Override
  public Result engage(HelixManager manager, String reason, Collection<String> firedRules) {
    return engage(manager, reason, firedRules, null);
  }

  @Override
  public Result engage(HelixManager manager, String reason, Collection<String> firedRules,
      String evaluationSession) {
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    PauseSignal signal = new PauseSignal();
    signal.setClusterPause(false);
    signal.setAutoTriggered(true);
    signal.setAutoPauseReason(reason);
    signal.setReason("AUTO_PAUSE: " + reason);
    signal.setFromHost(manager.getInstanceName());
    signal.setTriggerTime(Instant.now().toEpochMilli());
    try {
      if (!(accessor.getBaseDataAccessor() instanceof ZkBaseDataAccessor)) {
        LOG.error("Auto-pause requires a ZooKeeper data accessor for cluster {}",
            manager.getClusterName());
        return Result.FAILED;
      }
      @SuppressWarnings("unchecked")
      ZkBaseDataAccessor<ZNRecord> base =
          (ZkBaseDataAccessor<ZNRecord>) accessor.getBaseDataAccessor();
      String pausePath = accessor.keyBuilder().pause().getPath();
      String statePath = accessor.keyBuilder().autoPauseState().getPath();
      // The transaction also requires the controller LEADER node to be unchanged since it is read
      // here, so a controller that was replaced as leader cannot write a pause
      String leaderPath = accessor.keyBuilder().controllerLeader().getPath();
      Stat leaderStat = new Stat();
      if (base.get(leaderPath, leaderStat, AccessOption.PERSISTENT) == null) {
        LOG.error("Not pausing cluster {}: the controller leader node is missing",
            manager.getClusterName());
        return Result.FAILED;
      }
      // The LEADER node is ephemeral, so it is ours only if our session owns it. The transaction
      // below is then sent only on that session: if it expired, a new leader's node could pass
      // the version check, but the write fails instead of being retried on another session.
      if (evaluationSession != null
          && !evaluationSession.equals(Long.toHexString(leaderStat.getEphemeralOwner()))) {
        LOG.error("Not pausing cluster {}: the controller leader node is not owned by session {}",
            manager.getClusterName(), evaluationSession);
        return Result.FAILED;
      }
      boolean[] stale = {false};
      if (base.createAndUpdate(pausePath, signal.getRecord(), statePath, previous -> {
        stale[0] = false;
        AutoPauseState state =
            previous == null ? new AutoPauseState() : new AutoPauseState(previous);
        Map<String, Long> latched = new HashMap<>(state.getLatchedRules());
        if (firedRules.stream().anyMatch(latched::containsKey)) {
          stale[0] = true;
          return null;
        }
        for (String rule : firedRules) {
          latched.put(rule, 0L);
        }
        state.setLatchedRules(latched);
        state.setBreachSince(new HashMap<>());
        return state.getRecord();
      }, leaderPath, leaderStat.getVersion(), evaluationSession)) {
        LOG.error("Auto-paused cluster {}: {}", manager.getClusterName(), reason);
        return Result.APPLIED;
      }
      if (stale[0]) {
        return Result.STALE;
      }
      PauseSignal existing = accessor.getProperty(accessor.keyBuilder().pause());
      if (existing == null) {
        LOG.error("Failed to write auto-pause signal for cluster {}", manager.getClusterName());
        return Result.FAILED;
      }
      // A ZooKeeper connection-loss retry can find the pause this call already committed
      if (existing.isAutoTriggered() && signal.getFromHost().equals(existing.getFromHost())
          && signal.getRecord().getSimpleField(PauseSignal.PauseSignalProperty.TRIGGER_TIME.name())
              .equals(existing.getRecord()
                  .getSimpleField(PauseSignal.PauseSignalProperty.TRIGGER_TIME.name()))) {
        LOG.error("Auto-paused cluster {}: {}", manager.getClusterName(), reason);
        return Result.APPLIED;
      }
      return Result.ALREADY_PAUSED;
    } catch (Exception e) {
      LOG.error("Failed to write auto-pause signal for cluster {}", manager.getClusterName(), e);
      return Result.FAILED;
    }
  }
}
