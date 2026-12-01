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

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixDefinedState;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.controller.LogUtil;
import org.apache.helix.controller.autopause.AutoPauseAction;
import org.apache.helix.controller.autopause.AutoPauseConfig;
import org.apache.helix.controller.autopause.AutoPauseDetector;
import org.apache.helix.controller.autopause.AutoPauseMode;
import org.apache.helix.controller.autopause.AutoPauseSnapshot;
import org.apache.helix.controller.autopause.AutoPauseTrigger;
import org.apache.helix.controller.autopause.AutoPauseTriggerConfig;
import org.apache.helix.controller.autopause.AutoPauseTriggerRegistry;
import org.apache.helix.controller.autopause.PauseAction;
import org.apache.helix.controller.dataproviders.BaseControllerDataProvider;
import org.apache.helix.controller.pipeline.AbstractBaseStage;
import org.apache.helix.controller.pipeline.PipelineSwitchException;
import org.apache.helix.controller.pipeline.StageException;
import org.apache.helix.model.AutoPauseState;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.Message;
import org.apache.helix.model.Partition;
import org.apache.helix.model.Resource;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.util.RebalanceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pauses the controller when configured rules show a dependency failure (see
 * {@link AutoPauseDetector}). Runs before any message is generated, so an enforced pause stops
 * dispatch in the same pipeline run.
 */
public class AutoPauseDetectionStage extends AbstractBaseStage {
  private static final Logger LOG = LoggerFactory.getLogger(AutoPauseDetectionStage.class);

  private final AutoPauseDetector _detector;
  private final AutoPauseTriggerRegistry _registry;
  private final AutoPauseAction _action;
  // Rules already logged in LOG_ONLY mode for the current episode
  private final Set<String> _loggedRules = new HashSet<>();

  public AutoPauseDetectionStage() {
    this(AutoPauseTriggerRegistry.withBuiltIns(), new PauseAction());
  }

  public AutoPauseDetectionStage(AutoPauseTriggerRegistry registry, AutoPauseAction action) {
    _registry = registry;
    _detector = new AutoPauseDetector(registry);
    _action = action;
  }

  @Override
  public void process(ClusterEvent event) throws Exception {
    _eventId = event.getEventId();
    BaseControllerDataProvider cache =
        event.getAttribute(AttributeName.ControllerDataProvider.name());
    HelixManager manager = event.getAttribute(AttributeName.helixmanager.name());
    ClusterConfig clusterConfig = cache == null ? null : cache.getClusterConfig();
    if (clusterConfig == null) {
      return;
    }
    AutoPauseConfig config = AutoPauseConfig.from(clusterConfig);
    if (config.getMode() == AutoPauseMode.OFF) {
      return;
    }
    long now = System.currentTimeMillis();
    if (cache.getPauseSignal() != null) {
      // The pause signal is the record now; windows restart after release
      clearState(manager);
      _loggedRules.clear();
      return;
    }
    if (now < config.getSuppressUntilMs()) {
      return;
    }
    // A disconnected controller or an empty live set looks like a mass loss; never act on it
    if (manager == null || !manager.isConnected() || cache.getLiveInstances().isEmpty()) {
      LogUtil.logWarn(LOG, _eventId, "Skipping auto-pause evaluation: cluster data unhealthy");
      return;
    }

    boolean needPartitionStats = false;
    boolean needState = false;
    for (String name : referencedTriggers(config)) {
      AutoPauseTrigger trigger = _registry.get(name);
      if (trigger != null) {
        needPartitionStats |= trigger.requiresPartitionStats();
        needState |= trigger.usesPersistedWindow();
      }
    }

    AutoPauseState prev = needState ? readState(manager) : null;
    Map<String, Long> prevBreach = prev == null ? new HashMap<>() : prev.getBreachSince();
    long prevEvaluated = prev == null ? 0L : prev.getLastEvaluatedMs();

    AutoPauseSnapshot snapshot = buildSnapshot(event, cache, now, needPartitionStats);
    AutoPauseDetector.Decision decision =
        _detector.evaluate(config, snapshot, prevBreach, prevEvaluated);

    if (decision.isStateChanged() && (needState || prev != null)) {
      writeState(manager, decision.getBreachSince(), now);
    }

    AutoPauseDetector.Firing enforced = decision.getEnforcedFiring();
    if (enforced != null) {
      LogUtil.logError(LOG, _eventId, "Auto-pause firing for cluster " + event.getClusterName()
          + ": " + enforced.getDescription());
      if (!_action.engage(manager, enforced.getDescription())) {
        // Fail closed: do not dispatch on this run; the next run retries the write
        throw new StageException("Auto-pause fired but could not be recorded for cluster "
            + event.getClusterName());
      }
      clearState(manager);
      RebalanceUtil.enableManagementMode(event.getClusterName(), true);
      throw new PipelineSwitchException("Cluster " + event.getClusterName() + " auto-paused: "
          + enforced.getDescription());
    }

    Set<String> firingNow = new HashSet<>();
    for (AutoPauseDetector.Firing firing : decision.getFirings()) {
      firingNow.add(firing.getRule());
      if (_loggedRules.add(firing.getRule())) {
        LogUtil.logWarn(LOG, _eventId, "Auto-pause (LOG_ONLY) would fire for cluster "
            + event.getClusterName() + ": " + firing.getDescription());
      }
    }
    _loggedRules.retainAll(firingNow);

    if (decision.getNextEvalDelayMs() >= 0) {
      RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
          decision.getNextEvalDelayMs());
    }
  }

  private static Set<String> referencedTriggers(AutoPauseConfig config) {
    Set<String> names = new HashSet<>();
    config.getRules().values().forEach(rule -> {
      if (rule.getMode() != AutoPauseMode.OFF) {
        for (String name : rule.getTriggers()) {
          AutoPauseTriggerConfig tc = config.getTriggers().get(name);
          if (tc != null && tc.getMode() != AutoPauseMode.OFF) {
            names.add(name);
          }
        }
      }
    });
    return names;
  }

  private AutoPauseSnapshot buildSnapshot(ClusterEvent event, BaseControllerDataProvider cache,
      long now, boolean needPartitionStats) {
    Map<String, InstanceConfig> instanceConfigs = cache.getInstanceConfigMap();
    int routable = 0;
    for (InstanceConfig ic : instanceConfigs.values()) {
      if (ic != null && !InstanceConstants.UNROUTABLE_INSTANCE_OPERATIONS
          .contains(ic.getInstanceOperation().getOperation())) {
        routable++;
      }
    }

    Map<String, Long> down = new HashMap<>();
    Map<String, Long> offlineTimes = cache.getInstanceOfflineTimeMap();
    for (String instance : cache.getInstancesUnableToAcceptOnlineReplicas(now)) {
      Long since = offlineTimes == null ? null : offlineTimes.get(instance);
      // Unknown or just-detected offline time counts as now
      down.put(instance, since == null || since < 0 ? now : since);
    }

    Set<String> enabledLive = cache.getEnabledLiveInstances();
    Map<String, Long> oldestPending = new HashMap<>();
    for (Map.Entry<String, Collection<Message>> e : cache.getAllInstancesMessages().entrySet()) {
      if (!enabledLive.contains(e.getKey())) {
        continue;
      }
      for (Message m : e.getValue()) {
        if (Message.MessageType.STATE_TRANSITION.name().equals(m.getMsgType())
            && m.getCreateTimeStamp() > 0) {
          oldestPending.merge(e.getKey(), m.getCreateTimeStamp(), Math::min);
        }
      }
    }

    int total = 0;
    int error = 0;
    int missingTop = 0;
    if (needPartitionStats) {
      Map<String, Resource> resources = event.getAttribute(AttributeName.RESOURCES.name());
      CurrentStateOutput current =
          event.getAttribute(AttributeName.CURRENT_STATE_EXCLUDING_UNKNOWN.name());
      if (resources != null && current != null) {
        for (Resource resource : resources.values()) {
          StateModelDefinition def = cache.getStateModelDef(resource.getStateModelDefRef());
          if (def == null) {
            continue;
          }
          Map<Partition, Map<String, String>> states =
              current.getCurrentStateMap(resource.getResourceName());
          for (Partition partition : resource.getPartitions()) {
            total++;
            Map<String, String> replicas = states.get(partition);
            if (replicas == null || !replicas.containsValue(def.getTopState())) {
              missingTop++;
            }
            if (replicas != null && replicas.containsValue(HelixDefinedState.ERROR.name())) {
              error++;
            }
          }
        }
      }
    }
    return new AutoPauseSnapshot(now, routable, enabledLive.size(), down, oldestPending, total,
        error, missingTop);
  }

  private AutoPauseState readState(HelixManager manager) {
    try {
      HelixDataAccessor accessor = manager.getHelixDataAccessor();
      return accessor.getProperty(accessor.keyBuilder().autoPauseState());
    } catch (Exception e) {
      LOG.warn("Failed to read auto-pause state", e);
      return null;
    }
  }

  private void writeState(HelixManager manager, Map<String, Long> breachSince, long now) {
    try {
      HelixDataAccessor accessor = manager.getHelixDataAccessor();
      PropertyKey key = accessor.keyBuilder().autoPauseState();
      if (breachSince.isEmpty()) {
        accessor.removeProperty(key);
        return;
      }
      AutoPauseState state = new AutoPauseState();
      state.setBreachSince(breachSince);
      state.setLastEvaluatedMs(now);
      accessor.setProperty(key, state);
    } catch (Exception e) {
      LOG.warn("Failed to persist auto-pause state", e);
    }
  }

  private void clearState(HelixManager manager) {
    if (manager == null) {
      return;
    }
    try {
      HelixDataAccessor accessor = manager.getHelixDataAccessor();
      PropertyKey key = accessor.keyBuilder().autoPauseState();
      if (accessor.getBaseDataAccessor().exists(key.getPath(), 0)) {
        accessor.removeProperty(key);
      }
    } catch (Exception e) {
      LOG.warn("Failed to clear auto-pause state", e);
    }
  }
}
