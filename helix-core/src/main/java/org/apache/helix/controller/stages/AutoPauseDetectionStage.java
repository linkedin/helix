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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import org.apache.helix.AccessOption;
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
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.AutoPauseState;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.model.Message;
import org.apache.helix.model.Partition;
import org.apache.helix.model.ParticipantHistory;
import org.apache.helix.model.Resource;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.monitoring.mbeans.ClusterStatusMonitor;
import org.apache.helix.task.TaskConstants;
import org.apache.helix.util.RebalanceUtil;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pauses the controller when configured rules show a dependency failure (see
 * {@link AutoPauseDetector}). Runs before any message is generated, so an enforced pause stops
 * dispatch in the same pipeline run.
 */
public class AutoPauseDetectionStage extends AbstractBaseStage {
  private static final Logger LOG = LoggerFactory.getLogger(AutoPauseDetectionStage.class);

  public static class AutoPausePipelineSwitchException extends PipelineSwitchException {
    public AutoPausePipelineSwitchException(String message) {
      super(message);
    }
  }

  // Detection is skipped for this long after the controller's ZooKeeper session changes, because
  // the cache may not have caught up and a partial view must not look like a mass loss.
  static final long DEFAULT_SESSION_SETTLE_MS = 60_000L;
  // Session changes are common during ZooKeeper trouble, the case this feature targets. After
  // skipping this long without a settled run, detection proceeds so that skipping stays bounded.
  static final long DEFAULT_MAX_SESSION_SKIP_MS = 5 * 60_000L;
  // Test-only overrides, so tests do not have to wait out the production settle periods
  static final String SESSION_SETTLE_MS_PROPERTY = "helix.autopause.sessionSettleMs";
  static final String MAX_SESSION_SKIP_MS_PROPERTY = "helix.autopause.maxSessionSkipMs";
  // Session history costs one ZooKeeper read per instance, so it is reused for this long
  static final long SESSION_HISTORY_TTL_MS = 30_000L;

  private final AutoPauseDetector _detector;
  private final AutoPauseTriggerRegistry _registry;
  private final AutoPauseAction _action;
  // Rules already logged in LOG_ONLY mode for the current episode
  private final Set<String> _loggedRules = new HashSet<>();
  private final Set<String> _loggedConfigIssues = new HashSet<>();
  private long _sessionSettleMs =
      Long.getLong(SESSION_SETTLE_MS_PROPERTY, DEFAULT_SESSION_SETTLE_MS);
  private long _maxSessionSkipMs =
      Long.getLong(MAX_SESSION_SKIP_MS_PROPERTY, DEFAULT_MAX_SESSION_SKIP_MS);
  private String _lastSessionId;
  private long _sessionChangedAtMs;
  private long _skipStartedAtMs = -1L;
  private Map<String, List<Long>> _sessionStarts = new HashMap<>();
  private long _sessionStartsReadAtMs = -1L;
  private boolean _resetLatchRecovery = true;
  private long _leaderEpoch = -1L;
  private long _lastHealthyEvaluationMs = -1L;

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
    // Nothing else is parsed or touched while OFF, so the default is a no-op
    if (AutoPauseMode.parse(clusterConfig.getAutoPauseMode(), AutoPauseMode.OFF)
        == AutoPauseMode.OFF) {
      ClusterStatusMonitor monitor = event.getAttribute(AttributeName.clusterStatusMonitor.name());
      if (monitor != null) {
        monitor.clearAutoPauseMetrics();
      }
      Optional<String> eventSession = event.getAttribute(AttributeName.EVENT_SESSION.name());
      if (eventSession != null && eventSession.isPresent()) {
        trackSession(eventSession.get(), System.currentTimeMillis());
      }
      _resetLatchRecovery = true;
      _lastHealthyEvaluationMs = -1L;
      resetSkipStreak();
      _loggedRules.clear();
      _loggedConfigIssues.clear();
      return;
    }
    AutoPauseConfig config = AutoPauseConfig.from(clusterConfig);
    // LOG_ONLY is a trial of the feature, so a ZooKeeper problem here must not fail the pipeline
    boolean observeOnly = config.getMode() == AutoPauseMode.LOG_ONLY;
    Set<String> configIssues = new HashSet<>();
    // Same order and first-wins rule as AutoPauseConfig.from, so the entry inspected here is the
    // one that was kept
    Map<String, Map<String, String>> rawTriggers = new HashMap<>();
    new TreeMap<>(clusterConfig.getAutoPauseDefinitions(false))
        .forEach((name, raw) -> rawTriggers.putIfAbsent(name.toUpperCase(Locale.ROOT), raw));
    configIssues.addAll(config.getProblems());
    clusterConfig.getAutoPauseDefinitions(true).forEach((name, raw) -> {
      if (raw.containsKey("mode") && !"OFF".equalsIgnoreCase(raw.get("mode"))
          && config.getRules().get(name).getMode() == AutoPauseMode.OFF) {
        configIssues.add("Rule " + name + " is invalid or has an invalid mode");
      }
    });
    config.getRules().values().forEach(rule -> {
      if (rule.getMode() != AutoPauseMode.OFF) {
        if (rule.getTriggers().isEmpty()) {
          configIssues.add("Rule " + rule.getName() + " has no triggers");
        }
        rule.getTriggers().forEach(name -> {
          AutoPauseTriggerConfig tc = config.getTriggers().get(name);
          if (tc == null) {
            configIssues.add("Rule " + rule.getName() + " references unknown trigger " + name);
          } else if (_registry.get(tc.getType()) == null) {
            configIssues.add("Trigger " + name + " has unknown type " + tc.getType());
          } else if (tc.getMode() == AutoPauseMode.OFF) {
            Map<String, String> raw = rawTriggers.get(name);
            if (raw != null && raw.containsKey("mode")
                && !"OFF".equalsIgnoreCase(raw.get("mode"))) {
              configIssues.add("Rule " + rule.getName() + " has invalid trigger " + name);
            }
          }
        });
      }
    });
    for (String issue : configIssues) {
      if (_loggedConfigIssues.add(issue)) {
        LogUtil.logWarn(LOG, _eventId, "Auto-pause configuration: " + issue);
      }
    }
    _loggedConfigIssues.retainAll(configIssues);
    long now = System.currentTimeMillis();
    // A disconnected controller or an empty live set looks like a mass loss; never act on it
    if (manager == null || !manager.isConnected() || cache.getLiveInstances().isEmpty()) {
      _resetLatchRecovery = true;
      _sessionStartsReadAtMs = -1L;
      resetSkipStreak();
      LogUtil.logWarn(LOG, _eventId, "Skipping auto-pause evaluation: cluster data unhealthy");
      recordSkippedUnhealthy(event);
      RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
          AutoPauseDetector.POLL_INTERVAL_MS, false);
      return;
    }
    if (skipForRecentSessionChange(event, manager, now)) {
      return;
    }
    String evaluationSession;
    Stat leaderStat = new Stat();
    try {
      if (manager.getHelixDataAccessor().getBaseDataAccessor()
          .get(manager.getHelixDataAccessor().keyBuilder().controllerLeader().getPath(), leaderStat,
              AccessOption.PERSISTENT) == null) {
        throw new IllegalStateException("Controller leader record is missing");
      }
      evaluationSession = manager.getSessionIdIfLead()
          .orElseThrow(() -> new IllegalStateException("Controller is no longer leader"));
      if (!evaluationSession.equals(_lastSessionId)) {
        throw new IllegalStateException("Controller session changed during evaluation");
      }
      if (!evaluationSession.equals(Long.toHexString(leaderStat.getEphemeralOwner()))) {
        throw new IllegalStateException("Controller leader node changed during evaluation");
      }
      if (_leaderEpoch != leaderStat.getCzxid()) {
        _resetLatchRecovery = true;
        _sessionStartsReadAtMs = -1L;
        _leaderEpoch = leaderStat.getCzxid();
      }
    } catch (Exception e) {
      _resetLatchRecovery = true;
      resetSkipStreak();
      recordSkippedUnhealthy(event);
      RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
          AutoPauseDetector.POLL_INTERVAL_MS, false);
      if (observeOnly) {
        LogUtil.logWarn(LOG, _eventId, "Skipping auto-pause evaluation: unable to read "
            + "controller leadership: " + e);
        return;
      }
      throw new StageException("Unable to read controller leadership for cluster "
          + event.getClusterName(), e);
    }
    if (isEvaluationGapExceeded(_lastHealthyEvaluationMs, now)) {
      _resetLatchRecovery = true;
    }

    boolean needPartitionStats = false;
    boolean needState = false;
    boolean needSessionHistory = false;
    for (String name : referencedTriggers(config)) {
      AutoPauseTrigger trigger = _registry.get(config.getTriggers().get(name).getType());
      if (trigger != null) {
        needPartitionStats |= trigger.requiresPartitionStats();
        needState |= trigger.usesPersistedWindow();
        needSessionHistory |= trigger.requiresSessionHistory();
      }
    }

    AutoPauseState prev;
    try {
      prev = readState(manager);
    } catch (Exception e) {
      _resetLatchRecovery = true;
      recordSkippedUnhealthy(event);
      RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
          AutoPauseDetector.POLL_INTERVAL_MS, false);
      if (observeOnly) {
        LogUtil.logWarn(LOG, _eventId, "Skipping auto-pause evaluation: unable to read state: "
            + e);
        return;
      }
      throw new StageException("Unable to read auto-pause state for cluster "
          + event.getClusterName(), e);
    }
    Map<String, Long> prevBreach = prev == null ? new HashMap<>() : prev.getBreachSince();
    Map<String, Long> prevLatched = prev == null ? new HashMap<>() : prev.getLatchedRules();
    long prevEvaluated = prev == null ? 0L : prev.getLastEvaluatedMs();
    AutoPauseSnapshot snapshot =
        buildSnapshot(event, cache, now, needPartitionStats, needSessionHistory);
    if (!snapshot.isSessionHistoryAvailable()) {
      _resetLatchRecovery = true;
    }
    if (_resetLatchRecovery) {
      prevLatched.replaceAll((rule, since) -> 0L);
    }
    AutoPauseDetector.Decision decision =
        _detector.evaluate(config, snapshot, prevBreach, prevEvaluated, prevLatched);
    ClusterStatusMonitor monitor = event.getAttribute(AttributeName.clusterStatusMonitor.name());
    if (monitor != null) {
      monitor.updateAutoPauseMetrics(decision.getMetrics());
    }

    if ((decision.isStateChanged() || _resetLatchRecovery && !prevLatched.isEmpty())
        && (needState || prev != null || !decision.getLatched().isEmpty())) {
      if (!writeState(manager, prev, decision.getBreachSince(), decision.getLatched(), now,
          evaluationSession, leaderStat)) {
        if (monitor != null) {
          monitor.incrementAutoPauseWriteFailure();
        }
        RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
            AutoPauseDetector.POLL_INTERVAL_MS, false);
        // Only a heartbeat was lost: nothing a later controller relies on changed, so carry on
        if ((!decision.isHeartbeatOnly() || _resetLatchRecovery) && !observeOnly) {
          throw new StageException("Unable to write auto-pause state for cluster "
              + event.getClusterName());
        }
        LogUtil.logWarn(LOG, _eventId, "Failed to write auto-pause state; continuing");
      }
    }
    _resetLatchRecovery = false;
    _lastHealthyEvaluationMs = now;

    AutoPauseDetector.Firing enforced = decision.getEnforcedFiring();
    if (enforced != null) {
      if (!manager.getSessionIdIfLead().filter(evaluationSession::equals).isPresent()) {
        _resetLatchRecovery = true;
        resetSkipStreak();
        throw new StageException("Controller leadership changed during auto-pause evaluation");
      }
      LogUtil.logError(LOG, _eventId, "Auto-pause firing for cluster " + event.getClusterName()
          + ": " + enforced.getDescription());
      AutoPauseAction.Result actionResult =
          _action.engage(manager, enforced.getDescription(), decision.getRulesToLatch(),
              evaluationSession);
      if (actionResult == AutoPauseAction.Result.FAILED
          || actionResult == AutoPauseAction.Result.STALE) {
        if (monitor != null && actionResult == AutoPauseAction.Result.FAILED) {
          monitor.incrementAutoPauseWriteFailure();
        }
        // Fail closed: do not dispatch on this run; the next run retries the write
        RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
            AutoPauseDetector.POLL_INTERVAL_MS, false);
        throw new StageException("Auto-pause requires reevaluation for cluster "
            + event.getClusterName() + ": " + actionResult);
      }
      if (monitor != null && actionResult == AutoPauseAction.Result.APPLIED) {
        monitor.incrementAutoPauseTriggered();
      }
      if (monitor != null) {
        // This stage stops running while paused, so the gauges would otherwise stay frozen
        monitor.invalidateAutoPauseMetrics();
      }
      resetSkipStreak();
      RebalanceUtil.enableManagementMode(event.getClusterName(), true);
      throw new AutoPausePipelineSwitchException("Cluster " + event.getClusterName() + " auto-paused: "
          + enforced.getDescription());
    }

    Set<String> firingNow = new HashSet<>();
    for (AutoPauseDetector.Firing firing : decision.getFirings()) {
      firingNow.add(firing.getRule());
      if (_loggedRules.add(firing.getRule())) {
        if (monitor != null) {
          monitor.incrementAutoPauseWouldFire();
        }
        LogUtil.logWarn(LOG, _eventId, "Auto-pause (LOG_ONLY) would fire for cluster "
            + event.getClusterName() + ": " + firing.getDescription());
      }
    }
    _loggedRules.retainAll(firingNow);

    if (decision.getNextEvalDelayMs() >= 0) {
      RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
          decision.getNextEvalDelayMs(), false);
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

  private void recordSkippedUnhealthy(ClusterEvent event) {
    ClusterStatusMonitor monitor = event.getAttribute(AttributeName.clusterStatusMonitor.name());
    if (monitor != null) {
      monitor.incrementAutoPauseSkippedUnhealthy();
    }
  }

  // The skip bound counts one unbroken run of skips, so any path that ends the run clears it
  void resetSkipStreak() {
    _skipStartedAtMs = -1L;
  }

  /**
   * Records the controller's session. It also runs while auto pause is OFF, so that enabling it on
   * a controller that has been running for a while does not start a needless settle period.
   */
  void trackSession(HelixManager manager, long now) {
    trackSession(manager.getSessionId(), now);
  }

  private void trackSession(String sessionId, long now) {
    if (_lastSessionId == null) {
      // A new stage, for example after a controller takeover, builds its cache from scratch on
      // this run, so there is no stale view to wait out
      _lastSessionId = sessionId;
      _sessionChangedAtMs = now - _sessionSettleMs;
    } else if (!Objects.equals(sessionId, _lastSessionId)) {
      _lastSessionId = sessionId;
      _sessionChangedAtMs = now;
      _resetLatchRecovery = true;
      _sessionStartsReadAtMs = -1L;
    }
  }

  /**
   * @return true if detection should be skipped because the controller's session changed within
   * the session settle period. The skip is bounded by the maximum skip.
   */
  boolean skipForRecentSessionChange(ClusterEvent event, HelixManager manager, long now) {
    trackSession(manager, now);
    long sinceChange = now - _sessionChangedAtMs;
    if (sinceChange >= _sessionSettleMs) {
      _skipStartedAtMs = -1L;
      return false;
    }
    if (_skipStartedAtMs < 0) {
      _skipStartedAtMs = now;
    }
    if (now - _skipStartedAtMs >= _maxSessionSkipMs) {
      LogUtil.logWarn(LOG, _eventId, "Evaluating auto-pause despite a recent session change: "
          + "detection has been skipped for " + (now - _skipStartedAtMs) + " ms");
      return false;
    }
    LogUtil.logWarn(LOG, _eventId,
        "Skipping auto-pause evaluation: controller session changed " + sinceChange + " ms ago");
    _resetLatchRecovery = true;
    recordSkippedUnhealthy(event);
    // Re-evaluate at the earlier of session settlement and the maximum continuous skip.
    long remaining = Math.min(_sessionSettleMs - sinceChange,
        _maxSessionSkipMs - (now - _skipStartedAtMs));
    RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
        Math.max(1000L, remaining), false);
    return true;
  }

  /**
   * Session start times per instance from ParticipantHistory, reused for
   * {@link #SESSION_HISTORY_TTL_MS}. A failed read gives no data, so SESSION_CHURN cannot fire.
   */
  private Map<String, List<Long>> readSessionStarts(ClusterEvent event,
      BaseControllerDataProvider cache, long now) {
    if (_sessionStartsReadAtMs >= 0 && now - _sessionStartsReadAtMs < SESSION_HISTORY_TTL_MS) {
      return _sessionStarts;
    }
    Map<String, List<Long>> starts = new HashMap<>();
    try {
      HelixManager manager = event.getAttribute(AttributeName.helixmanager.name());
      HelixDataAccessor accessor = manager.getHelixDataAccessor();
      List<String> instances = new ArrayList<>();
      for (Map.Entry<String, InstanceConfig> entry : cache.getInstanceConfigMap().entrySet()) {
        InstanceConfig config = entry.getValue();
        if (config != null && !InstanceConstants.UNROUTABLE_INSTANCE_OPERATIONS
            .contains(config.getInstanceOperation().getOperation())) {
          instances.add(entry.getKey());
        }
      }
      List<PropertyKey> keys = new ArrayList<>();
      for (String instance : instances) {
        keys.add(accessor.keyBuilder().participantHistory(instance));
      }
      List<ParticipantHistory> histories = accessor.getProperty(keys, true);
      for (int i = 0; i < instances.size(); i++) {
        ParticipantHistory history = histories.get(i);
        if (history != null) {
          starts.put(instances.get(i), history.getOnlineTimestampsAsMilliseconds());
        }
      }
    } catch (Exception e) {
      LogUtil.logWarn(LOG, _eventId, "Failed to read participant session history", e);
      recordSkippedUnhealthy(event);
      RebalanceUtil.scheduleOnDemandPipeline(event.getClusterName(),
          AutoPauseDetector.POLL_INTERVAL_MS, false);
      return null;
    }
    _sessionStarts = starts;
    _sessionStartsReadAtMs = now;
    return starts;
  }

  private AutoPauseSnapshot buildSnapshot(ClusterEvent event, BaseControllerDataProvider cache,
      long now, boolean needPartitionStats, boolean needSessionHistory) {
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
      down.put(instance, since == null || since <= 0 ? -1L : since);
    }

    Set<String> enabledLive = cache.getEnabledLiveInstances();
    Map<String, Long> oldestPending = oldestReadTransitions(cache);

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
          IdealState idealState = cache.getIdealState(resource.getResourceName());
          if (def == null || !isCountedResource(idealState, cache)) {
            continue;
          }
          Map<Partition, Map<String, String>> states =
              current.getCurrentStateMap(resource.getResourceName());
          for (Partition partition : resource.getPartitions()) {
            if (!isCountedPartition(idealState, partition.getPartitionName())) {
              continue;
            }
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
    Map<String, List<Long>> sessionStarts =
        needSessionHistory ? readSessionStarts(event, cache, now) : null;
    return new AutoPauseSnapshot(now, routable, enabledLive.size(), down, oldestPending, total,
        error, missingTop, sessionStarts, !needSessionHistory || sessionStarts != null);
  }

  /**
   * Resources without an ideal state are being dropped, disabled ones are not expected to have a
   * top state, and FULL_AUTO resources whose instance group tag matches no assignable instance
   * can never be placed. Counting them would keep MISSING_TOP_STATE breached permanently.
   */
  static boolean isCountedResource(IdealState idealState, BaseControllerDataProvider cache) {
    if (idealState == null || !idealState.isEnabled()) {
      return false;
    }
    String tag = idealState.getInstanceGroupTag();
    if (idealState.getRebalanceMode() == IdealState.RebalanceMode.FULL_AUTO && tag != null
        && !tag.isEmpty()) {
      return !cache.getAssignableInstancesWithTag(tag).isEmpty();
    }
    return true;
  }

  /**
   * In CUSTOMIZED and SEMI_AUTO the ideal state contains the operator's assignment. FULL_AUTO
   * and USER_DEFINED rebalancers can compute assignments without persisting them in the ideal state.
   */
  static boolean isCountedPartition(IdealState idealState, String partitionName) {
    if (idealState.getRebalanceMode() == IdealState.RebalanceMode.FULL_AUTO
        || idealState.getRebalanceMode() == IdealState.RebalanceMode.USER_DEFINED) {
      return true;
    }
    List<String> preferenceList = idealState.getPreferenceList(partitionName);
    Map<String, String> instanceStateMap = idealState.getInstanceStateMap(partitionName);
    return (preferenceList != null && !preferenceList.isEmpty())
        || (instanceStateMap != null && !instanceStateMap.isEmpty());
  }

  static boolean isReadTransition(Message message) {
    return Message.MessageType.STATE_TRANSITION.name().equals(message.getMsgType())
        && Message.MessageState.READ.equals(message.getMsgState())
        && !TaskConstants.STATE_MODEL_NAME.equals(message.getStateModelDef())
        && message.getReadTimeStamp() > 0;
  }

  static Map<String, Long> oldestReadTransitions(BaseControllerDataProvider cache) {
    Map<String, Long> oldestPending = new HashMap<>();
    Map<String, LiveInstance> liveInstances = cache.getLiveInstances();
    Set<String> enabledLive = cache.getEnabledLiveInstances();
    for (Map.Entry<String, Collection<Message>> entry : cache.getAllInstancesMessages().entrySet()) {
      String instance = entry.getKey();
      LiveInstance liveInstance = liveInstances.get(instance);
      if (!enabledLive.contains(instance) || liveInstance == null
          || liveInstance.getEphemeralOwner() == null) {
        continue;
      }
      Set<Message> staleMessages = cache.getStaleMessagesByInstance(instance);
      for (Message message : entry.getValue()) {
        if (isReadTransition(message) && !staleMessages.contains(message)
            && liveInstance.getEphemeralOwner().equals(message.getTgtSessionId())) {
          oldestPending.merge(instance, message.getReadTimeStamp(), Math::min);
        }
      }
    }
    return oldestPending;
  }

  // Pipeline runs can take far longer than the poll interval on a large cluster, so the bound is
  // the detector's own evaluation gap rather than a few poll intervals
  static boolean isEvaluationGapExceeded(long lastHealthyEvaluationMs, long now) {
    return lastHealthyEvaluationMs >= 0
        && now - lastHealthyEvaluationMs > AutoPauseDetector.MAX_EVALUATION_GAP_MS;
  }

  private AutoPauseState readState(HelixManager manager) {
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    return accessor.getProperty(accessor.keyBuilder().autoPauseState());
  }

  public boolean writeState(HelixManager manager, AutoPauseState previous,
      Map<String, Long> breachSince,
      Map<String, Long> latched, long now, String evaluationSession, Stat leaderStat) {
    try {
      HelixDataAccessor accessor = manager.getHelixDataAccessor();
      PropertyKey key = accessor.keyBuilder().autoPauseState();
      if (!(accessor.getBaseDataAccessor() instanceof ZkBaseDataAccessor)) {
        return false;
      }
      @SuppressWarnings("unchecked")
      ZkBaseDataAccessor<ZNRecord> base =
          (ZkBaseDataAccessor<ZNRecord>) accessor.getBaseDataAccessor();
      String leaderPath = accessor.keyBuilder().controllerLeader().getPath();
      if (leaderStat == null || evaluationSession == null
          || !evaluationSession.equals(Long.toHexString(leaderStat.getEphemeralOwner()))) {
        return false;
      }
      AutoPauseState state = new AutoPauseState();
      state.setBreachSince(breachSince);
      state.setLatchedRules(latched);
      state.setLastEvaluatedMs(now);
      int version = previous == null ? -1 : previous.getRecord().getVersion();
      if (previous == null) {
        // No readable state does not mean no znode: empty or corrupt data reads as null
        Stat stat = new Stat();
        accessor.getBaseDataAccessor().get(key.getPath(), stat, AccessOption.PERSISTENT);
        if (stat.getCzxid() != 0) {
          LOG.warn("Overwriting auto-pause state: the znode exists but its data is empty or "
              + "unreadable");
          version = stat.getVersion();
        }
      }
      return base.setWithSession(key.getPath(), state.getRecord(), version, leaderPath,
          leaderStat.getVersion(), evaluationSession);
    } catch (Exception e) {
      LOG.warn("Failed to persist auto-pause state", e);
      return false;
    }
  }
}
