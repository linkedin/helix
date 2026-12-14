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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Decides whether any auto-pause rule fires. It is a pure function of the config, the snapshot
 * and the persisted breach state, so a controller restart or leader change gives the same
 * answer as the previous controller as long as the persisted state is carried over.
 */
public class AutoPauseDetector {
  public static final long POLL_INTERVAL_MS = 10_000L;
  // A persisted breach window is adopted only if the last evaluation is at most this old. It is
  // sized for a leader failover, not for the window length: the old leader's last heartbeat, the
  // time to notice that it is gone, and the settle period of the new controller add up to well
  // under this. A longer controller outage cannot show that the condition held throughout.
  public static final long MAX_EVALUATION_GAP_MS = 180_000L;
  // While a persisted window is open, the last evaluation time is refreshed this often
  public static final long HEARTBEAT_INTERVAL_MS = 60_000L;

  private final AutoPauseTriggerRegistry _registry;

  public AutoPauseDetector(AutoPauseTriggerRegistry registry) {
    _registry = registry;
  }

  /** A rule that fired. */
  public static class Firing {
    private final String _rule;
    private final AutoPauseMode _mode;
    private final String _description;

    Firing(String rule, AutoPauseMode mode, String description) {
      _rule = rule;
      _mode = mode;
      _description = description;
    }

    public String getRule() {
      return _rule;
    }

    public AutoPauseMode getMode() {
      return _mode;
    }

    public String getDescription() {
      return _description;
    }
  }

  /** Outcome of one evaluation. */
  public static class Decision {
    private final List<Firing> _firings = new ArrayList<>();
    private Map<String, Long> _breachSince = new HashMap<>();
    private Map<String, Long> _latched = new HashMap<>();
    private final List<String> _rulesToLatch = new ArrayList<>();
    private boolean _stateChanged;
    private boolean _heartbeatOnly;
    private long _nextEvalDelayMs = -1;
    private final Map<String, Map<String, double[]>> _metrics = new HashMap<>();

    /** Firings with effective mode LOG_ONLY or ENFORCE. */
    public List<Firing> getFirings() {
      return _firings;
    }

    /** The first firing that must be enforced, or null. */
    public Firing getEnforcedFiring() {
      for (Firing f : _firings) {
        if (f.getMode() == AutoPauseMode.ENFORCE) {
          return f;
        }
      }
      return null;
    }

    public Map<String, Long> getBreachSince() {
      return _breachSince;
    }

    /**
     * Latched rules after this evaluation: rule name to the time its condition first became false
     * (0 while it is still true). A latched rule cannot fire.
     */
    public Map<String, Long> getLatched() {
      return _latched;
    }

    /** Enforced rules that fired on this evaluation and must be latched together with the pause. */
    public List<String> getRulesToLatch() {
      return _rulesToLatch;
    }

    /** True if the persisted state should be rewritten. */
    public boolean isStateChanged() {
      return _stateChanged;
    }

    /**
     * True if the only reason to write is the periodic heartbeat: no window or latch changed, so a
     * lost write can only make a later controller discard a window, never fire or release one.
     */
    public boolean isHeartbeatOnly() {
      return _heartbeatOnly;
    }

    /** Delay after which to evaluate again, or a negative value if no follow-up is needed. */
    public long getNextEvalDelayMs() {
      return _nextEvalDelayMs;
    }

    /** Rule and trigger to {value ratio, window progress}; -1 means unavailable. */
    public Map<String, Map<String, double[]>> getMetrics() {
      return _metrics;
    }
  }

  public Decision evaluate(AutoPauseConfig config, AutoPauseSnapshot snapshot,
      Map<String, Long> prevBreachSince, long prevEvaluatedMs) {
    return evaluate(config, snapshot, prevBreachSince, prevEvaluatedMs, new HashMap<>());
  }

  /**
   * @param prevBreachSince persisted start times of breaches for persisted-window triggers
   * @param prevEvaluatedMs persisted time of the last evaluation, or 0 if none or unreadable
   * @param prevLatched persisted latched rules, see {@link Decision#getLatched()}
   */
  public Decision evaluate(AutoPauseConfig config, AutoPauseSnapshot snapshot,
      Map<String, Long> prevBreachSince, long prevEvaluatedMs, Map<String, Long> prevLatched) {
    Decision decision = new Decision();
    if (config.getMode() == AutoPauseMode.OFF) {
      decision._stateChanged = !prevBreachSince.isEmpty();
      decision._latched = new TreeMap<>(prevLatched);
      return decision;
    }
    long now = snapshot.getNowMs();

    Set<String> referenced = new HashSet<>();
    for (AutoPauseRuleConfig rule : config.getRules().values()) {
      if (rule.getMode() != AutoPauseMode.OFF) {
        referenced.addAll(rule.getTriggers());
      }
    }

    // Without a recent evaluation we cannot know the condition held, so windows restart
    boolean gapExceeded = prevEvaluatedMs <= 0 || prevEvaluatedMs > now
        || now - prevEvaluatedMs > MAX_EVALUATION_GAP_MS;

    Map<String, Boolean> breached = new HashMap<>();
    Map<String, Boolean> clear = new HashMap<>();
    Map<String, String> observed = new HashMap<>();
    Map<String, double[]> metrics = new HashMap<>();
    Map<String, Long> breachSince = new TreeMap<>();
    // Triggers that can never breach, as opposed to triggers whose data is unavailable right now
    Set<String> unusable = new HashSet<>();
    long minRemainingMs = Long.MAX_VALUE;
    for (String name : referenced) {
      AutoPauseTriggerConfig tc = config.getTriggers().get(name);
      if (tc == null || tc.getMode() == AutoPauseMode.OFF) {
        unusable.add(name);
        continue;
      }
      // Several triggers of one type can have different thresholds, so look up by type
      AutoPauseTrigger trigger = _registry.get(tc.getType());
      if (trigger == null) {
        unusable.add(name);
        continue;
      }
      if (trigger.requiresSessionHistory() && !snapshot.isSessionHistoryAvailable()) {
        continue;
      }
      AutoPauseTrigger.Result result = trigger.evaluate(snapshot, tc);
      observed.put(name, result.getObserved());
      clear.put(name, trigger.isClear(snapshot, tc));
      double ratio = valueRatio(result, tc);
      if (!trigger.usesPersistedWindow()) {
        metrics.put(name, new double[] {ratio, trigger.windowProgress(snapshot, tc)});
        breached.put(name, result.isBreached());
        if (!result.isBreached()) {
          long remaining = trigger.remainingUntilMatureMs(snapshot, tc);
          if (remaining >= 0) {
            minRemainingMs = Math.min(minRemainingMs, remaining);
          }
        }
        continue;
      }
      if (!result.isBreached()) {
        metrics.put(name, new double[] {ratio, 0.0});
        breached.put(name, false);
        continue;
      }
      // A changed type must not inherit the window of the old type
      String key = name.equals(tc.getType()) ? name : name + "|" + tc.getType();
      Long since = gapExceeded ? null : prevBreachSince.get(key);
      if (since == null || since <= 0 || since > now) {
        since = now;
      }
      breachSince.put(key, since);
      long remaining = tc.getDurationMs() - (now - since);
      double progress = tc.getDurationMs() <= 0 ? 1.0
          : Math.max(0.0, Math.min(1.0, (double) (now - since) / tc.getDurationMs()));
      metrics.put(name, new double[] {ratio, progress});
      if (remaining <= 0) {
        breached.put(name, true);
      } else {
        breached.put(name, false);
        minRemainingMs = Math.min(minRemainingMs, remaining);
      }
    }

    Map<String, Long> latched = new TreeMap<>();
    // Sorted so that the enforced firing, and the reason it records, is the same on every run
    for (AutoPauseRuleConfig rule : new TreeMap<>(config.getRules()).values()) {
      if (rule.getMode() == AutoPauseMode.OFF || rule.getTriggers().isEmpty()) {
        continue;
      }
      boolean all = true;
      boolean any = false;
      // For ANY rules LOG_ONLY triggers are shadows: reported but never deciding a pause. For ALL
      // rules every trigger must breach and a LOG_ONLY trigger lowers the rule to LOG_ONLY.
      boolean hasEnforcing = false;
      boolean enforcingAny = false;
      boolean hasUnusable = false;
      boolean allClear = true;
      boolean known = true;
      boolean hasLogOnly = false;
      boolean anyClearIncludingLogOnly = false;
      AutoPauseMode cap = AutoPauseMode.mostConservative(config.getMode(), rule.getMode());
      StringBuilder description = new StringBuilder("rule " + rule.getName() + " (")
          .append(rule.getOperator()).append("):");
      for (String name : rule.getTriggers()) {
        decision._metrics.computeIfAbsent(rule.getName(), ignored -> new HashMap<>())
            .put(name, metrics.getOrDefault(name, new double[] {-1.0, -1.0}));
        boolean b = breached.getOrDefault(name, false);
        all &= b;
        any |= b;
        if (b) {
          description.append(' ').append(name).append('=').append(observed.get(name));
        }
        if (unusable.contains(name)) {
          hasUnusable = true;
          continue;
        }
        if (clear.getOrDefault(name, false)) {
          anyClearIncludingLogOnly = true;
        }
        if (config.getTriggers().get(name).getMode() == AutoPauseMode.LOG_ONLY) {
          hasLogOnly = true;
          continue;
        }
        hasEnforcing = true;
        enforcingAny |= b;
        if (clear.containsKey(name)) {
          allClear &= clear.get(name);
        } else {
          known = false;
        }
      }
      boolean isAll = rule.getOperator() == AutoPauseRuleConfig.Operator.ALL;
      boolean fires = isAll ? all : any;
      boolean enforcingFires = isAll ? all && !hasLogOnly && !hasUnusable
          : hasEnforcing && enforcingAny;
      AutoPauseMode mode = enforcingFires ? cap
          : AutoPauseMode.mostConservative(cap, AutoPauseMode.LOG_ONLY);
      if (prevLatched.containsKey(rule.getName())) {
        // A latched rule stays quiet until its condition has been false for as long as it takes
        // to fire again; clearing earlier would let derived triggers re-fire at once
        long falseSince = prevLatched.get(rule.getName());
        // ALL is clear once any trigger is clear (or one can never breach). ANY needs every
        // enforcing trigger clear and is held while a trigger's data is unavailable.
        boolean ruleClear = isAll ? hasUnusable || anyClearIncludingLogOnly
            : !hasEnforcing || (known && allClear);
        if (!ruleClear) {
          falseSince = 0L;
        } else if (falseSince <= 0 || falseSince > now) {
          falseSince = now;
        }
        long remaining = clearAfterMs(config, rule, unusable) - (falseSince == 0 ? 0 : now - falseSince);
        if (falseSince == 0 || remaining > 0) {
          latched.put(rule.getName(), falseSince);
          minRemainingMs = Math.min(minRemainingMs,
              falseSince == 0 ? POLL_INTERVAL_MS : remaining);
        }
        continue;
      }
      if ((fires || enforcingFires) && mode != AutoPauseMode.OFF) {
        decision._firings.add(new Firing(rule.getName(), mode, description.toString()));
        if (mode == AutoPauseMode.ENFORCE) {
          decision._rulesToLatch.add(rule.getName());
        }
      }
    }
    decision._latched = latched;

    decision._breachSince = breachSince;
    boolean changed = !breachSince.equals(new TreeMap<>(prevBreachSince))
        || !latched.equals(new TreeMap<>(prevLatched));
    // Heartbeat while a window is open so a later controller can tell the gap was short
    boolean heartbeat = !breachSince.isEmpty()
        && now - prevEvaluatedMs >= HEARTBEAT_INTERVAL_MS;
    decision._stateChanged = changed || heartbeat;
    decision._heartbeatOnly = heartbeat && !changed;

    // Poll pending trigger windows and latched rules until they can be re-armed.
    if (minRemainingMs != Long.MAX_VALUE) {
      decision._nextEvalDelayMs = Math.max(1000L, Math.min(minRemainingMs, POLL_INTERVAL_MS));
    }
    // An open window needs a run within one heartbeat even when nothing is counting down,
    // otherwise a quiet cluster looks like a gap and the window restarts
    if (!breachSince.isEmpty()) {
      long sinceWrite = decision._stateChanged ? 0L : now - prevEvaluatedMs;
      long untilHeartbeat = Math.max(1000L, HEARTBEAT_INTERVAL_MS - sinceWrite);
      decision._nextEvalDelayMs = decision._nextEvalDelayMs < 0 ? untilHeartbeat
          : Math.min(decision._nextEvalDelayMs, untilHeartbeat);
    }
    return decision;
  }

  /** How long a rule's condition must stay false before its latch is released. */
  private static long clearAfterMs(AutoPauseConfig config, AutoPauseRuleConfig rule,
      Set<String> unusable) {
    boolean isAll = rule.getOperator() == AutoPauseRuleConfig.Operator.ALL;
    long clearAfter = POLL_INTERVAL_MS;
    for (String name : rule.getTriggers()) {
      AutoPauseTriggerConfig tc = config.getTriggers().get(name);
      // Triggers that can never breach do not matter. An ANY rule also ignores LOG_ONLY shadows,
      // while an ALL rule needs them to breach.
      if (unusable.contains(name) || (!isAll && tc.getMode() == AutoPauseMode.LOG_ONLY)) {
        continue;
      }
      clearAfter = Math.max(clearAfter, Math.max(tc.getDurationMs(), tc.getWindowMs()));
      if (BuiltInAutoPauseTriggers.STUCK_TRANSITIONS.equals(tc.getType())) {
        clearAfter = Math.max(clearAfter,
            BuiltInAutoPauseTriggers.StuckTransitions.effectiveDurationMs(tc));
      }
    }
    return clearAfter;
  }

  private static double valueRatio(AutoPauseTrigger.Result result, AutoPauseTriggerConfig config) {
    int observed = result.getObservedCount();
    int total = result.getTotalCount();
    if (observed < 0 || total <= 0) {
      return -1.0;
    }
    double ratio = Double.POSITIVE_INFINITY;
    if (config.getCount() > 0) {
      ratio = (double) observed / config.getCount();
    }
    if (config.getPercent() > 0) {
      ratio = Math.min(ratio, observed * 100.0 / total / config.getPercent());
    }
    return Double.isInfinite(ratio) ? -1.0 : ratio;
  }
}
