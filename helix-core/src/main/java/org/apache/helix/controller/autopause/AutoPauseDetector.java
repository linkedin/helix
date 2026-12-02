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
  public static final long MIN_MAX_GAP_MS = 60_000L;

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
    private boolean _stateChanged;
    private long _nextEvalDelayMs = -1;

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

    /** True if the persisted state should be rewritten. */
    public boolean isStateChanged() {
      return _stateChanged;
    }

    /** Delay after which to evaluate again, or a negative value if no follow-up is needed. */
    public long getNextEvalDelayMs() {
      return _nextEvalDelayMs;
    }
  }

  /**
   * @param prevBreachSince persisted start times of breaches for persisted-window triggers
   * @param prevEvaluatedMs persisted time of the last evaluation, or 0 if none
   */
  public Decision evaluate(AutoPauseConfig config, AutoPauseSnapshot snapshot,
      Map<String, Long> prevBreachSince, long prevEvaluatedMs) {
    Decision decision = new Decision();
    if (config.getMode() == AutoPauseMode.OFF) {
      decision._stateChanged = !prevBreachSince.isEmpty();
      return decision;
    }
    long now = snapshot.getNowMs();

    Set<String> referenced = new HashSet<>();
    for (AutoPauseRuleConfig rule : config.getRules().values()) {
      if (rule.getMode() != AutoPauseMode.OFF) {
        referenced.addAll(rule.getTriggers());
      }
    }

    long longest = 0;
    for (String name : referenced) {
      AutoPauseTriggerConfig tc = config.getTriggers().get(name);
      if (tc != null) {
        longest = Math.max(longest, tc.getDurationMs());
      }
    }
    long maxGapMs = Math.max(MIN_MAX_GAP_MS, 2 * longest);
    // Without a recent evaluation we cannot know the condition held, so windows restart
    boolean gapExceeded = prevEvaluatedMs > 0 && now - prevEvaluatedMs > maxGapMs;

    Map<String, Boolean> breached = new HashMap<>();
    Map<String, String> observed = new HashMap<>();
    Map<String, Long> breachSince = new TreeMap<>();
    long minRemainingMs = Long.MAX_VALUE;
    for (String name : referenced) {
      AutoPauseTrigger trigger = _registry.get(name);
      AutoPauseTriggerConfig tc = config.getTriggers().get(name);
      if (trigger == null || tc == null || tc.getMode() == AutoPauseMode.OFF) {
        continue;
      }
      AutoPauseTrigger.Result result = trigger.evaluate(snapshot, tc);
      observed.put(name, result.getObserved());
      if (!trigger.usesPersistedWindow()) {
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
        breached.put(name, false);
        continue;
      }
      Long since = gapExceeded ? null : prevBreachSince.get(name);
      if (since == null || since > now) {
        since = now;
      }
      breachSince.put(name, since);
      long remaining = tc.getDurationMs() - (now - since);
      if (remaining <= 0) {
        breached.put(name, true);
      } else {
        breached.put(name, false);
        minRemainingMs = Math.min(minRemainingMs, remaining);
      }
    }

    for (AutoPauseRuleConfig rule : config.getRules().values()) {
      if (rule.getMode() == AutoPauseMode.OFF || rule.getTriggers().isEmpty()) {
        continue;
      }
      boolean all = true;
      boolean any = false;
      AutoPauseMode mode = AutoPauseMode.mostConservative(config.getMode(), rule.getMode());
      StringBuilder description = new StringBuilder("rule " + rule.getName() + " (")
          .append(rule.getOperator()).append("):");
      for (String name : rule.getTriggers()) {
        boolean b = breached.getOrDefault(name, false);
        all &= b;
        any |= b;
        if (b) {
          mode = AutoPauseMode.mostConservative(mode, config.getTriggers().get(name).getMode());
          description.append(' ').append(name).append('=').append(observed.get(name));
        }
      }
      boolean fires = rule.getOperator() == AutoPauseRuleConfig.Operator.ALL ? all : any;
      if (fires && mode != AutoPauseMode.OFF) {
        decision._firings.add(new Firing(rule.getName(), mode, description.toString()));
      }
    }

    decision._breachSince = breachSince;
    boolean changed = !breachSince.equals(new TreeMap<>(prevBreachSince));
    // Heartbeat while a window is open so a later controller can tell the gap was short
    if (!breachSince.isEmpty() && now - prevEvaluatedMs >= maxGapMs / 4) {
      changed = true;
    }
    decision._stateChanged = changed;

    // Only poll while a referenced trigger is waiting for its duration to elapse
    if (minRemainingMs != Long.MAX_VALUE && decision._firings.isEmpty()) {
      decision._nextEvalDelayMs = Math.max(1000L, Math.min(minRemainingMs, POLL_INTERVAL_MS));
    }
    return decision;
  }
}
