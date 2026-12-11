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
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Built-in triggers.
 */
public final class BuiltInAutoPauseTriggers {
  public static final String DOWN_INSTANCES = AutoPauseTriggerNames.DOWN_INSTANCES;
  public static final String FAST_LOSS = AutoPauseTriggerNames.FAST_LOSS;
  public static final String SESSION_CHURN = AutoPauseTriggerNames.SESSION_CHURN;
  public static final String STUCK_TRANSITIONS = AutoPauseTriggerNames.STUCK_TRANSITIONS;
  public static final String ERROR_PARTITIONS = AutoPauseTriggerNames.ERROR_PARTITIONS;
  public static final String MISSING_TOP_STATE = AutoPauseTriggerNames.MISSING_TOP_STATE;

  // The state transition timeout is usually unset, so there is nothing to compare durationMs
  // against. A shorter durationMs would count long but legitimate transitions as stuck.
  public static final long STUCK_MIN_DURATION_MS = 5 * 60 * 1000L;

  /**
   * Participants stamp some times with their own clock. A controller clock running ahead makes
   * those look older than they are, so durations compared against them get this much extra.
   */
  public static final long CLOCK_SKEW_TOLERANCE_MS = 60_000L;

  private BuiltInAutoPauseTriggers() {
  }

  /**
   * @return true when observed/total satisfies the configured percent and count. Both must be
   * met if both are set. Nothing observed never breaches, and a trigger with neither set never
   * breaches.
   */
  static boolean exceeds(int observed, int total, AutoPauseTriggerConfig config) {
    if (observed <= 0 || total <= 0) {
      return false;
    }
    boolean hasPercent = config.getPercent() >= 0;
    boolean hasCount = config.getCount() > 0;
    if (!hasPercent && !hasCount) {
      return false;
    }
    return (!hasPercent || percent(observed, total) >= config.getPercent())
        && (!hasCount || observed >= config.getCount());
  }

  static double percent(int observed, int total) {
    return total <= 0 ? 0.0 : observed * 100.0 / total;
  }

  /** Smallest count whose percent of total satisfies {@link #exceeds}, using the same math. */
  static int minCountForPercent(int total, double percent) {
    int n = (int) Math.ceil(percent * total / 100.0);
    while (n > 1 && percent(n - 1, total) >= percent) {
      n--;
    }
    while (n <= total && percent(n, total) < percent) {
      n++;
    }
    return Math.max(1, n);
  }

  static String describe(int observed, int total) {
    return String.format(Locale.ROOT, "%.2f%% (%d/%d)", percent(observed, total), observed, total);
  }

  /**
   * Instances with a known offline time. Instances that are live but disabled have none, so they
   * can never make DOWN_INSTANCES or FAST_LOSS fire, and must not keep a latch from releasing.
   */
  static int knownDownCount(AutoPauseSnapshot snapshot) {
    int count = 0;
    for (long since : snapshot.getDownInstanceSinceMs().values()) {
      if (since > 0) {
        count++;
      }
    }
    return count;
  }

  /** A zero duration means "immediately", which clock skew cannot make premature. */
  static long skewedDurationMs(long durationMs) {
    return durationMs > 0 ? durationMs + CLOCK_SKEW_TOLERANCE_MS : 0L;
  }

  /** Instances or messages needed to meet the threshold, or -1 if the config has none. */
  static int thresholdCohort(int total, AutoPauseTriggerConfig config) {
    if (total <= 0 || (config.getCount() <= 0 && config.getPercent() < 0)) {
      return -1;
    }
    int count = Math.max(1, config.getCount());
    if (config.getPercent() >= 0) {
      count = Math.max(count, minCountForPercent(total, config.getPercent()));
    }
    return count;
  }

  /**
   * Time until the threshold cohort could first have all matured, or -1 when waiting cannot make
   * the trigger fire: too few candidates exist, and a new one is an event that re-runs the
   * controller anyway.
   */
  static long remainingForCohort(Collection<Long> times, long now, long duration, int total,
      AutoPauseTriggerConfig config) {
    int needed = thresholdCohort(total, config);
    if (needed < 0) {
      return -1L;
    }
    List<Long> valid = new ArrayList<>();
    for (long time : times) {
      if (time > 0 && time <= now) {
        valid.add(time);
      }
    }
    if (valid.size() < needed) {
      return -1L;
    }
    Collections.sort(valid);
    long remaining = duration - (now - valid.get(needed - 1));
    return remaining > 0 ? remaining : -1L;
  }

  static double durationProgress(Collection<Long> times, long now, long duration,
      int total, AutoPauseTriggerConfig config) {
    int count = thresholdCohort(total, config);
    if (count < 0) {
      return -1.0;
    }
    if (times.size() < count) {
      return 0.0;
    }
    List<Long> sorted = new ArrayList<>(times);
    Collections.sort(sorted);
    if (duration <= 0) {
      return 1.0;
    }
    long age = now - sorted.get(count - 1);
    return Math.max(0.0, Math.min(1.0, (double) age / duration));
  }

  /** Percent of instances that have been offline for at least durationMs. */
  public static class DownInstances implements AutoPauseTrigger {
    @Override
    public String name() {
      return DOWN_INSTANCES;
    }

    @Override
    public boolean usesPersistedWindow() {
      return false;
    }

    @Override
    public boolean isClear(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return !exceeds(knownDownCount(s), s.getRoutableInstances(), c);
    }

    @Override
    public double windowProgress(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      List<Long> known = new ArrayList<>();
      for (long since : s.getDownInstanceSinceMs().values()) {
        if (since > 0) {
          known.add(since);
        }
      }
      return durationProgress(known, s.getNowMs(),
          skewedDurationMs(c.getDurationMs()), s.getRoutableInstances(), c);
    }

    @Override
    public long remainingUntilMatureMs(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return remainingForCohort(s.getDownInstanceSinceMs().values(), s.getNowMs(),
          skewedDurationMs(c.getDurationMs()), s.getRoutableInstances(), c);
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int down = 0;
      for (long since : s.getDownInstanceSinceMs().values()) {
        if (since > 0 && s.getNowMs() - since >= skewedDurationMs(c.getDurationMs())) {
          down++;
        }
      }
      return new Result(exceeds(down, s.getRoutableInstances(), c),
          describe(down, s.getRoutableInstances()), down, s.getRoutableInstances());
    }
  }

  /** Instances that went offline within the last windowMs and are still offline. */
  public static class FastLoss implements AutoPauseTrigger {
    @Override
    public String name() {
      return FAST_LOSS;
    }

    @Override
    public boolean usesPersistedWindow() {
      return false;
    }

    @Override
    public boolean isClear(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return !exceeds(knownDownCount(s), s.getRoutableInstances(), c);
    }

    @Override
    public double windowProgress(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return -1.0;
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int lost = 0;
      if (c.getWindowMs() > 0) {
        for (long since : s.getDownInstanceSinceMs().values()) {
          if (since > 0 && since <= s.getNowMs() && s.getNowMs() - since <= c.getWindowMs()) {
            lost++;
          }
        }
      }
      return new Result(c.getWindowMs() > 0 && exceeds(lost, s.getRoutableInstances(), c),
          describe(lost, s.getRoutableInstances()), lost, s.getRoutableInstances());
    }
  }

  /**
   * Percent of live instances whose oldest pending state transition message is at least
   * durationMs old (raised to {@link #STUCK_MIN_DURATION_MS} if lower). Hung transitions are the
   * main sign that a dependency is broken.
   */
  public static class StuckTransitions implements AutoPauseTrigger {
    @Override
    public String name() {
      return STUCK_TRANSITIONS;
    }

    @Override
    public boolean usesPersistedWindow() {
      return false;
    }

    @Override
    public boolean isClear(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return !exceeds(s.getOldestPendingTransitionMs().size(), s.getEnabledLiveInstances(), c);
    }

    private static long effectiveDurationMs(AutoPauseTriggerConfig c) {
      return Math.max(c.getDurationMs(), STUCK_MIN_DURATION_MS) + CLOCK_SKEW_TOLERANCE_MS;
    }

    @Override
    public double windowProgress(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return durationProgress(s.getOldestPendingTransitionMs().values(), s.getNowMs(),
          effectiveDurationMs(c), s.getEnabledLiveInstances(), c);
    }

    @Override
    public long remainingUntilMatureMs(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return remainingForCohort(s.getOldestPendingTransitionMs().values(), s.getNowMs(),
          effectiveDurationMs(c), s.getEnabledLiveInstances(), c);
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int stuck = 0;
      long duration = effectiveDurationMs(c);
      for (long readTime : s.getOldestPendingTransitionMs().values()) {
        if (s.getNowMs() - readTime >= duration) {
          stuck++;
        }
      }
      return new Result(exceeds(stuck, s.getEnabledLiveInstances(), c),
          describe(stuck, s.getEnabledLiveInstances()), stuck, s.getEnabledLiveInstances());
    }
  }

  /**
   * Percent of instances with at least minLosses new sessions within windowMs, whether or not they
   * are online now. It targets flapping, where instances lose and regain sessions without staying
   * offline long enough for DOWN_INSTANCES. The data is best-effort, see
   * {@link AutoPauseSnapshot#getSessionStartTimesMs()}.
   */
  public static class SessionChurn implements AutoPauseTrigger {
    @Override
    public String name() {
      return SESSION_CHURN;
    }

    @Override
    public boolean usesPersistedWindow() {
      return false;
    }

    @Override
    public boolean requiresSessionHistory() {
      return true;
    }

    @Override
    public double windowProgress(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return -1.0;
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int churning = 0;
      if (c.getWindowMs() > 0) {
        for (List<Long> starts : s.getSessionStartTimesMs().values()) {
          int inWindow = 0;
          for (long start : starts) {
            if (start > 0 && start <= s.getNowMs() && s.getNowMs() - start <= c.getWindowMs()) {
              inWindow++;
            }
          }
          if (inWindow >= c.getMinLosses()) {
            churning++;
          }
        }
      }
      return new Result(c.getWindowMs() > 0 && exceeds(churning, s.getRoutableInstances(), c),
          describe(churning, s.getRoutableInstances()), churning, s.getRoutableInstances());
    }
  }

  /** Percent of partitions with a replica in ERROR. */
  public static class ErrorPartitions implements AutoPauseTrigger {
    @Override
    public String name() {
      return ERROR_PARTITIONS;
    }

    @Override
    public boolean usesPersistedWindow() {
      return true;
    }

    @Override
    public boolean requiresPartitionStats() {
      return true;
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return new Result(exceeds(s.getErrorPartitions(), s.getTotalPartitions(), c),
          describe(s.getErrorPartitions(), s.getTotalPartitions()), s.getErrorPartitions(),
          s.getTotalPartitions());
    }
  }

  /** Percent of partitions without a top state replica (master/leader). */
  public static class MissingTopState implements AutoPauseTrigger {
    @Override
    public String name() {
      return MISSING_TOP_STATE;
    }

    @Override
    public boolean usesPersistedWindow() {
      return true;
    }

    @Override
    public boolean requiresPartitionStats() {
      return true;
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      return new Result(exceeds(s.getMissingTopStatePartitions(), s.getTotalPartitions(), c),
          describe(s.getMissingTopStatePartitions(), s.getTotalPartitions()),
          s.getMissingTopStatePartitions(), s.getTotalPartitions());
    }
  }
}
