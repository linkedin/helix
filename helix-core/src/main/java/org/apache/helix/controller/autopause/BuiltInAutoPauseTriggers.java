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

import java.util.Locale;

/**
 * Built-in triggers.
 */
public final class BuiltInAutoPauseTriggers {
  public static final String DOWN_INSTANCES = "DOWN_INSTANCES";
  public static final String FAST_LOSS = "FAST_LOSS";
  public static final String STUCK_TRANSITIONS = "STUCK_TRANSITIONS";
  public static final String ERROR_PARTITIONS = "ERROR_PARTITIONS";
  public static final String MISSING_TOP_STATE = "MISSING_TOP_STATE";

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

  static String describe(int observed, int total) {
    return String.format(Locale.ROOT, "%.2f%% (%d/%d)", percent(observed, total), observed, total);
  }

  static long minRemaining(long remaining, long current) {
    return current < 0 ? remaining : Math.min(current, remaining);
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
    public long remainingUntilMatureMs(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      long min = -1L;
      for (long since : s.getDownInstanceSinceMs().values()) {
        long age = s.getNowMs() - since;
        // An offline time equal to now means it is unknown, so it never matures
        if (age > 0 && age < c.getDurationMs()) {
          min = minRemaining(c.getDurationMs() - age, min);
        }
      }
      return min;
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int down = 0;
      for (long since : s.getDownInstanceSinceMs().values()) {
        if (s.getNowMs() - since >= c.getDurationMs()) {
          down++;
        }
      }
      return new Result(exceeds(down, s.getRoutableInstances(), c),
          describe(down, s.getRoutableInstances()));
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
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int lost = 0;
      if (c.getWindowMs() > 0) {
        for (long since : s.getDownInstanceSinceMs().values()) {
          if (s.getNowMs() - since <= c.getWindowMs()) {
            lost++;
          }
        }
      }
      return new Result(c.getWindowMs() > 0 && exceeds(lost, s.getRoutableInstances(), c),
          describe(lost, s.getRoutableInstances()));
    }
  }

  /**
   * Percent of live instances whose oldest pending state transition message is at least
   * durationMs old. Hung transitions are the main sign that a dependency is broken.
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
    public long remainingUntilMatureMs(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      long min = -1L;
      for (long createTime : s.getOldestPendingTransitionMs().values()) {
        long age = s.getNowMs() - createTime;
        if (age < c.getDurationMs()) {
          min = minRemaining(c.getDurationMs() - age, min);
        }
      }
      return min;
    }

    @Override
    public Result evaluate(AutoPauseSnapshot s, AutoPauseTriggerConfig c) {
      int stuck = 0;
      for (long createTime : s.getOldestPendingTransitionMs().values()) {
        if (s.getNowMs() - createTime >= c.getDurationMs()) {
          stuck++;
        }
      }
      return new Result(exceeds(stuck, s.getEnabledLiveInstances(), c),
          describe(stuck, s.getEnabledLiveInstances()));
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
          describe(s.getErrorPartitions(), s.getTotalPartitions()));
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
          describe(s.getMissingTopStatePartitions(), s.getTotalPartitions()));
    }
  }
}
