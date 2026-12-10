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

import java.util.Map;

/**
 * Settings of one trigger, read from the ClusterConfig map field AUTO_PAUSE_TRIGGER.&lt;name&gt;:
 * <ul>
 *   <li>type: the kind of trigger, e.g. DOWN_INSTANCES (default: the name). Several triggers
 *       of one type can be defined under different names, each with its own thresholds</li>
 *   <li>mode: OFF | LOG_ONLY | ENFORCE (default OFF)</li>
 *   <li>percent: breach when the observed share is at least this percent</li>
 *   <li>count: breach when the observed number is at least this</li>
 *   <li>durationMs: how long the condition must hold</li>
 *   <li>windowMs: look-back window, used by FAST_LOSS and SESSION_CHURN</li>
 *   <li>minLosses: session losses per instance within windowMs, used by SESSION_CHURN
 *       (default {@value #DEFAULT_MIN_LOSSES}, at most {@value #MAX_MIN_LOSSES})</li>
 * </ul>
 * When both percent and count are set, both must be met.
 */
public class AutoPauseTriggerConfig {
  public static final String TYPE = "type";
  public static final String MODE = "mode";
  public static final String PERCENT = "percent";
  public static final String COUNT = "count";
  public static final String DURATION_MS = "durationMs";
  public static final String WINDOW_MS = "windowMs";
  public static final String MIN_LOSSES = "minLosses";

  public static final int DEFAULT_MIN_LOSSES = 5;
  // ParticipantHistory keeps only its 20 most recent session entries, so a larger value can never
  // be reached.
  public static final int MAX_MIN_LOSSES = 20;

  private final String _name;
  private final String _type;
  private final AutoPauseMode _mode;
  private final double _percent;
  private final int _count;
  private final long _durationMs;
  private final long _windowMs;
  private final int _minLosses;

  public AutoPauseTriggerConfig(String name, AutoPauseMode mode, double percent, int count,
      long durationMs, long windowMs, int minLosses) {
    this(name, name, mode, percent, count, durationMs, windowMs, minLosses);
  }

  public AutoPauseTriggerConfig(String name, String type, AutoPauseMode mode, double percent,
      int count, long durationMs, long windowMs, int minLosses) {
    _name = name;
    _type = type;
    _mode = mode;
    _percent = percent;
    _count = count;
    _durationMs = durationMs;
    _windowMs = windowMs;
    _minLosses = minLosses;
  }

  /**
   * A field that cannot be parsed turns the trigger OFF so a typo can never enforce.
   */
  public static AutoPauseTriggerConfig parse(String name, Map<String, String> fields) {
    String type = name;
    try {
      String rawType = fields.get(TYPE);
      if (rawType != null) {
        type = rawType.trim().toUpperCase();
      }
      AutoPauseMode mode = AutoPauseMode.parse(fields.get(MODE), AutoPauseMode.OFF);
      double percent = fields.containsKey(PERCENT) ? Double.parseDouble(fields.get(PERCENT)) : -1;
      int count = fields.containsKey(COUNT) ? Integer.parseInt(fields.get(COUNT)) : -1;
      long durationMs =
          fields.containsKey(DURATION_MS) ? Long.parseLong(fields.get(DURATION_MS)) : 0L;
      long windowMs = fields.containsKey(WINDOW_MS) ? Long.parseLong(fields.get(WINDOW_MS)) : 0L;
      int minLosses = fields.containsKey(MIN_LOSSES) ? Integer.parseInt(fields.get(MIN_LOSSES))
          : DEFAULT_MIN_LOSSES;
      if (minLosses < 1 || minLosses > MAX_MIN_LOSSES
          || fields.containsKey(PERCENT)
              && (!Double.isFinite(percent) || percent <= 0 || percent > 100)
          || fields.containsKey(COUNT) && count <= 0
          || !fields.containsKey(PERCENT) && !fields.containsKey(COUNT)
          // Leave headroom so adding durations or windows to a timestamp cannot overflow a long
          || durationMs < 0 || durationMs > Long.MAX_VALUE / 3 || windowMs < 0
          || type.isEmpty()
          || ((AutoPauseTriggerNames.FAST_LOSS.equals(type)
              || AutoPauseTriggerNames.SESSION_CHURN.equals(type)) && windowMs == 0)) {
        return new AutoPauseTriggerConfig(name, type, AutoPauseMode.OFF, -1, -1, 0L, 0L,
            DEFAULT_MIN_LOSSES);
      }
      return new AutoPauseTriggerConfig(name, type, mode, percent, count, durationMs, windowMs,
          minLosses);
    } catch (RuntimeException e) {
      // Includes null values, which parse as a NullPointerException
      return new AutoPauseTriggerConfig(name, type, AutoPauseMode.OFF, -1, -1, 0L, 0L,
          DEFAULT_MIN_LOSSES);
    }
  }

  /** @return the name rules refer to this trigger by */
  public String getName() {
    return _name;
  }

  /** @return the kind of trigger that evaluates this config, the name unless set explicitly */
  public String getType() {
    return _type;
  }

  public AutoPauseMode getMode() {
    return _mode;
  }

  /** @return configured percent, or a negative value when not set */
  public double getPercent() {
    return _percent;
  }

  /** @return configured count, or a non-positive value when not set */
  public int getCount() {
    return _count;
  }

  public long getDurationMs() {
    return _durationMs;
  }

  public long getWindowMs() {
    return _windowMs;
  }

  public int getMinLosses() {
    return _minLosses;
  }
}
