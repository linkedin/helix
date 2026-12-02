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
 *   <li>mode: OFF | LOG_ONLY | ENFORCE (default OFF)</li>
 *   <li>percent: breach when the observed share is at least this percent</li>
 *   <li>count: breach when the observed number is at least this</li>
 *   <li>durationMs: how long the condition must hold</li>
 *   <li>windowMs: look-back window, used by FAST_LOSS</li>
 * </ul>
 * When both percent and count are set, both must be met.
 */
public class AutoPauseTriggerConfig {
  public static final String MODE = "mode";
  public static final String PERCENT = "percent";
  public static final String COUNT = "count";
  public static final String DURATION_MS = "durationMs";
  public static final String WINDOW_MS = "windowMs";

  private final String _name;
  private final AutoPauseMode _mode;
  private final double _percent;
  private final int _count;
  private final long _durationMs;
  private final long _windowMs;

  public AutoPauseTriggerConfig(String name, AutoPauseMode mode, double percent, int count,
      long durationMs, long windowMs) {
    _name = name;
    _mode = mode;
    _percent = percent;
    _count = count;
    _durationMs = durationMs;
    _windowMs = windowMs;
  }

  /**
   * A field that cannot be parsed turns the trigger OFF so a typo can never enforce.
   */
  public static AutoPauseTriggerConfig parse(String name, Map<String, String> fields) {
    try {
      AutoPauseMode mode = AutoPauseMode.parse(fields.get(MODE), AutoPauseMode.OFF);
      double percent = fields.containsKey(PERCENT) ? Double.parseDouble(fields.get(PERCENT)) : -1;
      int count = fields.containsKey(COUNT) ? Integer.parseInt(fields.get(COUNT)) : -1;
      long durationMs =
          fields.containsKey(DURATION_MS) ? Long.parseLong(fields.get(DURATION_MS)) : 0L;
      long windowMs = fields.containsKey(WINDOW_MS) ? Long.parseLong(fields.get(WINDOW_MS)) : 0L;
      return new AutoPauseTriggerConfig(name, mode, percent, count, durationMs, windowMs);
    } catch (NumberFormatException e) {
      return new AutoPauseTriggerConfig(name, AutoPauseMode.OFF, -1, -1, 0L, 0L);
    }
  }

  public String getName() {
    return _name;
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
}
