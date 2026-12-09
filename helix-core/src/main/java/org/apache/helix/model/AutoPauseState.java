package org.apache.helix.model;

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

import java.util.HashMap;
import java.util.Map;

import org.apache.helix.HelixProperty;
import org.apache.helix.zookeeper.datamodel.ZNRecord;

/**
 * Persisted state of the controller's auto-pause detector. It lets a new controller or a new
 * leader continue a breach window that started before a restart or leader failover.
 * It is written when state changes and periodically while a persisted breach window is open.
 */
public class AutoPauseState extends HelixProperty {
  public static final String ID = "AUTO_PAUSE_STATE";

  public enum AutoPauseStateProperty {
    LAST_EVALUATED_MS,
    BREACH_SINCE,
    LATCHED_RULES
  }

  public AutoPauseState() {
    super(ID);
  }

  public AutoPauseState(ZNRecord record) {
    super(record);
  }

  /**
   * @return trigger name to the time (ms) its breach started. Never null.
   */
  public Map<String, Long> getBreachSince() {
    Map<String, Long> result = new HashMap<>();
    Map<String, String> raw = _record.getMapField(AutoPauseStateProperty.BREACH_SINCE.name());
    if (raw != null) {
      for (Map.Entry<String, String> e : raw.entrySet()) {
        try {
          result.put(e.getKey(), Long.parseLong(e.getValue()));
        } catch (NumberFormatException ignored) {
          // drop corrupt entry; the window simply restarts
        }
      }
    }
    return result;
  }

  public void setBreachSince(Map<String, Long> breachSince) {
    Map<String, String> raw = new HashMap<>();
    for (Map.Entry<String, Long> e : breachSince.entrySet()) {
      raw.put(e.getKey(), String.valueOf(e.getValue()));
    }
    _record.setMapField(AutoPauseStateProperty.BREACH_SINCE.name(), raw);
  }

  /**
   * @return rule name to the time (ms) its condition first became false, or 0 while it is still
   * true. A latched rule fired a pause and cannot fire again until it is released. Never null.
   */
  public Map<String, Long> getLatchedRules() {
    Map<String, Long> result = new HashMap<>();
    Map<String, String> raw = _record.getMapField(AutoPauseStateProperty.LATCHED_RULES.name());
    if (raw != null) {
      for (Map.Entry<String, String> e : raw.entrySet()) {
        try {
          result.put(e.getKey(), Long.parseLong(e.getValue()));
        } catch (NumberFormatException ex) {
          // a corrupt entry is kept latched until its condition is seen false
          result.put(e.getKey(), 0L);
        }
      }
    }
    return result;
  }

  public void setLatchedRules(Map<String, Long> latched) {
    Map<String, String> raw = new HashMap<>();
    for (Map.Entry<String, Long> e : latched.entrySet()) {
      raw.put(e.getKey(), String.valueOf(e.getValue()));
    }
    _record.setMapField(AutoPauseStateProperty.LATCHED_RULES.name(), raw);
  }

  public long getLastEvaluatedMs() {
    return _record.getLongField(AutoPauseStateProperty.LAST_EVALUATED_MS.name(), 0L);
  }

  public void setLastEvaluatedMs(long timeMs) {
    _record.setLongField(AutoPauseStateProperty.LAST_EVALUATED_MS.name(), timeMs);
  }

  @Override
  public boolean isValid() {
    return true;
  }
}
