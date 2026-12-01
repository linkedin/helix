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

import java.util.HashMap;
import java.util.Map;

import org.apache.helix.model.ClusterConfig;

/**
 * Parsed view of the auto-pause settings in a {@link ClusterConfig}.
 */
public class AutoPauseConfig {
  private final AutoPauseMode _mode;
  private final long _suppressUntilMs;
  private final long _maxGapMs;
  private final Map<String, AutoPauseTriggerConfig> _triggers;
  private final Map<String, AutoPauseRuleConfig> _rules;

  public AutoPauseConfig(AutoPauseMode mode, long suppressUntilMs, long maxGapMs,
      Map<String, AutoPauseTriggerConfig> triggers, Map<String, AutoPauseRuleConfig> rules) {
    _mode = mode;
    _suppressUntilMs = suppressUntilMs;
    _maxGapMs = maxGapMs;
    _triggers = triggers;
    _rules = rules;
  }

  public static AutoPauseConfig from(ClusterConfig clusterConfig) {
    Map<String, AutoPauseTriggerConfig> triggers = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> e : clusterConfig.getAutoPauseDefinitions(false)
        .entrySet()) {
      triggers.put(e.getKey(), AutoPauseTriggerConfig.parse(e.getKey(), e.getValue()));
    }
    Map<String, AutoPauseRuleConfig> rules = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> e : clusterConfig.getAutoPauseDefinitions(true)
        .entrySet()) {
      rules.put(e.getKey(), AutoPauseRuleConfig.parse(e.getKey(), e.getValue()));
    }
    return new AutoPauseConfig(
        AutoPauseMode.parse(clusterConfig.getAutoPauseMode(), AutoPauseMode.OFF),
        clusterConfig.getAutoPauseSuppressUntilMs(), clusterConfig.getAutoPauseMaxGapMs(),
        triggers, rules);
  }

  public AutoPauseMode getMode() {
    return _mode;
  }

  public long getSuppressUntilMs() {
    return _suppressUntilMs;
  }

  /** @return configured max evaluation gap, or a non-positive value when not set */
  public long getMaxGapMs() {
    return _maxGapMs;
  }

  public Map<String, AutoPauseTriggerConfig> getTriggers() {
    return _triggers;
  }

  public Map<String, AutoPauseRuleConfig> getRules() {
    return _rules;
  }
}
