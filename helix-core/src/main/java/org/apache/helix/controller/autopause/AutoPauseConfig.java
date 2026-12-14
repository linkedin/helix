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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.helix.model.ClusterConfig;

/**
 * Parsed view of the auto-pause settings in a {@link ClusterConfig}.
 */
public class AutoPauseConfig {
  private final AutoPauseMode _mode;
  private final Map<String, AutoPauseTriggerConfig> _triggers;
  private final Map<String, AutoPauseRuleConfig> _rules;
  private final List<String> _parseProblems;

  public AutoPauseConfig(AutoPauseMode mode, Map<String, AutoPauseTriggerConfig> triggers,
      Map<String, AutoPauseRuleConfig> rules) {
    this(mode, triggers, rules, new ArrayList<>());
  }

  private AutoPauseConfig(AutoPauseMode mode, Map<String, AutoPauseTriggerConfig> triggers,
      Map<String, AutoPauseRuleConfig> rules, List<String> parseProblems) {
    _mode = mode;
    _triggers = triggers;
    _rules = rules;
    _parseProblems = parseProblems;
  }

  public static AutoPauseConfig from(ClusterConfig clusterConfig) {
    Map<String, AutoPauseTriggerConfig> triggers = new HashMap<>();
    List<String> parseProblems = new ArrayList<>();
    // Sorted so that, if names collide, the kept trigger does not depend on map order
    for (Map.Entry<String, Map<String, String>> e : new TreeMap<>(
        clusterConfig.getAutoPauseDefinitions(false)).entrySet()) {
      // Trigger names are case-insensitive: rules refer to them in upper case
      String name = e.getKey().toUpperCase();
      if (triggers.containsKey(name)) {
        parseProblems.add("Trigger " + e.getKey() + " is ignored: another trigger has the same "
            + "name ignoring case");
        continue;
      }
      triggers.put(name, AutoPauseTriggerConfig.parse(name, e.getValue()));
    }
    Map<String, AutoPauseRuleConfig> rules = new HashMap<>();
    for (Map.Entry<String, Map<String, String>> e : clusterConfig.getAutoPauseDefinitions(true)
        .entrySet()) {
      rules.put(e.getKey(), AutoPauseRuleConfig.parse(e.getKey(), e.getValue()));
    }
    return new AutoPauseConfig(
        AutoPauseMode.parse(clusterConfig.getAutoPauseMode(), AutoPauseMode.OFF), triggers, rules,
        parseProblems);
  }

  /**
   * @return misconfigurations that would make a rule silently never breach: an enabled rule that
   * references a trigger with no AUTO_PAUSE_TRIGGER definition, e.g. because of a typo
   */
  public List<String> getProblems() {
    List<String> problems = new ArrayList<>(_parseProblems);
    for (AutoPauseRuleConfig rule : _rules.values()) {
      if (rule.getMode() == AutoPauseMode.OFF) {
        continue;
      }
      for (String trigger : rule.getTriggers()) {
        if (!_triggers.containsKey(trigger)) {
          problems.add("Rule " + rule.getName() + " references undefined trigger " + trigger);
        }
      }
    }
    Collections.sort(problems);
    return problems;
  }

  public AutoPauseMode getMode() {
    return _mode;
  }

  public Map<String, AutoPauseTriggerConfig> getTriggers() {
    return Collections.unmodifiableMap(_triggers);
  }

  public Map<String, AutoPauseRuleConfig> getRules() {
    return Collections.unmodifiableMap(_rules);
  }
}
