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
import java.util.List;
import java.util.Map;

/**
 * A rule combines triggers. The cluster pauses when any rule fires. Read from the ClusterConfig
 * map field AUTO_PAUSE_RULE.&lt;name&gt;:
 * <ul>
 *   <li>mode: OFF | LOG_ONLY | ENFORCE (default OFF)</li>
 *   <li>operator: ALL (every trigger breached) | ANY (at least one), default ALL</li>
 *   <li>triggers: comma separated trigger names</li>
 * </ul>
 */
public class AutoPauseRuleConfig {
  public enum Operator {
    ALL,
    ANY
  }

  public static final String MODE = "mode";
  public static final String OPERATOR = "operator";
  public static final String TRIGGERS = "triggers";

  private final String _name;
  private final AutoPauseMode _mode;
  private final Operator _operator;
  private final List<String> _triggers;

  public AutoPauseRuleConfig(String name, AutoPauseMode mode, Operator operator,
      List<String> triggers) {
    _name = name;
    _mode = mode;
    _operator = operator;
    _triggers = triggers;
  }

  public static AutoPauseRuleConfig parse(String name, Map<String, String> fields) {
    AutoPauseMode mode = AutoPauseMode.parse(fields.get(MODE), AutoPauseMode.OFF);
    Operator operator;
    try {
      String rawOperator = fields.get(OPERATOR);
      operator = rawOperator == null ? Operator.ALL : Operator.valueOf(rawOperator.trim().toUpperCase());
    } catch (IllegalArgumentException e) {
      return new AutoPauseRuleConfig(name, AutoPauseMode.OFF, Operator.ALL, new ArrayList<>());
    }
    List<String> triggers = new ArrayList<>();
    String raw = fields.get(TRIGGERS);
    if (raw != null) {
      for (String trigger : raw.split(",")) {
        // Trigger names are case-insensitive, like mode and operator
        String triggerName = trigger.trim().toUpperCase();
        if (!triggerName.isEmpty()) {
          triggers.add(triggerName);
        }
      }
    }
    return new AutoPauseRuleConfig(name, mode, operator, triggers);
  }

  public String getName() {
    return _name;
  }

  public AutoPauseMode getMode() {
    return _mode;
  }

  public Operator getOperator() {
    return _operator;
  }

  public List<String> getTriggers() {
    return Collections.unmodifiableList(_triggers);
  }
}
