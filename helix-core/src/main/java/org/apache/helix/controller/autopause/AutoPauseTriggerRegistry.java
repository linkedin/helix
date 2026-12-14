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
import java.util.concurrent.ConcurrentHashMap;

/**
 * Triggers available to the detector, by name.
 */
public class AutoPauseTriggerRegistry {
  private final Map<String, AutoPauseTrigger> _triggers = new ConcurrentHashMap<>();

  public static AutoPauseTriggerRegistry withBuiltIns() {
    AutoPauseTriggerRegistry registry = new AutoPauseTriggerRegistry();
    registry.register(new BuiltInAutoPauseTriggers.DownInstances());
    registry.register(new BuiltInAutoPauseTriggers.FastLoss());
    registry.register(new BuiltInAutoPauseTriggers.SessionChurn());
    registry.register(new BuiltInAutoPauseTriggers.StuckTransitions());
    registry.register(new BuiltInAutoPauseTriggers.ErrorPartitions());
    registry.register(new BuiltInAutoPauseTriggers.MissingTopState());
    return registry;
  }

  public void register(AutoPauseTrigger trigger) {
    _triggers.put(trigger.name(), trigger);
  }

  public AutoPauseTrigger get(String name) {
    return _triggers.get(name);
  }
}
