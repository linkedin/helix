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

/**
 * Names of the built-in auto-pause triggers, as used in the AUTO_PAUSE_TRIGGER.&lt;name&gt; and
 * AUTO_PAUSE_RULE.&lt;name&gt; ClusterConfig fields.
 */
public final class AutoPauseTriggerNames {
  public static final String DOWN_INSTANCES = "DOWN_INSTANCES";
  public static final String FAST_LOSS = "FAST_LOSS";
  public static final String SESSION_CHURN = "SESSION_CHURN";
  public static final String STUCK_TRANSITIONS = "STUCK_TRANSITIONS";
  public static final String ERROR_PARTITIONS = "ERROR_PARTITIONS";
  public static final String MISSING_TOP_STATE = "MISSING_TOP_STATE";

  private AutoPauseTriggerNames() {
  }
}
