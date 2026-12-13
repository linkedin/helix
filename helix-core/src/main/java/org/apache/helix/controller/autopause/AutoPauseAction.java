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

import java.util.Collection;

import org.apache.helix.HelixManager;

/**
 * What the controller does when an ENFORCE rule fires. Only pausing exists today. Freezing
 * participants or entering a strict maintenance mode can be added as other implementations.
 */
public interface AutoPauseAction {
  enum Result {
    APPLIED,
    ALREADY_PAUSED,
    STALE,
    FAILED
  }
  /**
   * Engages the action. Must be idempotent and must not replace an operator's existing signal.
   * @param reason text recorded with the pause, naming the rule and the observed values
   * @return whether the action was applied, an existing pause was retained, the decision was
   *         stale, or the write failed
   */
  Result engage(HelixManager manager, String reason, Collection<String> firedRules);

  /**
   * Like {@link #engage(HelixManager, String, Collection)}, for a decision made on the controller
   * ZooKeeper session {@code evaluationSession}. An implementation that writes should do so only
   * while that session is still the leader's, so a controller that was deposed in the meantime
   * cannot act. The default ignores the session.
   */
  default Result engage(HelixManager manager, String reason, Collection<String> firedRules,
      String evaluationSession) {
    return engage(manager, reason, firedRules);
  }
}
