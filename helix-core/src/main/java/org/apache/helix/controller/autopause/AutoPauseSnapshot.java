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

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Inputs for one detector evaluation. All time based facts come from durable cluster data
 * (participant offline history, message read timestamps), so a new controller computes the same
 * values after a restart.
 */
public class AutoPauseSnapshot {
  private final long _nowMs;
  private final int _routableInstances;
  private final int _enabledLiveInstances;
  private final Map<String, Long> _downInstanceSinceMs;
  private final Map<String, Long> _oldestPendingTransitionMs;
  private final int _totalPartitions;
  private final int _errorPartitions;
  private final int _missingTopStatePartitions;
  private final Map<String, List<Long>> _sessionStartTimesMs;
  private final boolean _sessionHistoryAvailable;

  public AutoPauseSnapshot(long nowMs, int routableInstances, int enabledLiveInstances,
      Map<String, Long> downInstanceSinceMs, Map<String, Long> oldestPendingTransitionMs,
      int totalPartitions, int errorPartitions, int missingTopStatePartitions) {
    this(nowMs, routableInstances, enabledLiveInstances, downInstanceSinceMs,
        oldestPendingTransitionMs, totalPartitions, errorPartitions, missingTopStatePartitions,
        null);
  }

  public AutoPauseSnapshot(long nowMs, int routableInstances, int enabledLiveInstances,
      Map<String, Long> downInstanceSinceMs, Map<String, Long> oldestPendingTransitionMs,
      int totalPartitions, int errorPartitions, int missingTopStatePartitions,
      Map<String, List<Long>> sessionStartTimesMs) {
    this(nowMs, routableInstances, enabledLiveInstances, downInstanceSinceMs,
        oldestPendingTransitionMs, totalPartitions, errorPartitions, missingTopStatePartitions,
        sessionStartTimesMs, true);
  }

  public AutoPauseSnapshot(long nowMs, int routableInstances, int enabledLiveInstances,
      Map<String, Long> downInstanceSinceMs, Map<String, Long> oldestPendingTransitionMs,
      int totalPartitions, int errorPartitions, int missingTopStatePartitions,
      Map<String, List<Long>> sessionStartTimesMs, boolean sessionHistoryAvailable) {
    _nowMs = nowMs;
    _routableInstances = routableInstances;
    _enabledLiveInstances = enabledLiveInstances;
    _downInstanceSinceMs =
        downInstanceSinceMs == null ? Collections.emptyMap() : downInstanceSinceMs;
    _oldestPendingTransitionMs =
        oldestPendingTransitionMs == null ? Collections.emptyMap() : oldestPendingTransitionMs;
    _totalPartitions = totalPartitions;
    _errorPartitions = errorPartitions;
    _missingTopStatePartitions = missingTopStatePartitions;
    _sessionStartTimesMs =
        sessionStartTimesMs == null ? Collections.emptyMap() : sessionStartTimesMs;
    _sessionHistoryAvailable = sessionHistoryAvailable;
  }

  public boolean isSessionHistoryAvailable() {
    return _sessionHistoryAvailable;
  }
  /**
   * Per instance, the times its participant recorded a new session (ParticipantHistory). The
   * participant writes these on reconnect, so a write that failed during an outage is missing and
   * the count can be too low.
   */
  public Map<String, List<Long>> getSessionStartTimesMs() {
    return _sessionStartTimesMs;
  }

  public long getNowMs() {
    return _nowMs;
  }

  /** Instances that count toward the cluster size (not swap-in / unknown). */
  public int getRoutableInstances() {
    return _routableInstances;
  }

  public int getEnabledLiveInstances() {
    return _enabledLiveInstances;
  }

  /** Offline instances that cannot take online replicas, with the time each went offline. */
  public Map<String, Long> getDownInstanceSinceMs() {
    return _downInstanceSinceMs;
  }

  /** Live instance to the READ_TIMESTAMP of its oldest pending state transition message. */
  public Map<String, Long> getOldestPendingTransitionMs() {
    return _oldestPendingTransitionMs;
  }

  public int getTotalPartitions() {
    return _totalPartitions;
  }

  public int getErrorPartitions() {
    return _errorPartitions;
  }

  public int getMissingTopStatePartitions() {
    return _missingTopStatePartitions;
  }
}
