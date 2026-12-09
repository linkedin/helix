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
 * A signal that can indicate a dependency failure. Implementations are stateless. Custom
 * triggers can be added to {@link AutoPauseTriggerRegistry}.
 */
public interface AutoPauseTrigger {
  /** Result of evaluating a trigger once. */
  class Result {
    private final boolean _breached;
    private final String _observed;
    private final int _observedCount;
    private final int _totalCount;

    public Result(boolean breached, String observed) {
      this(breached, observed, -1, -1);
    }

    public Result(boolean breached, String observed, int observedCount, int totalCount) {
      _breached = breached;
      _observed = observed;
      _observedCount = observedCount;
      _totalCount = totalCount;
    }

    public boolean isBreached() {
      return _breached;
    }

    /** Human readable observed value, used in the pause reason. */
    public String getObserved() {
      return _observed;
    }

    public int getObservedCount() {
      return _observedCount;
    }

    public int getTotalCount() {
      return _totalCount;
    }
  }

  /** Name used in ClusterConfig, e.g. DOWN_INSTANCES. */
  String name();

  /**
   * @return true if the condition has no durable timestamp, so the detector tracks how long it
   * has held and persists the start of the breach. false if {@link #evaluate} already applies
   * the duration using durable data.
   */
  boolean usesPersistedWindow();

  /** @return true if the trigger reads partition statistics, which cost O(partitions). */
  default boolean requiresPartitionStats() {
    return false;
  }

  /**
   * @return true if the trigger reads per-instance session history, which costs one ZooKeeper
   * read per instance
   */
  default boolean requiresSessionHistory() {
    return false;
  }

  /**
   * For triggers that do not use a persisted window: the time until the condition could first
   * hold if only time passes, so the detector can schedule a follow-up evaluation. Changes in
   * the cluster itself (e.g. an instance going down) already trigger a pipeline run.
   * @return the remaining time in ms, or a negative value if no follow-up is needed
   */
  default long remainingUntilMatureMs(AutoPauseSnapshot snapshot, AutoPauseTriggerConfig config) {
    return -1L;
  }

  /**
   * @return whether the condition currently holds. For triggers that do not use a persisted
   * window the configured durationMs is already applied.
   */
  Result evaluate(AutoPauseSnapshot snapshot, AutoPauseTriggerConfig config);

  /**
   * Whether the underlying condition has cleared, independently of any firing duration.
   */
  default boolean isClear(AutoPauseSnapshot snapshot, AutoPauseTriggerConfig config) {
    return !evaluate(snapshot, config).isBreached();
  }

  /**
   * Progress of a derived firing window, or -1 when no meaningful value is available.
   */
  default double windowProgress(AutoPauseSnapshot snapshot, AutoPauseTriggerConfig config) {
    return evaluate(snapshot, config).isBreached() ? 1.0 : 0.0;
  }
}
