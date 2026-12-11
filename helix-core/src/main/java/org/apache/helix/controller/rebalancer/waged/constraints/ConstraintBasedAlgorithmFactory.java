package org.apache.helix.controller.rebalancer.waged.constraints;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinPool.ForkJoinWorkerThreadFactory;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;
import org.apache.helix.HelixManagerProperties;
import org.apache.helix.SystemPropertyKeys;
import org.apache.helix.controller.rebalancer.waged.RebalanceAlgorithm;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.util.HelixUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The factory class to create an instance of {@link ConstraintBasedAlgorithm}
 */
public class ConstraintBasedAlgorithmFactory {
  private static final Logger LOG = LoggerFactory.getLogger(ConstraintBasedAlgorithmFactory.class);
  private static final String CONSTRAINT_EVAL_THREAD_PREFIX = "Helix-ConstraintEval-worker-";
  private static final int MIN_PARALLELISM = 2;

  // Shared ForkJoinPool reused across all ConstraintBasedAlgorithm instances
  private static final AtomicReference<ForkJoinPool> SHARED_POOL_REF = new AtomicReference<>();

  /**
   * Custom ForkJoinWorkerThreadFactory that creates threads with meaningful names
   * for better debugging and monitoring.
   */
  private static class NamedForkJoinWorkerThreadFactory implements ForkJoinWorkerThreadFactory {
    private final AtomicInteger threadCounter = new AtomicInteger(0);

    @Override
    public ForkJoinWorkerThread newThread(ForkJoinPool pool) {
      ForkJoinWorkerThread thread = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
      thread.setName(CONSTRAINT_EVAL_THREAD_PREFIX + threadCounter.getAndIncrement());
      return thread;
    }
  }

  private static final Map<String, Float> MODEL = new HashMap<String, Float>() {
    {
      // The default setting
      put(PartitionMovementConstraint.class.getSimpleName(), 2f);
      put(BaselineInfluenceConstraint.class.getSimpleName(), 0.5f);
      put(InstancePartitionsCountConstraint.class.getSimpleName(), 1f);
      put(ResourcePartitionAntiAffinityConstraint.class.getSimpleName(), 1f);
      put(TopStateMaxCapacityUsageInstanceConstraint.class.getSimpleName(), 3f);
      put(MaxCapacityUsageInstanceConstraint.class.getSimpleName(), 6f);
    }
  };
  // The weight for BaselineInfluenceConstraint used when we are forcing a baseline converge. This
  // number, multiplied by the max score returned by BaselineInfluenceConstraint, must be greater
  // than the total maximum sum of all other constraints, in order to overpower other constraints.
  private static final float FORCE_BASELINE_CONVERGE_WEIGHT = 100000f;

  static {
    Properties properties =
        new HelixManagerProperties(SystemPropertyKeys.SOFT_CONSTRAINT_WEIGHTS).getProperties();
    // overwrite the default value with data load from property file
    properties.forEach((constraintName, weight) -> MODEL.put(String.valueOf(constraintName),
        Float.valueOf(String.valueOf(weight))));
  }

  public static RebalanceAlgorithm getInstance(
      Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> preferences) {
    return getInstance(preferences, Collections.emptyMap());
  }

  /**
   * Same as {@link #getInstance(Map)}, with base weights supplied for this algorithm instance only.
   * Keys are soft constraint class simple names, as in soft-constraint-weight.properties; a value
   * replaces the configured base weight before the preference multipliers apply. The shared
   * configured weights are not modified, so instances with different weights can run side by side.
   *
   * @param preferences the global rebalance preferences
   * @param constraintWeightOverrides base weight per soft constraint class simple name
   * @throws IllegalArgumentException if a key does not name a soft constraint this algorithm uses, or
   *         a weight is null, not finite or negative
   */
  public static RebalanceAlgorithm getInstance(
      Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> preferences,
      Map<String, Float> constraintWeightOverrides) {
    List<HardConstraint> hardConstraints =
        ImmutableList.of(new FaultZoneAwareConstraint(), new NodeCapacityConstraint(),
            new ReplicaActivateConstraint(), new NodeMaxPartitionLimitConstraint(),
            new ValidGroupTagConstraint(), new SamePartitionOnInstanceConstraint());

    int evennessPreference = preferences
        .getOrDefault(ClusterConfig.GlobalRebalancePreferenceKey.EVENNESS,
            ClusterConfig.DEFAULT_GLOBAL_REBALANCE_PREFERENCE
                .get(ClusterConfig.GlobalRebalancePreferenceKey.EVENNESS));
    int movementPreference = preferences
        .getOrDefault(ClusterConfig.GlobalRebalancePreferenceKey.LESS_MOVEMENT,
            ClusterConfig.DEFAULT_GLOBAL_REBALANCE_PREFERENCE
                .get(ClusterConfig.GlobalRebalancePreferenceKey.LESS_MOVEMENT));
    boolean forceBaselineConverge = preferences
        .getOrDefault(ClusterConfig.GlobalRebalancePreferenceKey.FORCE_BASELINE_CONVERGE, 0)
        > 0;
    int topStateEvennessPreference = preferences
        .getOrDefault(ClusterConfig.GlobalRebalancePreferenceKey.TOP_STATE_EVENNESS,
            ClusterConfig.DEFAULT_GLOBAL_REBALANCE_PREFERENCE
                .get(ClusterConfig.GlobalRebalancePreferenceKey.TOP_STATE_EVENNESS));

    List<SoftConstraint> softConstraints = ImmutableList
        .of(new PartitionMovementConstraint(), new BaselineInfluenceConstraint(),
            new InstancePartitionsCountConstraint(), new ResourcePartitionAntiAffinityConstraint(),
            new TopStateMaxCapacityUsageInstanceConstraint(),
            new MaxCapacityUsageInstanceConstraint());
    checkWeightOverrides(softConstraints, constraintWeightOverrides);
    Map<SoftConstraint, Float> softConstraintsWithWeight = Maps.toMap(softConstraints, key -> {
      if (key instanceof BaselineInfluenceConstraint && forceBaselineConverge) {
        return FORCE_BASELINE_CONVERGE_WEIGHT;
      }

      String constraintName = key.getClass().getSimpleName();
      float weight = constraintWeightOverrides.getOrDefault(constraintName, MODEL.get(constraintName));
      // Note that BaselineInfluenceConstraint is a constraint that promotes movement for evenness,
      // and is therefore controlled by the evenness preference. Only PartitionMovementConstraint
      // contributes to less movement.
      if (key instanceof PartitionMovementConstraint) {
        return movementPreference * weight;
      }
      // The top state evenness can be weighted on its own, on top of the evenness preference, so
      // that it can outweigh the movement preference without changing the other evenness goals.
      if (key instanceof TopStateMaxCapacityUsageInstanceConstraint) {
        return evennessPreference * topStateEvennessPreference * weight;
      }
      return evennessPreference * weight;
    });

    ForkJoinPool constraintEvaluationPool = getSharedConstraintEvaluationPool();
    return new ConstraintBasedAlgorithm(hardConstraints, softConstraintsWithWeight, constraintEvaluationPool);
  }

  private static void checkWeightOverrides(List<SoftConstraint> softConstraints,
      Map<String, Float> constraintWeightOverrides) {
    Set<String> used = softConstraints.stream().map(c -> c.getClass().getSimpleName())
        .collect(Collectors.toCollection(TreeSet::new));
    for (Map.Entry<String, Float> override : constraintWeightOverrides.entrySet()) {
      if (!used.contains(override.getKey())) {
        throw new IllegalArgumentException(
            "Unknown soft constraint " + override.getKey() + "; the algorithm uses: " + used);
      }
      Float weight = override.getValue();
      if (weight == null || !Float.isFinite(weight) || weight < 0) {
        throw new IllegalArgumentException("Weight of " + override.getKey()
            + " must be a finite number of at least 0, got " + weight);
      }
    }
  }

  /**
   * @return a copy of the configured base weights of the soft constraints, keyed by class simple
   *         name, before the preference multipliers apply
   */
  public static Map<String, Float> getConstraintWeights() {
    return Collections.unmodifiableMap(new HashMap<>(MODEL));
  }

  /**
   * Gets or creates a shared ForkJoinPool for constraint evaluation with controlled parallelism.
   * The parallelism can be configured via system property {@link SystemPropertyKeys#CONSTRAINT_ALGORITHM_PARALLELISM}.
   * The parallelism is capped between {@link #MIN_PARALLELISM} and half of available CPU cores
   * to prevent CPU exhaustion. Default parallelism is set to 1/4 of available cores.
   * The pool is shared across all ConstraintBasedAlgorithm instances to avoid resource waste.
   *
   * @return Shared ForkJoinPool instance for constraint evaluation
   */
  private static ForkJoinPool getSharedConstraintEvaluationPool() {
    ForkJoinPool existing = SHARED_POOL_REF.get();
    if (existing != null && !existing.isShutdown()) {
      return existing;
    }

    synchronized (ConstraintBasedAlgorithmFactory.class) {
      // Double-check after acquiring lock
      existing = SHARED_POOL_REF.get();
      if (existing != null && !existing.isShutdown()) {
        return existing;
      }

      // Calculate bounds based on available CPU cores to prevent CPU exhaustion
      int availableCores = Runtime.getRuntime().availableProcessors();
      int maxParallelism = Math.max(MIN_PARALLELISM, availableCores / 2);
      int defaultParallelism = Math.min(maxParallelism, Math.max(MIN_PARALLELISM, availableCores / 4));

      // Read configured value and clamp it within bounds
      int configuredParallelism = HelixUtil.getSystemPropertyAsInt(
          SystemPropertyKeys.CONSTRAINT_ALGORITHM_PARALLELISM,
          defaultParallelism);
      int finalParallelism = Math.min(maxParallelism, Math.max(MIN_PARALLELISM, configuredParallelism));

      LOG.info("Creating shared constraint evaluation ForkJoinPool. "
              + "Available cores: {}, configured parallelism: {}, final parallelism: {} (min: {}, max: {})",
          availableCores, configuredParallelism, finalParallelism, MIN_PARALLELISM, maxParallelism);

      ForkJoinPool pool = new ForkJoinPool(
          finalParallelism,
          new NamedForkJoinWorkerThreadFactory(),
          null,
          false
      );
      SHARED_POOL_REF.set(pool);
      return pool;
    }
  }
}
