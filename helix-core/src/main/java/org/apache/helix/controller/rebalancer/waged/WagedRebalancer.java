package org.apache.helix.controller.rebalancer.waged;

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

import com.google.common.collect.ImmutableList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import org.apache.helix.HelixDefinedState;
import org.apache.helix.HelixManager;
import org.apache.helix.HelixRebalanceException;
import org.apache.helix.constants.InstanceConstants;
import org.apache.helix.controller.changedetector.ResourceChangeDetector;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.rebalancer.DelayedAutoRebalancer;
import org.apache.helix.controller.rebalancer.StatefulRebalancer;
import org.apache.helix.controller.rebalancer.internal.MappingCalculator;
import org.apache.helix.controller.rebalancer.util.DelayedRebalanceUtil;
import org.apache.helix.controller.rebalancer.util.WagedRebalanceUtil;
import org.apache.helix.controller.rebalancer.util.WagedValidationUtil;
import org.apache.helix.controller.rebalancer.waged.constraints.ConstraintBasedAlgorithm;
import org.apache.helix.controller.rebalancer.waged.constraints.ConstraintBasedAlgorithmFactory;
import org.apache.helix.controller.rebalancer.waged.constraints.HardConstraint;
import org.apache.helix.controller.rebalancer.waged.model.AssignableNode;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModel;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModelProvider;
import org.apache.helix.controller.rebalancer.waged.model.OptimalAssignment;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.Partition;
import org.apache.helix.model.Resource;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.monitoring.mbeans.ClusterStatusMonitor;
import org.apache.helix.monitoring.metrics.MetricCollector;
import org.apache.helix.monitoring.metrics.WagedRebalancerMetricCollector;
import org.apache.helix.monitoring.metrics.model.CountMetric;
import org.apache.helix.monitoring.metrics.model.LatencyMetric;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Weight-Aware Globally-Even Distribute Rebalancer.
 * @see <a
 *      href="https://github.com/apache/helix/wiki/Weight-Aware-Globally-Even-Distribute-Rebalancer">
 *      Design Document
 *      </a>
 */
public class WagedRebalancer implements StatefulRebalancer<ResourceControllerDataProvider> {
  private static final Logger LOG = LoggerFactory.getLogger(WagedRebalancer.class);

  // To identify if the preference has been configured or not.
  private static final Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer>
      NOT_CONFIGURED_PREFERENCE = ImmutableMap
      .of(ClusterConfig.GlobalRebalancePreferenceKey.EVENNESS, -1,
          ClusterConfig.GlobalRebalancePreferenceKey.LESS_MOVEMENT, -1);
  // These failure types should be propagated to caller of computeNewIdealStates()
  private static final List<HelixRebalanceException.Type> FAILURE_TYPES_TO_PROPAGATE =
      ImmutableList.of(HelixRebalanceException.Type.INVALID_REBALANCER_STATUS, HelixRebalanceException.Type.UNKNOWN_FAILURE);

  private final HelixManager _manager;
  private final MappingCalculator<ResourceControllerDataProvider> _mappingCalculator;
  private final AssignmentMetadataStore _assignmentMetadataStore;

  private final MetricCollector _metricCollector;
  private final CountMetric _rebalanceFailureCount;
  private final LatencyMetric _writeLatency;
  private final CountMetric _emergencyRebalanceCounter;
  private final LatencyMetric _emergencyRebalanceLatency;
  private final CountMetric _rebalanceOverwriteCounter;
  private final LatencyMetric _rebalanceOverwriteLatency;
  private final AssignmentManager _assignmentManager;
  private final PartialRebalanceRunner _partialRebalanceRunner;
  private final GlobalRebalanceRunner _globalRebalanceRunner;
  private final StuckPlanReseeder _stuckPlanReseeder;

  // Note, the rebalance algorithm field is mutable so it should not be directly referred except for
  // the public method computeNewIdealStates.
  private RebalanceAlgorithm _rebalanceAlgorithm;
  private Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> _preference = NOT_CONFIGURED_PREFERENCE;

  // Rebalancer-domain per-FailureCategory and per-HardConstraint counters. Pre-resolved at
  // construction so the failure-reporting hot paths don't repeatedly look them up by name.
  // ClusterStatusMonitor mirrors the same counts onto its own MBean for cluster-level dashboards.
  private final EnumMap<HelixRebalanceException.FailureCategory, CountMetric>
      _failureCategoryMetrics;
  private final EnumMap<HardConstraint.Type, CountMetric> _hardConstraintFailureMetrics;

  // Mirror of WAGED failure-category counters onto the ClusterStatusMonitor so cluster-level
  // dashboards see the same signal. May be null when WagedRebalancer is used outside the
  // pipeline (e.g. ReadOnlyWagedRebalancer for the REST partitionAssignment API).
  private volatile ClusterStatusMonitor _clusterStatusMonitor;
  // The isolation reporting generation of the calculation running on this thread, so the
  // algorithm's callbacks report with the generation of the pipeline that started it.
  private final ThreadLocal<Long> _isolationGeneration = new ThreadLocal<>();
  private final AtomicBoolean _servingComputationFailed = new AtomicBoolean(false);
  private final AtomicBoolean _baselineComputationFailed = new AtomicBoolean(false);
  private final AtomicReference<HelixRebalanceException.FailureCategory>
      _servingFailureCategory = new AtomicReference<>();
  // Whether the last run fell back and why, published together so a reader never sees one
  // without the other.
  private volatile LastRun _lastRun = LastRun.CLEAN;
  // Set once a partial run has finished, so a new leader does not report its default flags as health.
  private volatile boolean _servingOutcomeKnown;
  // Deduplicates sole-copy retention WARN logs across consecutive pipeline runs while unchanged.
  private volatile Set<String> _lastLoggedRetainedPartitions = Collections.emptySet();

  private static AssignmentMetadataStore constructAssignmentStore(String metadataStoreAddrs,
      String clusterName) {
    if (metadataStoreAddrs != null && clusterName != null) {
      return new AssignmentMetadataStore(metadataStoreAddrs, clusterName);
    }
    return null;
  }

  public WagedRebalancer(HelixManager helixManager) {
    this(helixManager == null ? null
            : constructAssignmentStore(helixManager.getMetadataStoreConnectionString(),
                helixManager.getClusterName()),
        // Construct a per-instance algorithm rather than sharing a static singleton across
        // WagedRebalancers, so the per-cluster hard-constraint failure reporter installed via
        // setClusterStatusMonitor() does not race when multiple controllers coexist in the JVM.
        // The shared ForkJoinPool inside the factory is still reused.
        ConstraintBasedAlgorithmFactory.getInstance(
            ClusterConfig.DEFAULT_GLOBAL_REBALANCE_PREFERENCE),
        // Use DelayedAutoRebalancer as the mapping calculator for the final assignment output.
        // Mapping calculator will translate the best possible assignment into the applicable state
        // mapping based on the current states.
        // TODO abstract and separate the main mapping calculator logic from DelayedAutoRebalancer
        new DelayedAutoRebalancer(),
        // Helix Manager is required for the rebalancer scheduler
        helixManager,
        // If HelixManager is null, we just pass in a non-functioning WagedRebalancerMetricCollector
        // that will not be registered to MBean.
        // This is to handle two cases: 1. HelixManager is null for non-testing cases. In this case,
        // WagedRebalancer will not read/write to metadata store and just use CurrentState-based
        // rebalancing. 2. Tests that require instrumenting the rebalancer for verifying whether the
        // cluster has converged.
        helixManager == null ? new WagedRebalancerMetricCollector()
            : new WagedRebalancerMetricCollector(helixManager.getClusterName()),
        ClusterConfig.DEFAULT_GLOBAL_REBALANCE_ASYNC_MODE_ENABLED,
        ClusterConfig.DEFAULT_PARTIAL_REBALANCE_ASYNC_MODE_ENABLED);
    _preference = ImmutableMap.copyOf(ClusterConfig.DEFAULT_GLOBAL_REBALANCE_PREFERENCE);
  }

  /**
   * This constructor will use null for HelixManager. With null HelixManager, the rebalancer will
   * not schedule for a future delayed rebalance.
   * @param assignmentMetadataStore
   * @param algorithm
   * @param metricCollectorOptional
   */
  protected WagedRebalancer(AssignmentMetadataStore assignmentMetadataStore,
      RebalanceAlgorithm algorithm, Optional<MetricCollector> metricCollectorOptional) {
    this(assignmentMetadataStore, algorithm, new DelayedAutoRebalancer(), null,
        // If metricCollector is not provided, instantiate a version that does not register metrics
        // in order to allow rebalancer to proceed
        metricCollectorOptional.orElse(new WagedRebalancerMetricCollector()),
        false, false);
  }

  private WagedRebalancer(AssignmentMetadataStore assignmentMetadataStore,
      RebalanceAlgorithm algorithm, MappingCalculator mappingCalculator, HelixManager manager,
      MetricCollector metricCollector, boolean isAsyncGlobalRebalanceEnabled,
      boolean isAsyncPartialRebalanceEnabled) {
    if (assignmentMetadataStore == null) {
      LOG.warn("Assignment Metadata Store is not configured properly."
          + " The rebalancer will not access the assignment store during the rebalance.");
    }
    _assignmentMetadataStore = assignmentMetadataStore;
    _rebalanceAlgorithm = algorithm;
    _mappingCalculator = mappingCalculator;
    if (manager == null) {
      LOG.warn("HelixManager is not provided. The rebalancer is not going to schedule for a future "
          + "rebalance even when delayed rebalance is enabled.");
    }
    _manager = manager;

    _metricCollector = metricCollector;
    _rebalanceFailureCount = _metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.RebalanceFailureCounter.name(),
        CountMetric.class);
    _emergencyRebalanceCounter = _metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.EmergencyRebalanceCounter.name(), CountMetric.class);
    _emergencyRebalanceLatency = _metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.EmergencyRebalanceLatencyGauge.name(),
        LatencyMetric.class);
    _rebalanceOverwriteCounter = _metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.RebalanceOverwriteCounter.name(), CountMetric.class);
    _rebalanceOverwriteLatency = _metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.RebalanceOverwriteLatencyGauge.name(),
        LatencyMetric.class);
    _writeLatency = _metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.StateWriteLatencyGauge.name(),
        LatencyMetric.class);
    _assignmentManager = new AssignmentManager(_metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.StateReadLatencyGauge.name(),
        LatencyMetric.class));

    _failureCategoryMetrics = new EnumMap<>(HelixRebalanceException.FailureCategory.class);
    for (HelixRebalanceException.FailureCategory category :
        HelixRebalanceException.FailureCategory.values()) {
      _failureCategoryMetrics.put(category, _metricCollector.getMetric(
          failureCategoryMetricName(category).name(), CountMetric.class));
    }
    _hardConstraintFailureMetrics = new EnumMap<>(HardConstraint.Type.class);
    for (HardConstraint.Type type : HardConstraint.Type.values()) {
      _hardConstraintFailureMetrics.put(type, _metricCollector.getMetric(
          hardConstraintMetricName(type).name(), CountMetric.class));
    }

    _partialRebalanceRunner = new PartialRebalanceRunner(_assignmentManager, assignmentMetadataStore, metricCollector,
        this::reportAsyncFailure, this::reportPartialRebalanceSuccess, isAsyncPartialRebalanceEnabled);
    _globalRebalanceRunner = new GlobalRebalanceRunner(_assignmentManager, assignmentMetadataStore, metricCollector,
        _writeLatency, this::reportBaselineAsyncFailure, this::reportBaselineComputeStatus,
        isAsyncGlobalRebalanceEnabled);
    _stuckPlanReseeder = new StuckPlanReseeder(assignmentMetadataStore, _globalRebalanceRunner,
        manager, this::reportStuckPlanReseed, this::reportStuckPlanReseedHeldOff);
  }

  /**
   * Map a FailureCategory to its WagedRebalancerMetricNames enum value. Adding a new
   * FailureCategory requires adding a matching WagedRebalancerMetricNames entry and the case below.
   */
  private static WagedRebalancerMetricCollector.WagedRebalancerMetricNames
      failureCategoryMetricName(HelixRebalanceException.FailureCategory category) {
    switch (category) {
      case CAPACITY_DEFICIT:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryCapacityDeficitCounter;
      case NO_CANDIDATE_NODE:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryNoCandidateNodeCounter;
      case INVALID_RESOURCE_CONFIG:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryInvalidResourceConfigCounter;
      case INVALID_CLUSTER_CONFIG:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryInvalidClusterConfigCounter;
      case METADATA_STORE_IO:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryMetadataStoreIoCounter;
      case ALGORITHM_INTERNAL:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryAlgorithmInternalCounter;
      case ASYNC_EXECUTION:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryAsyncExecutionCounter;
      case UNKNOWN:
      default:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.FailureCategoryUnknownCounter;
    }
  }

  /**
   * Map a HardConstraint.Type to its WagedRebalancerMetricNames enum value.
   */
  private static WagedRebalancerMetricCollector.WagedRebalancerMetricNames
      hardConstraintMetricName(HardConstraint.Type type) {
    switch (type) {
      case FAULT_ZONE:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintFaultZoneFailureCounter;
      case NODE_CAPACITY:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintNodeCapacityFailureCounter;
      case NODE_MAX_PARTITION_LIMIT:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintNodeMaxPartitionLimitFailureCounter;
      case REPLICA_ACTIVATE:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintReplicaActivateFailureCounter;
      case SAME_PARTITION_ON_INSTANCE:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintSamePartitionOnInstanceFailureCounter;
      case VALID_GROUP_TAG:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintValidGroupTagFailureCounter;
      case UNKNOWN:
      default:
        return WagedRebalancerMetricCollector.WagedRebalancerMetricNames.HardConstraintUnknownFailureCounter;
    }
  }

  /**
   * Attach the cluster-level status monitor so per-FailureCategory and per-HardConstraint counters
   * get mirrored from the WagedRebalancerMetricCollector (Rebalancer JMX domain) onto
   * ClusterStatusMonitor (ClusterStatus JMX domain). Also installs the per-HardConstraint reporter
   * on the algorithm. Safe to call multiple times; subsequent calls replace the reference. May be
   * null when WAGED is used outside the controller pipeline (e.g. ReadOnlyWagedRebalancer).
   */
  public void setClusterStatusMonitor(ClusterStatusMonitor clusterStatusMonitor) {
    _clusterStatusMonitor = clusterStatusMonitor;
    installHardConstraintFailureReporter(_rebalanceAlgorithm);
  }

  /**
   * Install a per-HardConstraint failure reporter on the algorithm. No-op for algorithm
   * implementations that are not ConstraintBasedAlgorithm. Called both when the monitor is
   * attached and when the algorithm is replaced via updateRebalancePreference.
   */
  private void installHardConstraintFailureReporter(RebalanceAlgorithm algorithm) {
    if (algorithm instanceof ConstraintBasedAlgorithm) {
      ((ConstraintBasedAlgorithm) algorithm).setHardConstraintFailureReporter(
          this::reportHardConstraintFailure);
      ((ConstraintBasedAlgorithm) algorithm).setBlockingSnapshotReporter(
          this::reportHardConstraintBlockingSnapshot);
      ((ConstraintBasedAlgorithm) algorithm).setContainedFailureReporter(
          this::reportContainedFailure);
      ((ConstraintBasedAlgorithm) algorithm).setShareBlocksReporter(this::reportShareBlocks);
    }
  }

  /**
   * Increment the per-FailureCategory counter on both the Rebalancer-domain
   * WagedRebalancerMetricCollector and the ClusterStatus-domain ClusterStatusMonitor (when
   * attached). Null-tolerant for ReadOnlyWagedRebalancer / unit-test cases.
   */
  protected void reportFailureCategory(HelixRebalanceException ex) {
    HelixRebalanceException.FailureCategory category = ex.getFailureCategory();
    _failureCategoryMetrics.get(category).increment(1L);
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.reportWagedFailureByCategory(category);
    }
  }

  /**
   * Increment the per-HardConstraint counter on both MBeans. Called once per distinct constraint
   * type that contributed to a partition's failure to find any eligible node.
   */
  void reportHardConstraintFailure(HardConstraint.Type type) {
    _hardConstraintFailureMetrics.get(type).increment(1L);
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.reportWagedHardConstraintFailure(type);
    }
  }

  /**
   * Publish the reversible per-run "currently blocking" snapshot onto ClusterStatusMonitor: for each
   * HardConstraint.Type, set its blocking gauge to 1 if it blocked placement in the most recent WAGED
   * computation, 0 otherwise. An empty set (a clean run) resets every gauge to 0, so the signal tells
   * a transient blip apart from a persistent failure by value.
   *
   * <p>Scoped to the serving phases: PARTIAL and EMERGENCY. Both produce the assignment that is
   * actually persisted and served, so both own these gauges. Crucially they do not race: within a
   * pass emergency runs first and, when it fails, throws before partial is reached -- so partial does
   * not run, making emergency the sole serving writer exactly when it is the phase that failed (and
   * its per-reason attribution would otherwise be lost). GLOBAL_BASELINE and DELAYED_REBALANCE_OVERWRITES
   * snapshots are intentionally dropped here: baseline has its own reversible gauge
   * ({@link ClusterStatusMonitor#updateWagedBaselineComputeFailing}) and runs concurrently with partial
   * on a separate executor (so without this gate a baseline run would clobber the serving gauges -- the
   * masking the per-reason gauges are meant to avoid), and the delayed-overwrite branch is a temporary,
   * non-persisted top-up that surfaces via WagedFallbackInUseGauge. Null-tolerant.
   */
  void reportHardConstraintBlockingSnapshot(ClusterModel.RebalanceScopeType scope,
      Set<HardConstraint.Type> currentlyBlocking) {
    if (scope != ClusterModel.RebalanceScopeType.PARTIAL
        && scope != ClusterModel.RebalanceScopeType.EMERGENCY) {
      return;
    }
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.updateWagedHardConstraintBlocking(currentlyBlocking);
    }
  }

  /**
   * Full failure reporting for the partial (serving) async runner: ticks RebalanceFailureCounter
   * plus both the Rebalancer-domain and ClusterStatus-domain per-FailureCategory counters, and
   * lights the reversible serving rollup gauge (via reportFailureCategory). Used when the async
   * partial runner catches an exception that the synchronous catch never sees.
   */
  void reportAsyncFailure(HelixRebalanceException ex) {
    _rebalanceFailureCount.increment(1L);
    reportFailureCategory(ex);
    _servingFailureCategory.set(ex.getFailureCategory());
    _servingOutcomeKnown = true;
    _servingComputationFailed.set(true);
  }

  /**
   * Counter-only failure reporting for the Baseline (global) async runner. Ticks
   * RebalanceFailureCounter, the per-FailureCategory counters on both MBeans, and the monotonic
   * customer/internal rollup counters -- but does NOT light the reversible serving rollup gauges,
   * which are owned by the partial phase (serving can be healthy while the baseline is stale). The
   * Baseline phase's reversible signal is the separate WagedBaselineComputeFailingGauge, driven by
   * {@link #reportBaselineComputeStatus}.
   */
  void reportBaselineAsyncFailure(HelixRebalanceException ex) {
    _rebalanceFailureCount.increment(1L);
    HelixRebalanceException.FailureCategory category = ex.getFailureCategory();
    _failureCategoryMetrics.get(category).increment(1L);
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.incrementWagedFailureCategoryCount(category);
    }
  }

  /**
   * Counts a failure instance tag isolation contained in the per-FailureCategory counters, the way
   * the default mode counts it when the whole calculation fails. The calculation succeeded, so it
   * ticks neither RebalanceFailureCounter nor the reversible serving gauges. Like every isolation
   * report it carries the generation of the pipeline that started the calculation.
   */
  void reportContainedFailure(HelixRebalanceException.FailureCategory category) {
    Long generation = _isolationGeneration.get();
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (generation != null && monitor != null
        && monitor.countWagedContainedFailure(generation, category)) {
      _failureCategoryMetrics.get(category).increment(1L);
    }
  }

  void reportShareBlocks(int blocks) {
    Long generation = _isolationGeneration.get();
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (generation != null && monitor != null) {
      monitor.updateWagedInstanceTagIsolationShareBlocks(generation, blocks);
    }
  }

  /**
   * Drive the reversible WagedBaselineComputeFailingGauge from the Baseline phase outcome: clear it
   * when a Baseline computation succeeds, set it when one fails. Owned exclusively by the
   * GLOBAL_BASELINE phase, so it is reversible regardless of async mode. Null-tolerant.
   */
  void reportBaselineComputeStatus(boolean clean) {
    _baselineComputationFailed.set(!clean);
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.updateWagedBaselineComputeFailing(!clean);
    }
  }

  /**
   * Drive the reversible WagedRebalanceOverwriteFailingGauge from the delayed-rebalance-overwrite
   * phase outcome: clear it when the overwrite computation succeeds or is not needed, set it when one
   * fails. Owned exclusively by the DELAYED_REBALANCE_OVERWRITES phase -- this is the only reversible
   * signal for that phase, which otherwise shares WagedFallbackInUseGauge with emergency.
   * Null-tolerant.
   */
  void reportOverwriteComputeStatus(boolean clean) {
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.updateWagedRebalanceOverwriteFailing(!clean);
    }
  }

  // Adds the partitions a stuck-plan reset rewrote to WagedStuckPlanReseedPartitionCounter.
  void reportStuckPlanReseed(int partitions) {
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.countWagedStuckPlanReseedPartitions(partitions);
    }
  }

  // Drives WagedStuckPlanReseedHeldOffGauge.
  void reportStuckPlanReseedHeldOff(boolean heldOff) {
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.updateWagedStuckPlanReseedHeldOff(heldOff);
    }
  }

  /**
   * Reset the reversible serving rollup gauges when the partial (serving) computation succeeds. The
   * per-reason serving blocking gauges already reset via the empty snapshot; this clears the
   * customer/internal rollup that {@link #reportAsyncFailure} sets on a partial failure. Driving the
   * reset from the partial outcome -- not the synchronous fallback path -- is what makes the rollup
   * reversible under async mode, where partial failures never reach the synchronous catch.
   * Null-tolerant.
   */
  void reportPartialRebalanceSuccess() {
    _servingComputationFailed.set(false);
    _servingFailureCategory.set(null);
    _servingOutcomeKnown = true;
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.resetWagedFailureRollupGauges();
    }
  }

  /**
   * Starts this pipeline's instance tag isolation reporting, and with isolation on wraps the
   * algorithm so every scope the pipeline calculates, its asynchronous ones included, reports what
   * isolation skipped with the generation the pipeline started with.
   */
  private RebalanceAlgorithm withIsolationReporting(ResourceControllerDataProvider clusterData,
      Set<String> resources) {
    RebalanceAlgorithm algorithm = _rebalanceAlgorithm;
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor == null) {
      return algorithm;
    }
    ClusterConfig clusterConfig = clusterData.getClusterConfig();
    boolean enabled = clusterConfig != null && clusterConfig.isWagedInstanceTagIsolationEnabled()
        && !clusterConfig.isWagedBestEffortPlacementEnabled();
    long generation = monitor.configureWagedInstanceTagIsolation(enabled, resources);
    if (!enabled) {
      return algorithm;
    }
    return new RebalanceAlgorithm() {
      @Override
      public OptimalAssignment calculate(ClusterModel clusterModel)
          throws HelixRebalanceException {
        _isolationGeneration.set(generation);
        try {
          return algorithm.calculate(clusterModel);
        } finally {
          _isolationGeneration.remove();
        }
      }

      @Override
      public String getName() {
        return algorithm.getName();
      }

      @Override
      public void onAssignmentComputed(ClusterModel.RebalanceScopeType scope,
          Set<String> evaluatedResources, Set<String> skippedResources) {
        algorithm.onAssignmentComputed(scope, evaluatedResources, skippedResources);
        monitor.updateWagedInstanceTagIsolationSkippedResources(generation, scope,
            skippedResources);
      }
    };
  }

  // Update the global rebalance mode to be asynchronous or synchronous
  public void setGlobalRebalanceAsyncMode(boolean isAsyncGlobalRebalanceEnabled) {
    _globalRebalanceRunner.setGlobalRebalanceAsyncMode(isAsyncGlobalRebalanceEnabled);
  }

  // Update the partial rebalance mode to be asynchronous or synchronous
  public void setPartialRebalanceAsyncMode(boolean isAsyncPartialRebalanceEnabled) {
    _partialRebalanceRunner.setPartialRebalanceAsyncMode(isAsyncPartialRebalanceEnabled);
  }

  // Update the rebalancer preference if the new options are different from the current preference.
  public synchronized void updateRebalancePreference(
      Map<ClusterConfig.GlobalRebalancePreferenceKey, Integer> newPreference) {
    // 1. if the preference was not configured during constructing, no need to update.
    // 2. if the preference equals to the new preference, no need to update.
    if (!_preference.equals(NOT_CONFIGURED_PREFERENCE) && !_preference.equals(newPreference)) {
      _rebalanceAlgorithm = ConstraintBasedAlgorithmFactory.getInstance(newPreference);
      // The previous algorithm instance is discarded; rewire the failure reporter onto the new
      // one so per-HardConstraint counters keep flowing.
      installHardConstraintFailureReporter(_rebalanceAlgorithm);
      _preference = ImmutableMap.copyOf(newPreference);
    }
  }

  @Override
  public void reset() {
    try {
      if (_assignmentMetadataStore != null) {
        _assignmentMetadataStore.reset();
      }
      _globalRebalanceRunner.resetChangeDetector();
    } finally {
      resetIsolationReporting();
      // A new leadership term reports nothing until its own first run.
      _servingComputationFailed.set(false);
      _baselineComputationFailed.set(false);
      _servingFailureCategory.set(null);
      _servingOutcomeKnown = false;
      _lastRun = LastRun.CLEAN;
      _lastLoggedRetainedPartitions = Collections.emptySet();
      _stuckPlanReseeder.forgetResets();
    }
  }

  // TODO the rebalancer should reject any other computing request after being closed.
  @Override
  public void close() {
    _partialRebalanceRunner.close();
    _globalRebalanceRunner.close();
    resetIsolationReporting();
    _lastLoggedRetainedPartitions = Collections.emptySet();
    if (_assignmentMetadataStore != null) {
      _assignmentMetadataStore.close();
    }
    _metricCollector.unregister();
  }

  private void resetIsolationReporting() {
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.resetWagedInstanceTagIsolation();
    }
  }

  @Override
  public Map<String, IdealState> computeNewIdealStates(ResourceControllerDataProvider clusterData,
      Map<String, Resource> resourceMap, final CurrentStateOutput currentStateOutput)
      throws HelixRebalanceException {
    LOG.info("Start computing new ideal states for resources: {}", resourceMap.keySet().toString());
    // Before validation, so turning isolation off clears its reports even when the input is bad.
    RebalanceAlgorithm algorithm = withIsolationReporting(clusterData, resourceMap.keySet());
    try {
      validateInput(clusterData, resourceMap);
    } catch (HelixRebalanceException ex) {
      // Record validation failures (INVALID_INPUT / INVALID_RESOURCE_CONFIG) too. We do not enter
      // the fallback path here -- a bad input set must not silently use last-known-good.
      _rebalanceFailureCount.increment(1L);
      reportFailureCategory(ex);
      throw ex;
    }

    Map<String, IdealState> newIdealStates;
    boolean usedFallback = false;
    HelixRebalanceException.FailureCategory failure = null;
    // Read before computing, so a reseed never overwrites a baseline written during this pipeline.
    int baselineVersion =
        _assignmentMetadataStore == null ? 0 : _assignmentMetadataStore.getBaselineVersion();
    int bestPossibleVersion = 0;
    try {
      // Calculate the target assignment based on the current cluster status.
      newIdealStates = computeBestPossibleStates(clusterData, resourceMap, currentStateOutput,
          algorithm);
      // The targets come from the plan saved so far; a later write must stop a reseed.
      bestPossibleVersion =
          _assignmentMetadataStore == null ? 0 : _assignmentMetadataStore.getBestPossibleVersion();
    } catch (HelixRebalanceException ex) {
      failure = ex.getFailureCategory();
      LOG.error("Failed to calculate the new assignments. category={} customerActionable={}",
          ex.getFailureCategory(), ex.isCustomerActionable(), ex);
      // Record the failure in metrics.
      _rebalanceFailureCount.increment(1L);
      reportFailureCategory(ex);

      HelixRebalanceException.Type failureType = ex.getFailureType();
      if (failureTypesToPropagate().contains(failureType)) {
        // If the failure is unknown or because of assignment store access failure, throw the
        // rebalance exception.
        throw ex;
      } else {
        // return the previously calculated assignment.
        usedFallback = true;
        LOG.warn(
            "Returning the last known-good best possible assignment from metadata store due to "
                + "rebalance failure of type: {} category: {}", failureType, ex.getFailureCategory());
        // Note that don't return an assignment based on the current state if there is no previously
        // calculated result in this fallback logic.
        Map<String, ResourceAssignment> assignmentRecord =
            _assignmentManager.getLastPublishedAssignment(_assignmentMetadataStore, resourceMap.keySet());
        newIdealStates = convertResourceAssignment(clusterData, assignmentRecord);
      }
    }
    // Reflect whether this run produced a fresh assignment or fell back. Always update so that
    // a previously sticky "true" resets on the next clean run. Capture the volatile once to
    // avoid racing with a concurrent setClusterStatusMonitor() between the null check and the
    // method call.
    //
    // Note: the reversible rollup failure gauges are intentionally NOT reset here. In production
    // (async global + partial), partial failures never reach this synchronous path, so resetting on
    // a clean synchronous compute would clear a rollup that a still-failing async partial had set --
    // the gauge would flicker to 0 while serving is broken. The rollup reset is therefore driven by
    // the partial (serving) computation succeeding; see reportPartialRebalanceSuccess.
    ClusterStatusMonitor monitor = _clusterStatusMonitor;
    if (monitor != null) {
      monitor.setWagedFallbackInUseGauge(usedFallback);
    }
    _lastRun = usedFallback ? new LastRun(failure) : LastRun.CLEAN;

    boolean bestEffort = clusterData.getClusterConfig() != null
        && clusterData.getClusterConfig().isWagedBestEffortPlacementEnabled();
    Map<String, String> zones = bestEffort ? new HashMap<>() : Collections.emptyMap();
    long heldEvacuatingCopies = 0;
    if (bestEffort) {
      heldEvacuatingCopies = retainCurrentReplicas(clusterData, resourceMap, currentStateOutput,
          newIdealStates, usedFallback, zones);
    }
    if (monitor != null) {
      monitor.setWagedEvacuatingReplicasHeldGauge(heldEvacuatingCopies);
    }

    // Construct the new best possible states according to the current state and target assignment.
    // Note that the new ideal state might be an intermediate state between the current state and
    // the target assignment.
    boolean fallback = bestEffort && usedFallback;
    Set<String> disabled = bestEffort ? clusterData.getDisabledInstances() : Collections.emptySet();
    Set<String> live = bestEffort ? clusterData.getEnabledLiveInstances() : Collections.emptySet();
    newIdealStates.values().parallelStream().forEach(idealState -> {
      String resourceName = idealState.getResourceName();
      // Adjust the states according to the current state.
      ResourceAssignment finalAssignment = _mappingCalculator
          .computeBestPossiblePartitionState(clusterData, idealState, resourceMap.get(resourceName),
              currentStateOutput);
      if (bestEffort && idealState.isEnabled()) {
        StateModelDefinition model = clusterData.getStateModelDef(idealState.getStateModelDefRef());
        protectReturningCopies(idealState, model, finalAssignment, currentStateOutput, live, disabled,
            fallback, zones);
      }

      // Clean up the state mapping fields. Use the final assignment that is calculated by the
      // mapping calculator to replace them.
      idealState.getRecord().getMapFields().clear();
      for (Partition partition : finalAssignment.getMappedPartitions()) {
        Map<String, String> newStateMap = finalAssignment.getReplicaMap(partition);
        // if the final states cannot be generated, override the best possible state with empty map.
        idealState.setInstanceStateMap(partition.getPartitionName(),
            newStateMap == null ? Collections.emptyMap() : newStateMap);
      }
    });
    LOG.info("Finish computing new ideal states for resources: {}",
        resourceMap.keySet().toString());
    if (clusterData.getClusterConfig() == null
        || !clusterData.getClusterConfig().isWagedStuckPlanReseedEnabled()) {
      _stuckPlanReseeder.release();
    } else if (!usedFallback && _assignmentMetadataStore != null && shouldReseedStuckPlans()) {
      try {
        _stuckPlanReseeder.reseed(clusterData, resourceMap, newIdealStates, currentStateOutput,
            baselineVersion, bestPossibleVersion);
      } catch (RuntimeException e) {
        LOG.error("Failed to check or reset a stuck WAGED plan in cluster {}.",
            clusterData.getClusterName(), e);
      }
    }
    return newIdealStates;
  }

  // A what-if rebalancer must not rewrite the plan it was asked about.
  protected boolean shouldReseedStuckPlans() {
    return true;
  }

  private void protectReturningCopies(IdealState ideal, StateModelDefinition model,
      ResourceAssignment result, CurrentStateOutput states, Set<String> live, Set<String> disabled,
      boolean fallback, Map<String, String> zones) {
    String resource = ideal.getResourceName();
    int replicas = ideal.getReplicaCount(live.size());
    int minimum = DelayedRebalanceUtil.getMinActiveReplica(ideal, replicas);
    String initial = model.getInitialState();
    for (Partition partition : result.getMappedPartitions()) {
      List<String> hosts = ideal.getPreferenceList(partition.getPartitionName());
      if (hosts == null || replicas <= 0) {
        continue; // Deletion, not a short plan.
      }
      boolean shortPlan = hosts.size() < replicas;
      Map<String, String> current = states.getCurrentStateMap(resource, partition);
      Map<String, String> mapped = result.getReplicaMap(partition);
      if (shortPlan && fallback) {
        mapped = shortFallbackStates(model, hosts, mapped, current,
            states.getPendingStateMap(resource, partition));
        result.addReplicaMap(partition, mapped);
      }
      boolean holdDisabled = shortPlan && !disabled.isEmpty();
      if (mapped == null || (!holdDisabled && !current.containsValue(initial))) {
        continue;
      }
      Set<String> pending = states.getPendingMessageMap(resource, partition).keySet();
      long serving = hosts.stream().filter(live::contains).filter(host -> !pending.contains(host)
          && AssignmentManager.isActiveState(current.get(host), initial)).count();
      Map<String, String> adjusted = new HashMap<>(mapped);
      adjusted.replaceAll((host, state) -> {
        if (HelixDefinedState.ERROR.name().equals(state)) {
          return state;
        }
        if (holdDisabled && disabled.contains(host)) {
          return initial;
        }
        // A permanently short baseline must not hold an unused slot forever.
        if (initial.equals(current.get(host)) && live.contains(host) && !hosts.contains(host)
            && !pending.contains(host)
            && (serving < minimum || !HelixDefinedState.DROPPED.name().equals(state)
                || (shortPlan && awaitingPartial(resource, partition, hosts, zones, host)))) {
          return initial;
        }
        return state;
      });
      result.addReplicaMap(partition, adjusted);
    }
  }

  private boolean awaitingPartial(String resource, Partition partition, List<String> hosts,
      Map<String, String> zones, String returning) {
    if (_assignmentMetadataStore == null || !_partialRebalanceRunner.isAsyncPartialRebalanceEnabled()) {
      return false;
    }
    String zone = zones.get(returning);
    if (zone != null && hosts.stream().anyMatch(host -> zone.equals(zones.get(host)))) {
      return false;
    }
    ResourceAssignment baseline = _assignmentMetadataStore.getCachedBaseline(resource);
    return baseline != null && baseline.getReplicaMap(partition).size() > hosts.size();
  }

  // A short fallback can recover existing copies in the saved plan, but it
  // cannot authorize new bootstraps, drops or a second primary.
  private static Map<String, String> shortFallbackStates(StateModelDefinition model,
      List<String> hosts, Map<String, String> mapped, Map<String, String> current,
      Map<String, String> pending) {
    Map<String, String> kept = new HashMap<>(current);
    String top = model.getTopState();
    boolean keepTop = model.isSingleTopStateModel()
        && (current.containsValue(top) || pending.containsValue(top));
    for (String host : hosts) {
      String state = mapped == null ? null : mapped.get(host);
      if (state == null || HelixDefinedState.DROPPED.name().equals(state)
          || (keepTop && (top.equals(state) || top.equals(current.get(host))))) {
        continue;
      }
      kept.replace(host, state);
    }
    kept.putAll(pending);
    return kept;
  }

  /**
   * The mapper treats list size as replica count. A short baseline is not a request to drop
   * a serving copy. Protect it in the outgoing list only, not in the saved assignment.
   */
  private long retainCurrentReplicas(ResourceControllerDataProvider clusterData,
      Map<String, Resource> resourceMap, CurrentStateOutput currentStateOutput,
      Map<String, IdealState> newIdealStates, boolean usedFallback, Map<String, String> zones) {
    Set<String> serving = clusterData.getEnabledLiveInstances();
    Set<String> evacuating = clusterData.getEvacuatingInstances();
    if (!evacuating.isEmpty()) {
      zones.putAll(liveZones(clusterData));
    }
    Map<String, Long> zoneCountByTag = new HashMap<>();
    Set<String> retainedPartitions = new TreeSet<>();
    long held = 0;
    for (String resourceName : resourceMap.keySet()) {
      IdealState desired = clusterData.getIdealState(resourceName);
      IdealState idealState = newIdealStates.get(resourceName);
      if (desired == null || (usedFallback && idealState == null)) {
        continue;
      }
      if (idealState == null) {
        // Partial rebalance can omit a resource when none of its replicas fit.
        idealState = new IdealState(resourceName);
        idealState.getRecord().setSimpleFields(desired.getRecord().getSimpleFields());
        applyUserDefinedPreferenceList(clusterData.getResourceConfig(resourceName), idealState);
        newIdealStates.put(resourceName, idealState);
      }

      // CURRENTSTATE and an older plan can still name deleted partitions. Leave their lists
      // absent so the normal mapper drops them. Only a configured partition can be unplaced.
      Map<String, List<String>> lists = idealState.getPreferenceLists();
      Set<String> partitions = desired.getPartitionSet();
      lists.keySet().retainAll(partitions);
      int replicas = desired.getReplicaCount(serving.size());
      boolean draining = !evacuating.isEmpty() && !ResourceConfig.ResourceConfigConstants
          .ANY_LIVEINSTANCE.name().equalsIgnoreCase(desired.getReplicas());
      // Do not block a drain forever waiting for more zones than the resource can use.
      long target = replicas;
      if (draining) {
        long eligibleZones = zoneCountByTag.computeIfAbsent(desired.getInstanceGroupTag(), tag -> {
          Set<String> eligible = tag == null || tag.isEmpty()
              ? serving : clusterData.getEnabledLiveInstancesWithTag(tag);
          return eligible.stream().filter(zones::containsKey).map(zones::get).distinct().count();
        });
        target = Math.min(replicas, eligibleZones);
      }
      StateModelDefinition model = clusterData.getStateModelDef(desired.getStateModelDefRef());
      for (String partition : partitions) {
        List<String> placed = lists.computeIfAbsent(partition, key -> Collections.emptyList());
        // Adding holders here would make a short fallback look complete to the mapper.
        if (replicas <= 0 || (usedFallback && placed.size() < replicas)
            || (placed.size() >= replicas && !draining)) {
          continue;
        }
        Partition part = new Partition(partition);
        Map<String, String> current = currentStateOutput.getCurrentStateMap(resourceName, part);
        if (!draining && placed.containsAll(current.keySet())) {
          continue;
        }
        if (!placed.isEmpty() && zones.isEmpty()) {
          zones.putAll(liveZones(clusterData));
        }
        // A disabled host in the delay window stays in the list but cannot serve.
        Set<String> covered = placed.stream().filter(serving::contains).filter(zones::containsKey)
            .map(zones::get).collect(Collectors.toSet());
        if (!placed.isEmpty() && covered.size() >= target) {
          continue;
        }
        List<String> holders = currentHolders(resourceName, part, currentStateOutput,
            clusterData.getInstanceConfigMap(), model.getStatePriorityMap());
        // Retention is not placement. A temporary MIN disk can return together with
        // its original in the same zone, even when the total is within REPLICAS.
        if (placed.isEmpty()) {
          holders.removeIf(host -> model.getInitialState().equals(current.get(host)));
        }
        if (holders.isEmpty()) {
          continue;
        }
        if (placed.isEmpty()) {
          retainedPartitions.add(resourceName + "/" + partition);
          lists.put(partition, holders);
        } else {
          // Leave a same-zone handoff to the normal mapper. It waits for the replacement
          // to serve, then drops the old copy even if another zone is still short.
          List<String> kept = new ArrayList<>(placed);
          for (String host : holders) {
            if (covered.size() >= target) {
              break;
            }
            boolean active = kept.size() < replicas && serving.contains(host)
                && AssignmentManager.isActiveState(current.get(host), model.getInitialState());
            if ((active || evacuating.contains(host)) && !placed.contains(host)
                && covered.add(zones.get(host))) {
              kept.add(host);
            }
          }
          lists.put(partition, kept);
        }
        if (draining) {
          held += lists.get(partition).stream().filter(evacuating::contains).count();
        }
      }
    }
    logRetainedSoleCopies(clusterData.getClusterName(), retainedPartitions);
    return held;
  }

  private static Map<String, String> liveZones(ResourceControllerDataProvider clusterData) {
    Map<String, String> zones = new HashMap<>();
    for (String instance : clusterData.getLiveInstances().keySet()) {
      InstanceConfig config = clusterData.getInstanceConfigMap().get(instance);
      if (config == null) {
        continue;
      }
      try {
        zones.put(instance,
            AssignableNode.computeFaultZone(clusterData.getClusterConfig(), config));
      } catch (IllegalArgumentException e) {
        LOG.warn("Ignoring invalid topology for {} when counting WAGED fault zones.", instance, e);
      }
    }
    return zones;
  }

  protected boolean shouldLogRetainedSoleCopies() {
    return true;
  }

  private void logRetainedSoleCopies(String clusterName, Set<String> retainedPartitions) {
    if (!shouldLogRetainedSoleCopies()) {
      return;
    }
    if (retainedPartitions.isEmpty()) {
      _lastLoggedRetainedPartitions = Collections.emptySet();
      return;
    }
    if (!retainedPartitions.equals(_lastLoggedRetainedPartitions)) {
      _lastLoggedRetainedPartitions = Collections.unmodifiableSet(retainedPartitions);
      List<String> sample = retainedPartitions.stream().limit(10).collect(Collectors.toList());
      LOG.warn("Best-effort WAGED placed 0 replicas for {} partition(s) in cluster {} (retaining "
              + "current-state sole copies; do not disable WAGED_BEST_EFFORT_PLACEMENT_ENABLED "
              + "while unplaced; sample={}).",
          retainedPartitions.size(), clusterName, sample);
    } else {
      LOG.debug("Best-effort WAGED continues retaining sole copies for {} partition(s) in "
          + "cluster {}.", retainedPartitions.size(), clusterName);
    }
  }

  private static List<String> currentHolders(String resourceName,
      Partition partition, CurrentStateOutput currentStateOutput,
      Map<String, InstanceConfig> instanceConfigMap, Map<String, Integer> statePriorityMap) {
    return currentStateOutput.getCurrentStateMap(resourceName, partition).entrySet().stream()
        .filter(entry -> !HelixDefinedState.DROPPED.name().equals(entry.getValue())
            && !HelixDefinedState.ERROR.name().equals(entry.getValue())
            && isRetainableInstance(instanceConfigMap.get(entry.getKey())))
        .sorted(Comparator.<Map.Entry<String, String>>comparingInt(
            entry -> statePriorityMap.getOrDefault(entry.getValue(), Integer.MAX_VALUE))
            .thenComparing(Map.Entry::getKey))
        .map(Map.Entry::getKey)
        .collect(Collectors.toList());
  }

  private static boolean isRetainableInstance(InstanceConfig instanceConfig) {
    InstanceConstants.InstanceOperation operation =
        instanceConfig == null ? null : instanceConfig.getInstanceOperation().getOperation();
    return operation != null
        && operation != InstanceConstants.InstanceOperation.UNKNOWN
        && operation != InstanceConstants.InstanceOperation.SWAP_IN;
  }

  public WagedRebalanceStatus getConvergenceStatus() {
    LastRun last = _lastRun;
    HelixRebalanceException.FailureCategory category =
        last._fallback ? last._category : _servingFailureCategory.get();
    return new WagedRebalanceStatus(last._fallback, _servingComputationFailed.get(),
        _baselineComputationFailed.get(), category, _servingOutcomeKnown || last._fallback);
  }

  private static final class LastRun {
    static final LastRun CLEAN = new LastRun(false, null);
    final boolean _fallback;
    final HelixRebalanceException.FailureCategory _category;

    LastRun(HelixRebalanceException.FailureCategory category) {
      this(true, category);
    }

    private LastRun(boolean fallback, HelixRebalanceException.FailureCategory category) {
      _fallback = fallback;
      _category = category;
    }
  }

  // Coordinate global rebalance and partial rebalance according to the cluster changes.
  private Map<String, IdealState> computeBestPossibleStates(
      ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
      final CurrentStateOutput currentStateOutput, RebalanceAlgorithm algorithm)
      throws HelixRebalanceException {

    Set<String> activeNodes =
        DelayedRebalanceUtil.getActiveNodes(clusterData.getAssignableInstances(),
            clusterData.getEnabledLiveInstances(),
            clusterData.getInstanceOfflineTimeMap(),
            clusterData.getAssignableLiveInstances().keySet(),
            clusterData.getAssignableInstanceConfigMap(), clusterData.getClusterConfig());

    // Schedule (or unschedule) delayed rebalance according to the delayed rebalance config.
    delayedRebalanceSchedule(clusterData, activeNodes, resourceMap.keySet());

    Map<String, ResourceAssignment> newBestPossibleAssignment =
        computeBestPossibleAssignment(clusterData, resourceMap, activeNodes, currentStateOutput, algorithm);
    if (_assignmentMetadataStore != null
        && clusterData.getClusterConfig().isWagedBestEffortPlacementEnabled()) {
      newBestPossibleAssignment =
          withZoneHolders(clusterData, currentStateOutput, newBestPossibleAssignment, true);
    }
    Map<String, IdealState> newIdealStates = convertResourceAssignment(clusterData, newBestPossibleAssignment);

    // Replace the assignment if user-defined preference list is configured.
    // Note the user-defined list is intentionally applied to the final mapping after calculation.
    // This is to avoid persisting it into the assignment store, which impacts the long term
    // assignment evenness and partition movements.
    newIdealStates.forEach(
        (resourceName, idealState) -> applyUserDefinedPreferenceList(clusterData.getResourceConfig(resourceName),
            idealState));

    return newIdealStates;
  }

  // Coordinate global rebalance and partial rebalance according to the cluster changes.
  protected Map<String, ResourceAssignment> computeBestPossibleAssignment(
      ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
      Set<String> activeNodes, final CurrentStateOutput currentStateOutput,
      RebalanceAlgorithm algorithm)
      throws HelixRebalanceException {
    // Perform global rebalance for a new baseline assignment
    _globalRebalanceRunner.globalRebalance(clusterData, resourceMap, currentStateOutput, algorithm);
    // Perform emergency rebalance for a new best possible assignment
    return emergencyRebalance(clusterData, resourceMap, activeNodes, currentStateOutput, algorithm);
  }

  /**
   * Convert the resource assignment map into an IdealState map.
   */
  private Map<String, IdealState> convertResourceAssignment(
      ResourceControllerDataProvider clusterData, Map<String, ResourceAssignment> assignments)
      throws HelixRebalanceException {
    // Convert the assignments into IdealState for the following state mapping calculation.
    Map<String, IdealState> finalIdealStateMap = new HashMap<>();
    for (String resourceName : assignments.keySet()) {
      try {
        IdealState currentIdealState = clusterData.getIdealState(resourceName);
        Map<String, Integer> statePriorityMap =
            clusterData.getStateModelDef(currentIdealState.getStateModelDefRef())
                .getStatePriorityMap();
        // Create a new IdealState instance which contains the new calculated assignment in the
        // preference list.
        IdealState newIdealState = new IdealState(resourceName);
        // Copy the simple fields
        newIdealState.getRecord().setSimpleFields(currentIdealState.getRecord().getSimpleFields());
        // Sort the preference list according to state priority.
        newIdealState.setPreferenceLists(
            getPreferenceLists(assignments.get(resourceName), statePriorityMap));

        // Note the state mapping in the new assignment won't directly propagate to the map fields.
        // The rebalancer will calculate for the final state mapping considering the current states.
        finalIdealStateMap.put(resourceName, newIdealState);
      } catch (Exception ex) {
        throw new HelixRebalanceException(
            "Failed to calculate the new IdealState for resource: " + resourceName,
            HelixRebalanceException.Type.INVALID_CLUSTER_STATUS,
            HelixRebalanceException.FailureCategory.INVALID_CLUSTER_CONFIG, ex);
      }
    }
    return finalIdealStateMap;
  }

  protected List<HelixRebalanceException.Type> failureTypesToPropagate() {
    return FAILURE_TYPES_TO_PROPAGATE;
  }

  /**
   * Some partition may fail to meet minActiveReplica due to delayed rebalance, because some instances are offline yet
   * active. In this case, additional replicas have to be brought up -- until either the instance gets back, or timeout,
   * at which we have a more permanent resolution.
   * The term "overwrite" is inherited from historical approach, however, it's no longer technically an overwrite.
   * It's a formal rebalance process that goes through the algorithm and all constraints.
   * @param clusterData Cluster data cache
   * @param resourceMap The map of resource to calculate
   * @param activeNodes All active nodes (live nodes plus offline-yet-active nodes) while considering cluster's
   *                    delayed rebalance config
   * @param currentResourceAssignment The current resource assignment or the best possible assignment computed from last
   *                           emergency rebalance.
   * @param currentStateOutput Current and pending copies, including temporary copies.
   * @param algorithm The rebalance algorithm
   * @return The resource assignment with delayed rebalance minActiveReplica
   */
  private Map<String, ResourceAssignment> handleDelayedRebalanceMinActiveReplica(
      ResourceControllerDataProvider clusterData,
      Map<String, Resource> resourceMap,
      Set<String> activeNodes,
      Map<String, ResourceAssignment> currentResourceAssignment,
      CurrentStateOutput currentStateOutput, RebalanceAlgorithm algorithm,
      Map<String, Set<String>> borrowedSlots)
      throws HelixRebalanceException {

    // the "real" live nodes at the time
    final Set<String> enabledLiveInstances = clusterData.getEnabledLiveInstances();

    if (activeNodes.equals(enabledLiveInstances) || !requireRebalanceOverwrite(clusterData, currentResourceAssignment)) {
      // no need for additional process -- the overwrite phase is not failing, so clear its gauge.
      reportOverwriteComputeStatus(true);
      algorithm.onAssignmentComputed(ClusterModel.RebalanceScopeType.DELAYED_REBALANCE_OVERWRITES,
          Collections.emptySet(), Collections.emptySet());
      return currentResourceAssignment;
    }
    _rebalanceOverwriteCounter.increment(1L);
    _rebalanceOverwriteLatency.startMeasuringLatency();
    LOG.info("Start delayed rebalance overwrites in emergency rebalance.");
    // Drive the reversible overwrite gauge from this phase's outcome. Reported once in finally so
    // both catch blocks are covered: false (failing) unless we reach the success point below.
    boolean overwriteClean = false;
    try {
      // use the "real" live and enabled instances for calculation
      ClusterModel clusterModel = ClusterModelProvider.generateClusterModelForDelayedRebalanceOverwrites(
          clusterData, resourceMap, enabledLiveInstances, currentResourceAssignment);
      ClusterModelProvider.attachCurrentStateHoldings(clusterModel, clusterData, resourceMap,
          currentStateOutput);
      // Pass no fallback: a resource skipped by instance tag isolation must stay out of the
      // overwrite result, which leaves its current assignment untouched by the merge below.
      Map<String, ResourceAssignment> assignment =
          WagedRebalanceUtil.calculateAssignment(clusterModel, algorithm, Collections.emptyMap());
      // keep only the resource entries requiring changes for minActiveReplica
      assignment.keySet().retainAll(clusterModel.getAssignableReplicaMap().keySet());
      if (borrowedSlots != null && clusterModel.getContext().isBestEffortPlacementEnabled()) {
        // The outgoing temporary copies have no pending messages yet. Pass only slot
        // reservations to partial, never the temporary assignments.
        assignment.forEach((name, plan) -> {
          ResourceAssignment saved = currentResourceAssignment.get(name);
          for (Partition part : plan.getMappedPartitions()) {
            for (String host : plan.getReplicaMap(part).keySet()) {
              if (saved == null || !saved.getReplicaMap(part).containsKey(host)) {
                String id = clusterModel.getAssignableNodes().get(host).getLogicalId();
                borrowedSlots.computeIfAbsent(id, key -> new HashSet<>()).add(name);
              }
            }
          }
        });
      }
      // A metadata store may still reference the permanent plan. Merge into a private
      // copy of just the resources that need temporary replicas.
      Map<String, ResourceAssignment> overlay = new HashMap<>(currentResourceAssignment);
      assignment.keySet().forEach(resource -> overlay.computeIfPresent(resource,
          (name, plan) -> new ResourceAssignment(plan.getRecord())));
      DelayedRebalanceUtil.mergeAssignments(assignment, overlay);
      overwriteClean = true;
      return overlay;
    } catch (HelixRebalanceException e) {
      LOG.error("Failed to compute for delayed rebalance overwrites in cluster {}", clusterData.getClusterName());
      throw e;
    } catch (Exception e) {
      LOG.error("Failed to compute for delayed rebalance overwrites in cluster {}", clusterData.getClusterName());
      throw new HelixRebalanceException("Failed to compute for delayed rebalance overwrites in cluster "
          + clusterData.getClusterConfig(), HelixRebalanceException.Type.INVALID_CLUSTER_STATUS,
          HelixRebalanceException.FailureCategory.INVALID_CLUSTER_CONFIG, e);
    } finally {
      _rebalanceOverwriteLatency.endMeasuringLatency();
      reportOverwriteComputeStatus(overwriteClean);
    }
  }

  /**
   * Coordinates the serving scopes. Only the emergency assignment is persisted before
   * the delayed overwrite. Partial runs once and never sees that temporary overwrite.
   * @param clusterData Cluster data cache
   * @param resourceMap resource map
   * @param activeNodes All active nodes (live nodes plus offline-yet-active nodes) while considering cluster's
   *                    delayed rebalance config
   * @param currentStateOutput Current state output from pipeline
   * @param algorithm The rebalance algorithm
   * @return The new resource assignment
   */
  protected Map<String, ResourceAssignment> emergencyRebalance(
      ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
      Set<String> activeNodes, final CurrentStateOutput currentStateOutput,
      RebalanceAlgorithm algorithm)
      throws HelixRebalanceException {
    LOG.info("Start emergency rebalance.");
    _emergencyRebalanceCounter.increment(1L);
    _emergencyRebalanceLatency.startMeasuringLatency();

    Map<String, ResourceAssignment> currentBestPossibleAssignment =
        _assignmentManager.getBestPossibleForDispatch(_assignmentMetadataStore, clusterData,
            currentStateOutput, resourceMap.keySet());
    Map<String, ResourceAssignment> newAssignment = repairInactiveAssignments(clusterData,
        resourceMap, activeNodes, currentStateOutput, algorithm, currentBestPossibleAssignment);
    AssignmentManager.discardStaleMoves(_assignmentMetadataStore, clusterData, currentStateOutput,
        newAssignment);
    persistBestPossibleAssignment(newAssignment);

    // Apply the temporary MIN top-up to whichever plan will be sent this pass.
    Map<String, ResourceAssignment> assignmentWithDelayedRebalanceAdjust = newAssignment;
    Map<String, Set<String>> borrowedSlots = new HashMap<>();
    if (_partialRebalanceRunner.isAsyncPartialRebalanceEnabled()) {
      assignmentWithDelayedRebalanceAdjust =
          handleDelayedRebalanceMinActiveReplica(clusterData, resourceMap, activeNodes, newAssignment,
              currentStateOutput, algorithm, borrowedSlots);
    }

    _emergencyRebalanceLatency.endMeasuringLatency();
    LOG.info("Finish emergency rebalance");

    _partialRebalanceRunner.partialRebalance(clusterData, resourceMap, activeNodes, currentStateOutput,
        algorithm, borrowedSlots);
    if (!_partialRebalanceRunner.isAsyncPartialRebalanceEnabled()) {
      newAssignment = _assignmentManager.getBestPossibleAssignment(_assignmentMetadataStore, currentStateOutput,
          resourceMap.keySet());
      persistBestPossibleAssignment(newAssignment);
      // delayed rebalance handling result is temporary, shouldn't be persisted
      assignmentWithDelayedRebalanceAdjust =
          handleDelayedRebalanceMinActiveReplica(clusterData, resourceMap, activeNodes, newAssignment,
              currentStateOutput, algorithm, null);
    }

    return assignmentWithDelayedRebalanceAdjust;
  }

  private Map<String, ResourceAssignment> repairInactiveAssignments(
      ResourceControllerDataProvider data, Map<String, Resource> resources, Set<String> activeNodes,
      CurrentStateOutput current, RebalanceAlgorithm algorithm, Map<String, ResourceAssignment> plan)
      throws HelixRebalanceException {
    boolean allActive = plan.values().parallelStream().allMatch(assignment ->
        assignment.getRecord().getMapFields().values().stream()
            .allMatch(hosts -> activeNodes.containsAll(hosts.keySet())));
    if (allActive) {
      algorithm.onAssignmentComputed(ClusterModel.RebalanceScopeType.EMERGENCY,
          Collections.emptySet(), Collections.emptySet());
      return plan;
    }
    LOG.info("Emergency rebalance responding to permanent node down.");
    ClusterModel model;
    try {
      model = ClusterModelProvider.generateClusterModelForEmergencyRebalance(data, resources,
          activeNodes, plan);
    } catch (RuntimeException ex) {
      throw new HelixRebalanceException("Failed to generate cluster model for emergency rebalance.",
          HelixRebalanceException.Type.INVALID_CLUSTER_STATUS,
          HelixRebalanceException.FailureCategory.INVALID_CLUSTER_CONFIG, ex);
    }
    AssignmentManager.reserveReturningSlots(_assignmentMetadataStore, model, plan);
    ClusterModelProvider.attachCurrentStateHoldings(model, data, resources, current);
    Map<String, ResourceAssignment> repaired =
        WagedRebalanceUtil.calculateAssignment(model, algorithm, plan);
    AssignmentManager.rememberMissingHomes(data, model, current, repaired);
    return repaired;
  }

  // Once a home returns, its zone may already have a temporary MIN copy. A pending
  // copy only blocks dispatch. Partial can reconcile a serving peer in the same
  // role, so the original slot becomes usable after its disk is released.
  static Map<String, ResourceAssignment> withZoneHolders(ResourceControllerDataProvider data,
      CurrentStateOutput current, Map<String, ResourceAssignment> assignment, boolean includePending) {
    Map<String, Map<Partition, Map<String, String>>> replacements = new HashMap<>();
    Map<String, String> zones = null;
    for (ResourceAssignment plan : assignment.values()) {
      String resource = plan.getResourceName();
      for (String name : plan.getRecord().getListFields().keySet()) {
        Partition partition = new Partition(name);
        Map<String, String> targets = plan.getReplicaMap(partition);
        if (targets.isEmpty()) {
          continue;
        }
        Map<String, String> extra =
            AssignmentManager.extraCopies(current, resource, partition, targets);
        if (extra.isEmpty()) {
          continue;
        }
        if (zones == null) {
          zones = liveZones(data);
          zones.keySet().retainAll(data.getEnabledLiveInstances());
        }
        String initial = data.getStateModelDef(data.getIdealState(resource).getStateModelDefRef())
            .getInitialState();
        for (String host : targets.keySet()) {
          String state = current.getCurrentState(resource, partition, host);
          if (!zones.containsKey(host) || (state != null && !initial.equals(state))
              || current.getPendingMessage(resource, partition, host) != null) {
            continue;
          }
          for (String peer : extra.keySet()) {
            if ((includePending || current.getPendingMessage(resource, partition, peer) == null)
                && zones.get(host).equals(zones.get(peer))
                && targets.get(host).equals(extra.get(peer))) {
              Map<String, String> adjusted = replacements
                  .computeIfAbsent(resource, key -> new HashMap<>())
                  .computeIfAbsent(partition, key -> new HashMap<>(targets));
              adjusted.put(peer, adjusted.remove(host));
              break;
            }
          }
        }
      }
    }
    return replacements.isEmpty() ? assignment
        : AssignmentMetadataStore.withPartitions(assignment, replacements);
  }

  // Generate the preference lists from the state mapping based on state priority.
  private Map<String, List<String>> getPreferenceLists(ResourceAssignment newAssignment,
      Map<String, Integer> statePriorityMap) {
    Map<String, List<String>> preferenceList = new HashMap<>();
    for (Partition partition : newAssignment.getMappedPartitions()) {
      List<String> nodes = new ArrayList<>(newAssignment.getReplicaMap(partition).keySet());
      // To ensure backward compatibility, sort the preference list according to state priority.
      nodes.sort((node1, node2) -> {
        int statePriority1 =
            statePriorityMap.get(newAssignment.getReplicaMap(partition).get(node1));
        int statePriority2 =
            statePriorityMap.get(newAssignment.getReplicaMap(partition).get(node2));
        if (statePriority1 == statePriority2) {
          return node1.compareTo(node2);
        } else {
          return statePriority1 - statePriority2;
        }
      });
      preferenceList.put(partition.getPartitionName(), nodes);
    }
    return preferenceList;
  }

  private void validateInput(ResourceControllerDataProvider clusterData,
      Map<String, Resource> resourceMap) throws HelixRebalanceException {
    Set<String> nonCompatibleResources = resourceMap.keySet().stream()
        .filter(resource -> !WagedValidationUtil.isWagedEnabled(clusterData.getIdealState(resource)))
        .collect(Collectors.toSet());

    if (!nonCompatibleResources.isEmpty()) {
      throw new HelixRebalanceException(String.format(
          "Input contains invalid resource(s) that cannot be rebalanced by the WAGED rebalancer. %s",
          nonCompatibleResources.toString()), HelixRebalanceException.Type.INVALID_INPUT,
          HelixRebalanceException.FailureCategory.INVALID_RESOURCE_CONFIG);
    }
  }

  /**
   * @param assignmentMetadataStore
   * @param currentStateOutput
   * @param resources
   * @return The current best possible assignment. If record does not exist in the
   *         assignmentMetadataStore, return the current state assignment.
   * @throws HelixRebalanceException
   */
  protected Map<String, ResourceAssignment> getBestPossibleAssignment(
      AssignmentMetadataStore assignmentMetadataStore, CurrentStateOutput currentStateOutput,
      Set<String> resources) throws HelixRebalanceException {
    return _assignmentManager.getBestPossibleAssignment(assignmentMetadataStore, currentStateOutput, resources);
  }

  /**
   * Read-only, accept-only feasibility probe. Models the evacuation of
   * {@code drainedInstanceName} as a permanent node-down and reuses WAGED's emergency rebalance
   * (best-possible seed, drained node excluded from the active set) to re-place exactly that node's
   * replicas onto the survivors while pinning every surviving replica. Emergency rebalance is
   * strictly more constrained than a global one, so a clean placement proves the drain is feasible;
   * a thrown {@link HelixRebalanceException} is inconclusive -- not proof of infeasibility -- and
   * callers must never block a drain on it.
   *
   * <p>Soundness guard: {@link org.apache.helix.controller.rebalancer.waged.model.ClusterModelProvider}
   * caps each partition's replica count at the number of surviving assignable fault zones (see
   * {@link org.apache.helix.model.StateModelDefinition#getStateCountMap}). When a drain drops the
   * fault-zone count below a resource's configured replica count the model would silently
   * under-replicate, so a successful placement would not prove the full replica set still fits. This
   * probe detects that case up front and declines (throws) so the caller falls back to the
   * authoritative full what-if.
   *
   * @param clusterData fully refreshed cluster data cache
   * @param resourceMap the WAGED resources to consider
   * @param currentStateOutput the computed current state (fallback seed)
   * @param drainedInstanceName the instance being evacuated; must be in the active pool
   * @return {@code true} iff the emergency rebalance placed every drained replica
   * @throws HelixRebalanceException if the replicas could not be placed or the model could not be built
   */
  public boolean isInstanceDrainFeasibleViaPartialRebalance(
      ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
      CurrentStateOutput currentStateOutput, String drainedInstanceName)
      throws HelixRebalanceException {
    Set<String> activeNodes = new HashSet<>(
        DelayedRebalanceUtil.getActiveNodes(clusterData.getAssignableInstances(),
            clusterData.getEnabledLiveInstances(), clusterData.getInstanceOfflineTimeMap(),
            clusterData.getAssignableLiveInstances().keySet(),
            clusterData.getAssignableInstanceConfigMap(), clusterData.getClusterConfig()));
    // Inconclusive if the drained instance is not in the active pool: we cannot model its removal.
    if (!activeNodes.remove(drainedInstanceName)) {
      throw new HelixRebalanceException(
          "Instance " + drainedInstanceName + " is not in the active assignable pool; cannot model "
              + "its drain.", HelixRebalanceException.Type.INVALID_CLUSTER_STATUS);
    }
    // Seed from the persisted best-possible assignment, then model the drained node as a permanent
    // node-down: emergency rebalance re-queues exactly the drained node's replicas and pins every
    // surviving replica in place.
    Map<String, ResourceAssignment> seedAssignment = _assignmentManager
        .getBestPossibleAssignment(_assignmentMetadataStore, currentStateOutput, resourceMap.keySet());
    ClusterModel clusterModel = ClusterModelProvider.generateClusterModelForEmergencyRebalance(
        clusterData, resourceMap, activeNodes, seedAssignment);

    // Soundness guard: the model caps each partition's replica count at the number of surviving
    // assignable fault zones (StateModelDefinition#getStateCountMap). If the drain drops the
    // fault-zone count below a resource's configured replica count, the model under-replicates and a
    // successful placement would not prove the full replica set fits, so decline and let the caller
    // fall back to the authoritative full what-if.
    long survivingFaultZones = clusterModel.getAssignableNodes().values().stream()
        .map(AssignableNode::getFaultZone).distinct().count();
    for (String resourceName : resourceMap.keySet()) {
      IdealState idealState = clusterData.getIdealState(resourceName);
      if (idealState == null) {
        continue;
      }
      int requiredReplicas = idealState.getReplicaCount(activeNodes.size());
      if (survivingFaultZones < requiredReplicas) {
        throw new HelixRebalanceException(String.format(
            "Draining %s leaves %d assignable fault zone(s), fewer than the %d replicas required by "
                + "%s; cannot certify drain feasibility via the fast path.", drainedInstanceName,
            survivingFaultZones, requiredReplicas, resourceName),
            HelixRebalanceException.Type.INVALID_CLUSTER_STATUS);
      }
      // Seed-coverage guard: ClusterModelProvider#getAllAssignableReplicas generates exactly
      // getStateCountMap(survivingFaultZones, requiredReplicas) replicas per partition - one per
      // target state - and findToBeAssignedReplicasOnDownInstances only pins or re-queues a generated
      // replica when the seed (persisted best-possible) holds an entry in that SAME state
      // (getStateInstanceMap keys partition -> state -> instance). Any target-state replica the seed
      // does not cover contributes only to the cluster-wide capacity total, never to a per-node
      // placement check, so the probe could certify a drain the full what-if rejects. The seed can
      // under-cover two ways: (1) the partition is missing or short in the best-possible - a newly
      // added resource/partitions, a replica-count bump, or anything added while the cluster was in
      // maintenance (WAGED does not run, so the best-possible is never written); (2) the resource fell
      // back to CurrentState and the seed carries ERROR/OFFLINE entries (an errored replica, a disabled
      // node in maintenance) that pad the raw count without matching any target state. Comparing per
      // state against what the model will generate catches both; decline and fall back to the
      // authoritative full what-if when any state is under-covered.
      ResourceAssignment seed = seedAssignment.get(resourceName);
      StateModelDefinition stateModelDef =
          clusterData.getStateModelDef(idealState.getStateModelDefRef());
      if (stateModelDef == null) {
        throw new HelixRebalanceException(String.format(
            "Cannot find state model definition %s for %s; cannot certify drain feasibility via the "
                + "fast path.", idealState.getStateModelDefRef(), resourceName),
            HelixRebalanceException.Type.INVALID_CLUSTER_STATUS);
      }
      Map<String, Integer> requiredStateCounts =
          stateModelDef.getStateCountMap((int) survivingFaultZones, requiredReplicas);
      for (Partition partition : resourceMap.get(resourceName).getPartitions()) {
        Map<String, String> seeded =
            seed == null ? Collections.emptyMap() : seed.getReplicaMap(partition);
        for (Map.Entry<String, Integer> required : requiredStateCounts.entrySet()) {
          long matching = seeded.values().stream().filter(required.getKey()::equals).count();
          if (matching < required.getValue()) {
            throw new HelixRebalanceException(String.format(
                "Best possible for %s covers only %d of the %d %s replica(s) of %s; cannot certify "
                    + "drain feasibility via the fast path.", resourceName, matching,
                required.getValue(), required.getKey(), partition.getPartitionName()),
                HelixRebalanceException.Type.INVALID_CLUSTER_STATUS);
          }
        }
      }
    }

    // Pinned-placement guard: the model pins every surviving replica where the seed put it and never
    // re-checks it. If a capacity, limit, tag, disabled partition or fault zone changed after the
    // seed was written, a pinned replica can already break a hard constraint the full rebalance must
    // honor, and placing the drained replicas around it proves nothing. Decline instead.
    String invalidPin = findInvalidPinnedReplica(clusterModel, clusterData, resourceMap.keySet());
    if (invalidPin != null) {
      throw new HelixRebalanceException(String.format(
          "%s; cannot certify the drain of %s via the fast path.", invalidPin, drainedInstanceName),
          HelixRebalanceException.Type.INVALID_CLUSTER_STATUS);
    }

    // With the full replica set represented, a clean placement of the drained node's replicas onto
    // the survivors proves the drain is feasible.
    WagedRebalanceUtil.calculateAssignment(clusterModel, _rebalanceAlgorithm);
    return true;
  }

  // Why a replica pinned in the drain model already breaks a WAGED hard constraint, or null if none.
  private static String findInvalidPinnedReplica(ClusterModel clusterModel,
      ResourceControllerDataProvider clusterData, Set<String> resourceNames) {
    Map<String, Set<String>> faultZonesByPartition = new HashMap<>();
    for (AssignableNode node : clusterModel.getAssignableNodes().values()) {
      String instance = node.getInstanceName();
      for (Map.Entry<String, Integer> remaining : node.getRemainingCapacity().entrySet()) {
        if (remaining.getValue() < 0) {
          return String.format("Pinned replicas put %s %d over its %s capacity", instance,
              -remaining.getValue(), remaining.getKey());
        }
      }
      if (node.getMaxPartition() >= 0 && node.getAssignedReplicaCount() > node.getMaxPartition()) {
        return String.format("Pinned replicas put %s over its limit of %d partitions", instance,
            node.getMaxPartition());
      }
      Map<String, List<String>> disabled = node.getDisabledPartitionsMap();
      for (String resourceName : resourceNames) {
        Set<String> pinned = node.getAssignedPartitionsByResource(resourceName);
        IdealState idealState = clusterData.getIdealState(resourceName);
        if (pinned.isEmpty() || idealState == null) {
          continue;
        }
        String tag = idealState.getInstanceGroupTag();
        if (tag != null && !node.getInstanceTags().contains(tag)) {
          return String.format("%s holds %s but lacks its instance group tag %s", instance,
              resourceName, tag);
        }
        int resourceLimit = idealState.getMaxPartitionsPerInstance();
        if (resourceLimit >= 0 && pinned.size() > resourceLimit) {
          return String.format("%s holds %d partitions of %s, above its limit of %d", instance,
              pinned.size(), resourceName, resourceLimit);
        }
        if (disabled.containsKey(InstanceConstants.ALL_RESOURCES_DISABLED_PARTITION_KEY)
            || !Collections.disjoint(pinned,
            disabled.getOrDefault(resourceName, Collections.emptyList()))) {
          return String.format("%s holds a disabled partition of %s", instance, resourceName);
        }
        for (String partition : pinned) {
          if (node.hasFaultZone() && !faultZonesByPartition
              .computeIfAbsent(resourceName + "/" + partition, k -> new HashSet<>())
              .add(node.getFaultZone())) {
            return String.format("Two pinned replicas of %s share fault zone %s", partition,
                node.getFaultZone());
          }
        }
      }
    }
    return null;
  }

  private void persistBestPossibleAssignment(Map<String, ResourceAssignment> bestPossibleAssignment)
      throws HelixRebalanceException {
    // It is only persisted if the assignment is different from the currently cached assignment or the
    // matching version of this assignment is not yet persisted. Partial Rebalance will not directly persist
    // the assignment to the metadata store, it will only be cached. Instead, it will be persisted by the
    // main thread on the next pipeline run, hence the check isBestPossibleChanged will be false.
    if (_assignmentMetadataStore != null && (
        _assignmentMetadataStore.isBestPossibleChanged(bestPossibleAssignment)
            || !_assignmentMetadataStore.hasPersistedLatestBestPossibleAssignment())) {
      try {
        _writeLatency.startMeasuringLatency();
        _assignmentMetadataStore.persistBestPossibleAssignment(bestPossibleAssignment);
        _writeLatency.endMeasuringLatency();
      } catch (Exception ex) {
        throw new HelixRebalanceException("Failed to persist the new best possible assignment.",
            HelixRebalanceException.Type.INVALID_REBALANCER_STATUS,
            HelixRebalanceException.FailureCategory.METADATA_STORE_IO, ex);
      }
    } else {
      LOG.debug("Assignment Metadata Store is null. Skip persisting the best possible assignment.");
    }
  }

  /**
   * Schedule rebalance according to the delayed rebalance logic.
   * @param clusterData the current cluster data cache
   * @param delayedActiveNodes the active nodes set that is calculated with the delay time window
   * @param resourceSet the rebalanced resourceSet
   */
  private void delayedRebalanceSchedule(ResourceControllerDataProvider clusterData,
      Set<String> delayedActiveNodes, Set<String> resourceSet) {
    if (_manager != null) {
      // Schedule for the next delayed rebalance in case no cluster change event happens.
      ClusterConfig clusterConfig = clusterData.getClusterConfig();
      boolean delayedRebalanceEnabled = DelayedRebalanceUtil.isDelayRebalanceEnabled(clusterConfig);
      Set<String> offlineOrDisabledInstances = new HashSet<>(delayedActiveNodes);
      offlineOrDisabledInstances.removeAll(clusterData.getEnabledLiveInstances());
      for (String resource : resourceSet) {
        DelayedRebalanceUtil
            .setRebalanceScheduler(resource, delayedRebalanceEnabled, offlineOrDisabledInstances,
                clusterData.getInstanceOfflineTimeMap(),
                clusterData.getAssignableLiveInstances().keySet(),
                clusterData.getAssignableInstanceConfigMap(), clusterConfig.getRebalanceDelayTime(),
                clusterConfig, _manager);
      }
    } else {
      LOG.warn("Skip scheduling a delayed rebalancer since HelixManager is not specified.");
    }
  }

  protected boolean requireRebalanceOverwrite(ResourceControllerDataProvider clusterData,
      Map<String, ResourceAssignment> bestPossibleAssignment) {
    boolean bestEffort = clusterData.getClusterConfig().isWagedBestEffortPlacementEnabled();
    AtomicBoolean allMinActiveReplicaMet = new AtomicBoolean(true);
    bestPossibleAssignment.values().parallelStream().forEach((resourceAssignment -> {
      String resourceName = resourceAssignment.getResourceName();
      IdealState currentIdealState = clusterData.getIdealState(resourceName);

      Set<String> enabledLiveInstances = clusterData.getEnabledLiveInstances();

      int numReplica = currentIdealState.getReplicaCount(enabledLiveInstances.size());
      int minActiveReplica =
          DelayedRebalanceUtil.getMinActiveReplica(currentIdealState, numReplica);
      resourceAssignment.getMappedPartitions().parallelStream().forEach(partition -> {
        Set<String> homes = resourceAssignment.getReplicaMap(partition).keySet();
        long live = homes.stream().filter(enabledLiveInstances::contains).count();
        if (live < Math.min(minActiveReplica, numReplica) && (!bestEffort || live < homes.size())) {
          allMinActiveReplicaMet.set(false);
        }
      });
    }));

    return !allMinActiveReplicaMet.get();
  }

  private void applyUserDefinedPreferenceList(ResourceConfig resourceConfig,
      IdealState idealState) {
    if (resourceConfig != null) {
      Map<String, List<String>> userDefinedPreferenceList = resourceConfig.getPreferenceLists();
      if (!userDefinedPreferenceList.isEmpty()) {
        LOG.info("Using user defined preference list for partitions.");
        for (String partition : userDefinedPreferenceList.keySet()) {
          idealState.setPreferenceList(partition, userDefinedPreferenceList.get(partition));
        }
      }
    }
  }

  protected AssignmentMetadataStore getAssignmentMetadataStore() {
    return _assignmentMetadataStore;
  }

  protected MetricCollector getMetricCollector() {
    return _metricCollector;
  }

  protected ResourceChangeDetector getChangeDetector() {
    return _globalRebalanceRunner.getChangeDetector();
  }

  @Override
  protected void finalize()
      throws Throwable {
    super.finalize();
    close();
  }
}
