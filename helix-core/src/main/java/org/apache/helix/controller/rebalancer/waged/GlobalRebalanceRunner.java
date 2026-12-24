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

import com.google.common.collect.ImmutableSet;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.helix.HelixConstants;
import org.apache.helix.HelixRebalanceException;
import org.apache.helix.controller.changedetector.ResourceChangeDetector;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.rebalancer.util.WagedRebalanceUtil;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModel;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModelProvider;
import org.apache.helix.controller.rebalancer.waged.model.OptimalAssignment;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.model.ClusterTopologyConfig;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.Partition;
import org.apache.helix.model.Resource;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.monitoring.metrics.MetricCollector;
import org.apache.helix.monitoring.metrics.WagedRebalancerMetricCollector;
import org.apache.helix.monitoring.metrics.model.CountMetric;
import org.apache.helix.monitoring.metrics.model.LatencyMetric;
import org.apache.helix.util.RebalanceUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * Global Rebalance does the baseline recalculation when certain changes happen.
 * The Global Baseline calculation does not consider any temporary status, such as participants' offline/disabled.
 * Baseline is used as an anchor for {@link PartialRebalanceRunner}. Its computation takes previous baseline as an input.
 * The Baseline is NOT directly propagated to the final output. It is consumed by the {link PartialRebalanceRunner}
 * as an important parameter.
 */
class GlobalRebalanceRunner implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(GlobalRebalanceRunner.class);

  // Thread name prefix used while the baseline calculation task is running, suffixed with the
  // cluster name. Makes failure logs correlatable to a specific cluster when a single controller
  // JVM hosts multiple WAGED-managed clusters.
  private static final String GLOBAL_REBALANCE_THREAD_NAME_PREFIX = "WagedGlobalRebalance-";

  // When any of the following change happens, the rebalancer needs to do a global rebalance which
  // contains 1. baseline recalculate, 2. partial rebalance that is based on the new baseline.
  private static final Set<HelixConstants.ChangeType> GLOBAL_REBALANCE_REQUIRED_CHANGE_TYPES =
      ImmutableSet
          .of(HelixConstants.ChangeType.RESOURCE_CONFIG, HelixConstants.ChangeType.IDEAL_STATE,
              HelixConstants.ChangeType.CLUSTER_CONFIG, HelixConstants.ChangeType.INSTANCE_CONFIG);

  // To calculate the baseline asynchronously
  private final ExecutorService _baselineCalculateExecutor;
  private final ResourceChangeDetector _changeDetector;
  private final AssignmentManager _assignmentManager;
  private final AssignmentMetadataStore _assignmentMetadataStore;
  private final LatencyMetric _writeLatency;
  private final CountMetric _baselineCalcCounter;
  private final LatencyMetric _baselineCalcLatency;
  // Reporter that ticks RebalanceFailureCounter plus the per-FailureCategory counters on both
  // the Rebalancer-domain and ClusterStatus-domain MBeans. Owned by WagedRebalancer; injected
  // so the runner doesn't need a direct ClusterStatusMonitor reference. For the Baseline phase this
  // reporter is counter-only: it must NOT light the serving rollup gauges (serving can be healthy
  // while the baseline is stale).
  private final Consumer<HelixRebalanceException> _asyncFailureReporter;
  // Reporter invoked with the Baseline computation outcome (true = success, false = failure) to
  // drive the reversible WagedBaselineComputeFailingGauge. Owned by WagedRebalancer. Fires in both
  // async and sync modes so the gauge reflects baseline health regardless of mode.
  private final Consumer<Boolean> _baselineComputeStatusReporter;

  private boolean _asyncGlobalRebalanceEnabled;
  // Captures the original exception thrown inside the executor task so we can preserve its
  // FailureCategory when re-throwing on the synchronous path. Reset before each submit.
  private final AtomicReference<HelixRebalanceException> _lastAsyncFailure = new AtomicReference<>();
  // Resources to recalculate in the next baseline run: the ones isolation skipped, or every one
  // the last run recalculated if it failed.
  private final AtomicReference<Set<String>> _isolationResourcesToRetry =
      new AtomicReference<>(Collections.emptySet());
  // The retry list the last reported baseline committed, and the last baseline submitted. A
  // pipeline with no baseline due reports that list again, so a monitor reset no baseline follows
  // cannot hide it.
  private volatile Set<String> _reportedIsolationRetries;
  private volatile Future<Boolean> _lastBaseline;
  private volatile Map<String, Set<String>> _releasedAtBaseline = Collections.emptyMap();

  public GlobalRebalanceRunner(AssignmentManager assignmentManager,
      AssignmentMetadataStore assignmentMetadataStore,
      MetricCollector metricCollector,
      LatencyMetric writeLatency,
      Consumer<HelixRebalanceException> asyncFailureReporter,
      Consumer<Boolean> baselineComputeStatusReporter,
      boolean isAsyncGlobalRebalanceEnabled) {
    _baselineCalculateExecutor = Executors.newSingleThreadExecutor();
    _assignmentManager = assignmentManager;
    _assignmentMetadataStore = assignmentMetadataStore;
    _changeDetector = new ResourceChangeDetector(true);
    _writeLatency = writeLatency;
    _baselineCalcCounter = metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.GlobalBaselineCalcCounter.name(),
        CountMetric.class);
    _baselineCalcLatency = metricCollector.getMetric(
        WagedRebalancerMetricCollector.WagedRebalancerMetricNames.GlobalBaselineCalcLatencyGauge.name(),
        LatencyMetric.class);
    _asyncFailureReporter = asyncFailureReporter;
    _baselineComputeStatusReporter = baselineComputeStatusReporter;
    _asyncGlobalRebalanceEnabled = isAsyncGlobalRebalanceEnabled;
  }

  /**
   * Global rebalance calculates for a new baseline assignment.
   * The new baseline assignment will be persisted and leveraged by the partial rebalance.
   * @param clusterData
   * @param resourceMap
   * @param currentStateOutput
   * @param algorithm
   * @throws HelixRebalanceException
   */
  public void globalRebalance(ResourceControllerDataProvider clusterData, Map<String, Resource> resourceMap,
      final CurrentStateOutput currentStateOutput, RebalanceAlgorithm algorithm) throws HelixRebalanceException {
    _changeDetector.updateSnapshots(clusterData);
    // Get all the changed items' information. Filter for the items that have content changed.
    final Map<HelixConstants.ChangeType, Set<String>> clusterChanges = includeReleasedSlots(
        _changeDetector.getAllChanges(), clusterData, resourceMap.keySet(), currentStateOutput);
    Set<String> allAssignableInstances = clusterData.getAssignableInstances();

    if (clusterChanges.keySet().stream().anyMatch(GLOBAL_REBALANCE_REQUIRED_CHANGE_TYPES::contains)) {
      // Direct callers can request async without going through ClusterConfig. Best effort
      // must publish the new baseline before partial decides which replicas it can place.
      final boolean runAsync = _asyncGlobalRebalanceEnabled
          && !clusterData.getClusterConfig().isWagedBestEffortPlacementEnabled();
      _lastAsyncFailure.set(null);
      final String clusterName = clusterData.getClusterName();
      // Calculate the Baseline assignment for global rebalance.
      Future<Boolean> result = _baselineCalculateExecutor.submit(() -> {
        final Thread currentThread = Thread.currentThread();
        final String originalThreadName = currentThread.getName();
        currentThread.setName(GLOBAL_REBALANCE_THREAD_NAME_PREFIX + clusterName);
        try {
          doGlobalRebalance(clusterData, resourceMap, allAssignableInstances, algorithm,
              currentStateOutput, runAsync, clusterChanges);
        } catch (HelixRebalanceException e) {
          // Capture the original exception so the synchronous caller can preserve the
          // FailureCategory when re-throwing. The Type is intentionally NOT preserved on the
          // re-throw to keep WagedRebalancer.computeNewIdealStates' fallback decision unchanged.
          _lastAsyncFailure.set(e);
          // Light the reversible baseline gauge in both modes -- the gauge reflects baseline health
          // independent of whether the failure also propagates synchronously.
          _baselineComputeStatusReporter.accept(false);
          if (runAsync) {
            // Async mode: synchronous caller will not see this exception. Tick the aggregate
            // RebalanceFailureCounter plus the per-FailureCategory counters on both MBeans via
            // the injected (counter-only, baseline-scoped) reporter.
            _asyncFailureReporter.accept(e);
          }
          LOG.error("Failed to calculate baseline assignment for cluster {}! category={}",
              clusterName, e.getFailureCategory(), e);
          return false;
        } finally {
          currentThread.setName(originalThreadName);
        }
        // Baseline computation succeeded -- clear the reversible baseline gauge.
        _baselineComputeStatusReporter.accept(true);
        return true;
      });
      _lastBaseline = result;
      if (!runAsync) {
        try {
          if (!result.get()) {
            // Preserve the original FailureCategory for downstream attribution, but
            // intentionally collapse Type to FAILED_TO_CALCULATE -- this matches the
            // pre-FailureCategory behavior so the downstream fallback decision is unchanged.
            HelixRebalanceException original = _lastAsyncFailure.get();
            HelixRebalanceException.FailureCategory category = original != null
                ? original.getFailureCategory()
                : HelixRebalanceException.FailureCategory.ASYNC_EXECUTION;
            throw new HelixRebalanceException("Failed to calculate for the new Baseline.",
                HelixRebalanceException.Type.FAILED_TO_CALCULATE, category, original);
          }
        } catch (InterruptedException | ExecutionException e) {
          throw new HelixRebalanceException("Failed to execute new Baseline calculation.",
              HelixRebalanceException.Type.FAILED_TO_CALCULATE,
              HelixRebalanceException.FailureCategory.ASYNC_EXECUTION, e);
        }
      }
    } else if (clusterData.getClusterConfig().isWagedInstanceTagIsolationEnabled()
        && !clusterData.getClusterConfig().isWagedBestEffortPlacementEnabled()) {
      Future<Boolean> lastBaseline = _lastBaseline;
      Set<String> reported = _reportedIsolationRetries;
      // Only once that baseline is done, so this never overwrites a newer report, and only while
      // no failed baseline or reset has replaced its list.
      if (lastBaseline != null && lastBaseline.isDone() && reported != null
          && !reported.isEmpty() && _isolationResourcesToRetry.get() == reported) {
        algorithm.onAssignmentComputed(ClusterModel.RebalanceScopeType.GLOBAL_BASELINE,
            Collections.emptySet(), Collections.unmodifiableSet(reported));
      }
    }
  }

  boolean isBaselineInFlight() {
    Future<Boolean> lastBaseline = _lastBaseline;
    return lastBaseline != null && !lastBaseline.isDone();
  }

  /**
   * Calculate and update the Baseline assignment
   * @param shouldTriggerMainPipeline True if the call should trigger a following main pipeline rebalance
   *                                   so the new Baseline could be applied to cluster.
   */
  private void doGlobalRebalance(ResourceControllerDataProvider clusterData,
      Map<String, Resource> resourceMap, Set<String> allAssignableInstances,
      RebalanceAlgorithm algorithm, CurrentStateOutput currentStateOutput, boolean shouldTriggerMainPipeline,
      Map<HelixConstants.ChangeType, Set<String>> clusterChanges)
      throws HelixRebalanceException {
    LOG.info("Start calculating the new baseline.");
    _baselineCalcCounter.increment(1L);
    _baselineCalcLatency.startMeasuringLatency();

    boolean isolationEnabled = clusterData.getClusterConfig().isWagedInstanceTagIsolationEnabled()
        && !clusterData.getClusterConfig().isWagedBestEffortPlacementEnabled();
    Set<String> previousRetries = _isolationResourcesToRetry.get();
    Set<String> inFlightRetries =
        isolationEnabled ? new HashSet<>(resourceMap.keySet()) : Collections.emptySet();
    Set<String> nextRetries = isolationEnabled ? new HashSet<>() : Collections.emptySet();
    Set<String> evaluated = isolationEnabled ? new HashSet<>() : Collections.emptySet();
    Set<String> retriedResources = Collections.emptySet();
    Map<HelixConstants.ChangeType, Set<String>> requestedChanges = clusterChanges;
    RebalanceAlgorithm calculationAlgorithm = algorithm;
    if (isolationEnabled) {
      // If the model cannot even be built, retry every resource so no change is lost.
      _isolationResourcesToRetry.compareAndSet(previousRetries, inFlightRetries);
      if (!previousRetries.isEmpty()) {
        retriedResources = new HashSet<>(previousRetries);
        retriedResources.retainAll(resourceMap.keySet());
        clusterChanges = withRetries(clusterChanges, retriedResources);
      }
      calculationAlgorithm = new RebalanceAlgorithm() {
        @Override
        public OptimalAssignment calculate(ClusterModel model) throws HelixRebalanceException {
          return algorithm.calculate(model);
        }

        @Override
        public String getName() {
          return algorithm.getName();
        }

        @Override
        public void onAssignmentComputed(ClusterModel.RebalanceScopeType scope,
            Set<String> evaluatedResources, Set<String> skippedResources) {
          // Passed on below, once the result is persisted.
          evaluated.addAll(evaluatedResources);
          nextRetries.addAll(skippedResources);
        }
      };
    } else {
      _isolationResourcesToRetry.set(Collections.emptySet());
    }

    // Build the cluster model for rebalance calculation.
    // Note, for a Baseline calculation,
    // 1. Ignore node status (disable/offline).
    // 2. Use the previous Baseline as the only parameter about the previous assignment.
    Map<String, ResourceAssignment> currentBaseline =
        _assignmentManager.getBaselineAssignment(_assignmentMetadataStore, currentStateOutput, resourceMap.keySet());
    ClusterModel clusterModel = generateBaselineModel(clusterData, resourceMap,
        allAssignableInstances, clusterChanges, currentBaseline, currentStateOutput);
    int evaluatedReplicas = 0;
    if (isolationEnabled) {
      evaluatedReplicas = countReplicas(clusterModel);
      // A failed calculation or write only leaves unsettled what this one recalculates.
      Set<String> unsettled = new HashSet<>(clusterModel.getAssignableReplicaMap().keySet());
      if (_isolationResourcesToRetry.compareAndSet(inFlightRetries, unsettled)) {
        inFlightRetries = unsettled;
      }
    }
    Map<String, ResourceAssignment> newBaseline;
    try {
      newBaseline = WagedRebalanceUtil.calculateAssignment(clusterModel, calculationAlgorithm,
          currentBaseline);
      Set<String> failedRetries = new HashSet<>(retriedResources);
      failedRetries.retainAll(nextRetries);
      if (!failedRetries.isEmpty()) {
        // A retried resource failed again and skipped its block. If that block also held a change
        // the default mode would apply, recalculate without the failing retries so they never
        // block it.
        Set<String> settledRetries = new HashSet<>(retriedResources);
        settledRetries.removeAll(failedRetries);
        Set<String> skipped = new HashSet<>(nextRetries);
        try {
          ClusterModel narrowerModel = generateBaselineModel(clusterData, resourceMap,
              allAssignableInstances, withRetries(requestedChanges, settledRetries),
              currentBaseline, currentStateOutput);
          if (countReplicas(narrowerModel) < evaluatedReplicas && !Collections.disjoint(
              narrowerModel.getAssignableReplicaMap().keySet(), nextRetries)) {
            nextRetries.clear();
            newBaseline = WagedRebalanceUtil.calculateAssignment(narrowerModel,
                calculationAlgorithm, currentBaseline);
            nextRetries.addAll(failedRetries);
          }
        } catch (HelixRebalanceException retryEx) {
          LOG.warn("Baseline calculation without {} failing retried resources failed, keeping "
              + "the result with them.", failedRetries.size(), retryEx);
          nextRetries.clear();
          nextRetries.addAll(skipped);
        }
      }
    } catch (HelixRebalanceException ex) {
      if (retriedResources.isEmpty()) {
        throw ex;
      }
      // Retried resources must not fail a baseline that the default mode completes, so calculate
      // the requested changes alone and retry those resources in the next baseline. That only
      // helps if the retries widened what was calculated.
      ClusterModel requestedModel = generateBaselineModel(clusterData, resourceMap,
          allAssignableInstances, requestedChanges, currentBaseline, currentStateOutput);
      if (countReplicas(requestedModel) == evaluatedReplicas) {
        throw ex;
      }
      LOG.warn("Baseline calculation with {} retried resources failed, calculating without them.",
          retriedResources.size(), ex);
      newBaseline = WagedRebalanceUtil.calculateAssignment(requestedModel, calculationAlgorithm,
          currentBaseline);
      nextRetries.addAll(retriedResources);
    }
    boolean isBaselineChanged =
        _assignmentMetadataStore != null && _assignmentMetadataStore.isBaselineChanged(newBaseline);
    // Write the new baseline to metadata store
    if (isBaselineChanged) {
      try {
        _writeLatency.startMeasuringLatency();
        _assignmentMetadataStore.persistBaseline(newBaseline);
        _writeLatency.endMeasuringLatency();
      } catch (Exception ex) {
        throw new HelixRebalanceException("Failed to persist the new baseline assignment.",
            HelixRebalanceException.Type.INVALID_REBALANCER_STATUS,
            HelixRebalanceException.FailureCategory.METADATA_STORE_IO, ex);
      }
    } else {
      LOG.debug("Assignment Metadata Store is null. Skip persisting the baseline assignment.");
    }
    if (clusterModel.getContext().isBestEffortPlacementEnabled()) {
      _releasedAtBaseline = shortBaselines(clusterData, clusterModel.getAssignableNodes().size(),
          currentStateOutput, newBaseline);
    }
    // Every resource this baseline still skips is on the retry list, even ones it did not
    // recalculate. Not reported when a reset raced the calculation.
    if (isolationEnabled
        && _isolationResourcesToRetry.compareAndSet(inFlightRetries, nextRetries)) {
      algorithm.onAssignmentComputed(clusterModel.getRebalanceScopeType(),
          Collections.unmodifiableSet(evaluated), Collections.unmodifiableSet(nextRetries));
      _reportedIsolationRetries = nextRetries;
    }
    _baselineCalcLatency.endMeasuringLatency();
    LOG.info("Global baseline calculation completed and has been persisted into metadata store.");

    if (isBaselineChanged && shouldTriggerMainPipeline) {
      LOG.info("Schedule a new rebalance after the new baseline calculation has finished.");
      RebalanceUtil.scheduleOnDemandPipeline(clusterData.getClusterName(), 0L, false);
    }
  }

  // Only global can expand a short baseline. Remember the openings it already tried,
  // so a blocked placement cannot cause a global calculation on every pipeline.
  private static Map<String, Set<String>> shortBaselines(ResourceControllerDataProvider data,
      int nodes, CurrentStateOutput current, Map<String, ResourceAssignment> baseline) {
    Map<String, Set<String>> released = new HashMap<>();
    baseline.forEach((resource, plan) -> {
      IdealState ideal = data.getIdealState(resource);
      if (ideal.getMaxPartitionsPerInstance() != 1
          && data.getClusterConfig().getMaxPartitionsPerInstance() != 1) {
        return;
      }
      long requested = (long) ideal.getPartitionSet().size() * ideal.getReplicaCount(nodes);
      if (plan.getRecord().getMapFields().values().stream().mapToLong(Map::size).sum()
          >= Math.min(nodes, requested)) {
        return;
      }
      released.put(resource, releasedSlots(data, current, plan));
    });
    return released;
  }

  private Map<HelixConstants.ChangeType, Set<String>> includeReleasedSlots(
      Map<HelixConstants.ChangeType, Set<String>> changes, ResourceControllerDataProvider data,
      Set<String> resources, CurrentStateOutput current) {
    Map<String, Set<String>> previous = _releasedAtBaseline;
    if (previous.isEmpty() || _assignmentMetadataStore == null
        || !data.getClusterConfig().isWagedBestEffortPlacementEnabled()) {
      return changes;
    }
    Set<String> retry = new HashSet<>();
    previous.forEach((resource, tried) -> {
      ResourceAssignment plan = _assignmentMetadataStore.getCachedBaseline(resource);
      if (resources.contains(resource) && plan != null
          && !tried.containsAll(releasedSlots(data, current, plan))) {
        retry.add(resource);
      }
    });
    if (retry.isEmpty()) {
      return changes;
    }
    // A live-instance event alone would not have triggered global for other resources.
    return withRetries(Collections.disjoint(changes.keySet(), GLOBAL_REBALANCE_REQUIRED_CHANGE_TYPES)
        ? Collections.emptyMap() : changes, retry);
  }

  private static Set<String> releasedSlots(ResourceControllerDataProvider data,
      CurrentStateOutput current, ResourceAssignment baseline) {
    String resource = baseline.getResourceName();
    String initial = data.getStateModelDef(data.getIdealState(resource).getStateModelDefRef())
        .getInitialState();
    Set<String> live = data.getEnabledLiveInstances();
    Set<String> released = new HashSet<>();
    for (Partition partition : baseline.getMappedPartitions()) {
      Set<String> homes = baseline.getReplicaMap(partition).keySet();
      Map<String, String> states = current.getCurrentStateMap(resource, partition);
      // A clean restart is not proof of a free slot. The old assignment must
      // already be covered elsewhere, even after a leader change.
      if (states.entrySet().stream().filter(e -> live.contains(e.getKey())
          && AssignmentManager.isActiveState(e.getValue(), initial)).count() >= homes.size()) {
        homes.stream().filter(host -> live.contains(host) && !states.containsKey(host)
            && current.getPendingMessage(resource, partition, host) == null).forEach(released::add);
      }
    }
    return released;
  }

  private static ClusterModel generateBaselineModel(ResourceControllerDataProvider clusterData,
      Map<String, Resource> resourceMap, Set<String> allAssignableInstances,
      Map<HelixConstants.ChangeType, Set<String>> clusterChanges,
      Map<String, ResourceAssignment> currentBaseline, CurrentStateOutput currentStateOutput)
      throws HelixRebalanceException {
    ClusterModel clusterModel;
    try {
      clusterModel = ClusterModelProvider.generateClusterModelForBaseline(clusterData, resourceMap,
          allAssignableInstances, clusterChanges, currentBaseline);
    } catch (Exception ex) {
      throw new HelixRebalanceException("Failed to generate cluster model for global rebalance.",
          HelixRebalanceException.Type.INVALID_CLUSTER_STATUS,
          HelixRebalanceException.FailureCategory.INVALID_CLUSTER_CONFIG, ex);
    }
    ClusterModelProvider.attachCurrentStateHoldings(clusterModel, clusterData, resourceMap,
        currentStateOutput);
    return clusterModel;
  }

  private static Map<HelixConstants.ChangeType, Set<String>> withRetries(
      Map<HelixConstants.ChangeType, Set<String>> clusterChanges, Set<String> retries) {
    Set<String> changedResources = new HashSet<>(retries);
    changedResources.addAll(clusterChanges.getOrDefault(
        HelixConstants.ChangeType.RESOURCE_CONFIG, Collections.emptySet()));
    Map<HelixConstants.ChangeType, Set<String>> changes = new HashMap<>(clusterChanges);
    changes.put(HelixConstants.ChangeType.RESOURCE_CONFIG, changedResources);
    return changes;
  }

  private static int countReplicas(ClusterModel clusterModel) {
    return clusterModel.getAssignableReplicaMap().values().stream().mapToInt(Set::size).sum();
  }

  public void setGlobalRebalanceAsyncMode(boolean isAsyncGlobalRebalanceEnabled) {
    _asyncGlobalRebalanceEnabled = isAsyncGlobalRebalanceEnabled;
  }

  public ResourceChangeDetector getChangeDetector() {
    return _changeDetector;
  }

  public void resetChangeDetector() {
    // Use a new set so a calculation that is still running cannot write its retry list back.
    _isolationResourcesToRetry.set(new HashSet<>());
    _releasedAtBaseline = Collections.emptyMap();
    _changeDetector.resetSnapshots();
  }

  public void close() {
    if (_baselineCalculateExecutor != null) {
      _baselineCalculateExecutor.shutdownNow();
    }
  }
}
