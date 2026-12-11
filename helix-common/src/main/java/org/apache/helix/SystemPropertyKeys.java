package org.apache.helix;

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

import org.apache.helix.msdcommon.constant.MetadataStoreRoutingConstants;


public class SystemPropertyKeys {
  // Used to compose default values in HelixManagerProperty
  public static final String HELIX_MANAGER_PROPERTIES = "helix-manager.properties";

  public static final String HELIX_MANAGER_VERSION = "clustermanager.version";

  // Used to compose default values in HelixCloudProperty when cloud provider is Azure
  public static final String AZURE_CLOUD_PROPERTIES = "azure-cloud.properties";

  // Task Driver
  public static final String TASK_CONFIG_LIMITATION = "helixTask.configsLimitation";

  // Task executor threadpool reset timeout in ms
  public static final String TASK_THREADPOOL_RESET_TIMEOUT = "helixTask.threadpool.resetTimeout";

  // ZKHelixManager
  public static final String CLUSTER_MANAGER_VERSION = "cluster-manager-version.properties";

  // soft constraints weight definitions
  public static final String SOFT_CONSTRAINT_WEIGHTS = "soft-constraint-weight.properties";

  public static final String FLAPPING_TIME_WINDOW = "helixmanager.flappingTimeWindow";

  // max disconnect count during the flapping time window to trigger HelixManager flapping handling
  public static final String MAX_DISCONNECT_THRESHOLD = "helixmanager.maxDisconnectThreshold";

  public static final String ZK_SESSION_TIMEOUT = "zk.session.timeout";

  public static final String ZK_CONNECTION_TIMEOUT = "zk.connection.timeout";

  @Deprecated
  public static final String ZK_REESTABLISHMENT_CONNECTION_TIMEOUT =
      "zk.connectionReEstablishment.timeout";

  public static final String ZK_WAIT_CONNECTED_TIMEOUT = "helixmanager.waitForConnectedTimeout";

  public static final String PARTICIPANT_HEALTH_REPORT_LATENCY =
      "helixmanager.participantHealthReport.reportLatency";

  // Indicate monitoring level of the HelixManager metrics
  public static final String MONITOR_LEVEL = "helixmanager.monitorLevel";

  // CallbackHandler
  public static final String ASYNC_BATCH_MODE_ENABLED = "helix.callbackhandler.isAsyncBatchModeEnabled";

  public static final String LEGACY_ASYNC_BATCH_MODE_ENABLED = "isAsyncBatchModeEnabled";

  // Controller
  public static final String CONTROLLER_MESSAGE_PURGE_DELAY = "helix.controller.stages.MessageGenerationPhase.messagePurgeDelay";

  // Period of the leader controller's audit for watched children that have no data listener.
  // 0 or less disables the audit.
  public static final String CONTROLLER_UNWATCHED_CHILD_AUDIT_INTERVAL_MS =
      "helix.controller.unwatchedChildAudit.intervalMs";

  // Message
  public static final String MESSAGE_EXPECTED_COMPLETION_PERIOD = "helix.controller.message.ExpectMessageCompletionPeriod";


  // MBean monitor for helix.
  public static final String HELIX_MONITOR_TIME_WINDOW_LENGTH_MS = "helix.monitor.slidingTimeWindow.ms";

  // Multi-ZK mode enable/disable flag
  public static final String MULTI_ZK_ENABLED = "helix.multiZkEnabled";

  // System Property Metadata Store Directory Server endpoint key
  public static final String MSDS_SERVER_ENDPOINT_KEY =
      MetadataStoreRoutingConstants.MSDS_SERVER_ENDPOINT_KEY;

  public static final String STATEUPDATEUTIL_ERROR_PERSISTENCY_ENABLED = "helix.StateUpdateUtil.errorLog.enabled";

  public static final String TASK_CURRENT_STATE_PATH_DISABLED =
      "helix.taskCurrentStatePathDisabled";

  // Constraint-based algorithm ForkJoinPool parallelism
  public static final String CONSTRAINT_ALGORITHM_PARALLELISM =
      "helix.constraint.algorithm.parallelism";

  // Stage thread pool size for parallel stage execution
  public static final String STAGE_THREAD_POOL_SIZE = "helix.stage.threadpool.size";

  // Feature gate (default OFF) for the controller's deferred + parallel per-instance listener
  // registration during leadership acquisition. When off, the controller registers
  // per-instance listeners inline exactly as before, and no participant/spectator path is affected.
  public static final String CONTROLLER_PARALLEL_INSTANCE_LISTENER_REGISTRATION_ENABLED =
      "helix.controller.parallelInstanceListenerRegistration.enabled";

  // Thread-pool size for the controller's parallel per-instance listener registration.
  // Only used when the feature above is enabled; defaults to 10.
  public static final String CONTROLLER_PARALLEL_INSTANCE_LISTENER_REGISTRATION_THREADS =
      "helix.controller.parallelInstanceListenerRegistration.threads";
}
