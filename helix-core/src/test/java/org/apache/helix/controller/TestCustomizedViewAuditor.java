package org.apache.helix.controller;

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

import java.lang.management.ManagementFactory;
import javax.management.ObjectName;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.TestHelper;
import org.apache.helix.ZkUnitTestBase;
import org.apache.helix.controller.dataproviders.ResourceControllerDataProvider;
import org.apache.helix.controller.pipeline.Pipeline;
import org.apache.helix.controller.stages.AttributeName;
import org.apache.helix.controller.stages.ClusterEvent;
import org.apache.helix.controller.stages.ClusterEventType;
import org.apache.helix.controller.stages.CustomizedStateComputationStage;
import org.apache.helix.controller.stages.CustomizedViewAggregationStage;
import org.apache.helix.controller.stages.ReadClusterDataStage;
import org.apache.helix.controller.stages.ResourceComputationStage;
import org.apache.helix.manager.zk.ZKHelixDataAccessor;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.model.CustomizedState;
import org.apache.helix.model.CustomizedStateConfig;
import org.apache.helix.monitoring.mbeans.ClusterStatusMonitor;
import org.apache.helix.monitoring.mbeans.CustomizedViewMonitor;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestCustomizedViewAuditor extends ZkUnitTestBase {
  private static final String TYPE = "PUSH_STATUS";

  // A view entry that disagrees with a live instance's customized state is counted once two audits
  // in a row saw it, and no longer once the view catches up. What the aggregation stage leaves out
  // is never counted: other types, instances that are not live, resources without an IdealState
  // and partitions that are not in it.
  @Test
  public void testCountsViewEntriesThatLagCustomizedState() throws Exception {
    String clusterName = CLUSTER_PREFIX + "_" + TestHelper.getTestMethodName();
    HelixDataAccessor accessor =
        new ZKHelixDataAccessor(clusterName, new ZkBaseDataAccessor<>(_gZkClient));
    setupIdealState(clusterName, new int[]{0, 1}, new String[]{"TestDB"}, 2, 1);
    setupLiveInstances(clusterName, new int[]{0, 1});
    setupStateModel(clusterName);
    accessor.setProperty(accessor.keyBuilder().customizedStateConfig(),
        new CustomizedStateConfig.Builder().addAggregationEnabledType(TYPE).build());
    for (String instance : new String[]{"localhost_0", "localhost_1", "localhost_2"}) {
      setState(accessor, instance, TYPE, "TestDB", "TestDB_0", "NOT_STARTED");
      setState(accessor, instance, TYPE, "TestDB", "TestDB_1", "NOT_STARTED");
    }
    setState(accessor, "localhost_0", "OTHER_TYPE", "TestDB", "TestDB_0", "NOT_STARTED");
    setState(accessor, "localhost_0", TYPE, "TestDB", "TestDB_9", "NOT_STARTED");
    setState(accessor, "localhost_0", TYPE, "NoIdealStateDB", "NoIdealStateDB_0", "NOT_STARTED");
    HelixManager leader = mockManager(clusterName, accessor, true);
    aggregate(leader);

    ClusterStatusMonitor clusterStatusMonitor = new ClusterStatusMonitor(clusterName);
    CustomizedViewAuditor auditor = new CustomizedViewAuditor(clusterStatusMonitor);
    try {
      auditAndVerify(auditor, leader, 0);
      auditAndVerify(auditor, leader, 0);

      setState(accessor, "localhost_0", TYPE, "TestDB", "TestDB_0", "COMPLETED");
      setState(accessor, "localhost_1", TYPE, "TestDB", "TestDB_1", "COMPLETED");
      auditAndVerify(auditor, leader, 0);
      auditAndVerify(auditor, leader, 2);

      // A controller that is not the leader forgets the last audit and reports 0.
      auditAndVerify(auditor, mockManager(clusterName, accessor, false), 0);
      auditAndVerify(auditor, leader, 0);
      auditAndVerify(auditor, leader, 2);

      aggregate(leader);
      auditAndVerify(auditor, leader, 0);
    } finally {
      clusterStatusMonitor.getOrCreateCustomizedViewMonitor(clusterName).unregister();
      deleteLiveInstances(clusterName);
      deleteCluster(clusterName);
    }
  }

  private static void setState(HelixDataAccessor accessor, String instance, String type,
      String resource, String partition, String value) {
    CustomizedState state = new CustomizedState(resource);
    state.setState(partition, value);
    accessor.updateProperty(accessor.keyBuilder().customizedState(instance, type, resource), state);
  }

  // Writes the customized views with the controller's own stages.
  private void aggregate(HelixManager manager) throws Exception {
    ClusterEvent event = new ClusterEvent(manager.getClusterName(), ClusterEventType.Unknown);
    event.addAttribute(AttributeName.helixmanager.name(), manager);
    event.addAttribute(AttributeName.ControllerDataProvider.name(),
        new ResourceControllerDataProvider(manager.getClusterName()));
    Pipeline dataRefresh = new Pipeline();
    dataRefresh.addStage(new ReadClusterDataStage());
    runPipeline(event, dataRefresh, true);
    runStage(event, new ResourceComputationStage());
    runStage(event, new CustomizedStateComputationStage());
    runStage(event, new CustomizedViewAggregationStage());
  }

  private static void auditAndVerify(CustomizedViewAuditor auditor, HelixManager manager,
      long expected) throws Exception {
    auditor.audit(manager);
    ObjectName objectName = new ObjectName(
        "AggregatedView:Type=CustomizedView,Cluster=" + manager.getClusterName());
    Assert.assertEquals(ManagementFactory.getPlatformMBeanServer()
        .getAttribute(objectName, CustomizedViewMonitor.STALE_CUSTOMIZED_VIEW_ENTRY_GAUGE),
        expected);
  }

  private static HelixManager mockManager(String clusterName, HelixDataAccessor accessor,
      boolean isLeader) {
    HelixManager manager = mock(HelixManager.class);
    when(manager.isConnected()).thenReturn(true);
    when(manager.isLeader()).thenReturn(isLeader);
    when(manager.getClusterName()).thenReturn(clusterName);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    return manager;
  }
}
