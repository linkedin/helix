package org.apache.helix.monitoring.mbeans;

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

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import javax.management.AttributeNotFoundException;
import javax.management.InstanceNotFoundException;
import javax.management.JMException;
import javax.management.MBeanException;
import javax.management.MBeanServerConnection;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import javax.management.ReflectionException;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import org.apache.helix.TestHelper;
import org.apache.helix.common.caches.TaskDataCache;
import org.apache.helix.controller.rebalancer.waged.constraints.HardConstraint;
import org.apache.helix.controller.rebalancer.waged.model.ClusterModel.RebalanceScopeType;
import org.apache.helix.model.ClusterConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.task.AssignableInstanceManager;
import org.apache.helix.task.assigner.TaskAssignResult;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.controller.stages.BestPossibleStateOutput;
import org.apache.helix.model.BuiltInStateModelDefinitions;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.Message;
import org.apache.helix.model.Partition;
import org.apache.helix.model.Resource;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.tools.DefaultIdealStateCalculator;
import org.apache.helix.tools.StateModelConfigGenerator;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;
import org.testng.collections.Sets;

import static org.apache.helix.HelixRebalanceException.FailureCategory.CAPACITY_DEFICIT;
import static org.mockito.Mockito.when;


public class TestClusterStatusMonitor {
  private static final MBeanServerConnection _server = ManagementFactory.getPlatformMBeanServer();
  private String testDB = "TestDB";
  private String testDB_0 = testDB + "_0";

  @Test
  public void testAutoPauseTriggerMetricsAreRegisteredAndRemoved() throws Exception {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("AutoPauseMetricsTest");
    monitor.active();
    ObjectName name = monitor.getObjectName(monitor.clusterBeanName()
        + ",autoPauseRule=" + ObjectName.quote("rule:one")
        + ",autoPauseTrigger=DOWN_INSTANCES");
    try {
      Map<String, Map<String, double[]>> metrics = new HashMap<>();
      metrics.put("rule:one", Collections.singletonMap("DOWN_INSTANCES", new double[] {0.5, 0.75}));
      monitor.updateAutoPauseMetrics(metrics);
      Assert.assertEquals(_server.getAttribute(name, "ValueRatioGauge"), 0.5);
      Assert.assertEquals(_server.getAttribute(name, "WindowProgressGauge"), 0.75);
      monitor.clearAutoPauseMetrics();
      Assert.assertFalse(_server.isRegistered(name));
    } finally {
      monitor.reset();
    }
  }

  @Test()
  public void testReportData() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;
    int n = 5;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());

    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    // Test #setPerInstanceResourceStatus()
    BestPossibleStateOutput bestPossibleStates = new BestPossibleStateOutput();
    bestPossibleStates.setState(testDB, new Partition(testDB_0), "localhost_12918", "MASTER");
    bestPossibleStates.setState(testDB, new Partition(testDB_0), "localhost_12919", "SLAVE");
    bestPossibleStates.setState(testDB, new Partition(testDB_0), "localhost_12920", "SLAVE");
    bestPossibleStates.setState(testDB, new Partition(testDB_0), "localhost_12921", "OFFLINE");
    bestPossibleStates.setState(testDB, new Partition(testDB_0), "localhost_12922", "DROPPED");

    Map<String, InstanceConfig> instanceConfigMap = Maps.newHashMap();
    for (int i = 0; i < n; i++) {
      String instanceName = "localhost_" + (12918 + i);
      InstanceConfig config = new InstanceConfig(instanceName);
      instanceConfigMap.put(instanceName, config);
    }

    Map<String, Resource> resourceMap = Maps.newHashMap();
    Resource db = new Resource(testDB);
    db.setStateModelDefRef("MasterSlave");
    db.addPartition(testDB_0);
    resourceMap.put(testDB, db);

    Map<String, StateModelDefinition> stateModelDefMap = Maps.newHashMap();
    StateModelDefinition msStateModelDef =
        new StateModelDefinition(StateModelConfigGenerator.generateConfigForMasterSlave());
    stateModelDefMap.put("MasterSlave", msStateModelDef);

    monitor.setPerInstanceResourceStatus(bestPossibleStates, instanceConfigMap, resourceMap,
        stateModelDefMap);

    // localhost_12918 should have 1 partition because it's MASTER
    ObjectName objName =
        monitor.getObjectName(monitor.getPerInstanceResourceBeanName("localhost_12918", testDB));
    Object value = _server.getAttribute(objName, "PartitionGauge");
    Assert.assertTrue(value instanceof Long);
    Assert.assertEquals((Long) value, new Long(1));
    value = _server.getAttribute(objName, "SensorName");
    Assert.assertTrue(value instanceof String);
    Assert.assertEquals((String) value, String.format("%s.%s.%s.%s.%s",
        ClusterStatusMonitor.PARTICIPANT_STATUS_KEY, clusterName, ClusterStatusMonitor.DEFAULT_TAG,
        "localhost_12918", testDB));

    // localhost_12919 should have 1 partition because it's SLAVE
    objName =
        monitor.getObjectName(monitor.getPerInstanceResourceBeanName("localhost_12919", testDB));
    value = _server.getAttribute(objName, "PartitionGauge");
    Assert.assertTrue(value instanceof Long);
    Assert.assertEquals((Long) value, new Long(1));

    // localhost_12921 should have 0 partition because it's OFFLINE
    objName =
        monitor.getObjectName(monitor.getPerInstanceResourceBeanName("localhost_12921", testDB));
    value = _server.getAttribute(objName, "PartitionGauge");
    Assert.assertTrue(value instanceof Long);
    Assert.assertEquals((Long) value, new Long(0));

    // localhost_12922 should have 0 partition because it's DROPPED
    objName =
        monitor.getObjectName(monitor.getPerInstanceResourceBeanName("localhost_12922", testDB));
    value = _server.getAttribute(objName, "PartitionGauge");
    Assert.assertTrue(value instanceof Long);
    Assert.assertEquals((Long) value, new Long(0));

    // Missing localhost_12918 in best possible ideal-state should remove it from mbean
    bestPossibleStates.getInstanceStateMap(testDB, new Partition(testDB_0)).remove(
        "localhost_12918");
    monitor.setPerInstanceResourceStatus(bestPossibleStates, instanceConfigMap, resourceMap,
        stateModelDefMap);

    objName =
        monitor.getObjectName(monitor.getPerInstanceResourceBeanName("localhost_12918", testDB));
    Assert.assertFalse(_server.isRegistered(objName),
        "Fail to unregister PerInstanceResource mbean for localhost_12918");

    // Clean up
    monitor.reset();

    objName =
        monitor.getObjectName(monitor.getPerInstanceResourceBeanName("localhost_12920", testDB));
    Assert.assertFalse(_server.isRegistered(objName),
        "Fail to unregister PerInstanceResource mbean for localhost_12920");

    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName),
        "Failed to unregister ClusterStatusMonitor.");

    System.out.println("END " + clusterName + " at " + new Date(System.currentTimeMillis()));
  }

  @Test()
  public void testMessageMetrics() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;
    int n = 5;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());

    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    Map<String, Set<Message>> instanceMessageMap = Maps.newHashMap();
    Set<String> liveInstanceSet = Sets.newHashSet();
    for (int i = 0; i < n; i++) {
      String instanceName = "localhost_" + (12918 + i);
      liveInstanceSet.add(instanceName);

      long now = System.currentTimeMillis();
      Set<Message> messages = Sets.newHashSet();
      // add 10 regular messages to each instance
      for (int j = 0; j < 10; j++) {
        Message m = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
        m.setTgtName(instanceName);
        messages.add(m);
      }

      // add 10 past-due messages to each instance (using default completion period)
      for (int j = 0; j < 10; j++) {
        Message m = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
        m.setTgtName(instanceName);
        m.setCreateTimeStamp(now - Message.MESSAGE_EXPECT_COMPLETION_PERIOD - 1000);
        messages.add(m);
      }

      // add other 5 past-due messages to each instance (using explicitly set COMPLETION time in message)
      for (int j = 0; j < 5; j++) {
        Message m = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
        m.setTgtName(instanceName);
        m.setCompletionDueTimeStamp(now - 1000);
        messages.add(m);
      }
      instanceMessageMap.put(instanceName, messages);
    }

    monitor.setClusterInstanceStatus(liveInstanceSet, liveInstanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), instanceMessageMap,
        Collections.emptyMap(), Collections.emptyMap());

    Assert.assertEquals(monitor.getInstanceMessageQueueBacklog(), 25 * n);
    Assert.assertEquals(monitor.getTotalPastDueMessageGauge(), 15 * n);

    Object totalMsgSize =
        _server.getAttribute(clusterMonitorObjName, "InstanceMessageQueueBacklog");
    Assert.assertTrue(totalMsgSize instanceof Long);
    Assert.assertEquals((long) totalMsgSize, 25 * n);

    Object totalPastdueMsgCount =
        _server.getAttribute(clusterMonitorObjName, "TotalPastDueMessageGauge");
    Assert.assertTrue(totalPastdueMsgCount instanceof Long);
    Assert.assertEquals((long) totalPastdueMsgCount, 15 * n);

    for (String instance : liveInstanceSet) {
      ObjectName objName =
          monitor.getObjectName(monitor.getInstanceBeanName(instance));
      Object messageSize = _server.getAttribute(objName, "MessageQueueSizeGauge");
      Assert.assertTrue(messageSize instanceof Long);
      Assert.assertEquals((long) messageSize, 25L);

      Object pastdueMsgCount = _server.getAttribute(objName, "PastDueMessageGauge");
      Assert.assertTrue(pastdueMsgCount instanceof Long);
      Assert.assertEquals((long) pastdueMsgCount, 15L);
    }

    System.out.println("END " + clusterName + " at " + new Date(System.currentTimeMillis()));
  }

  @Test
  public void testResourceAggregation() throws JMException, IOException {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());

    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    int numInstance = 5;
    int numPartition = 10;
    int numReplica = 3;
    List<String> instances = new ArrayList<String>();
    for (int i = 0; i < numInstance; i++) {
      String instance = "localhost_" + (12918 + i);
      instances.add(instance);
    }

    ZNRecord idealStateRecord = DefaultIdealStateCalculator
        .calculateIdealState(instances, numPartition, numReplica, testDB, "MASTER", "SLAVE");
    IdealState idealState = new IdealState(TestResourceMonitor.deepCopyZNRecord(idealStateRecord));
    idealState.setMinActiveReplicas(numReplica);
    ExternalView externalView = new ExternalView(TestResourceMonitor.deepCopyZNRecord(idealStateRecord));
    StateModelDefinition stateModelDef =
        BuiltInStateModelDefinitions.MasterSlave.getStateModelDefinition();

    monitor.setResourceState(testDB, externalView, idealState, stateModelDef);

    Assert.assertEquals(monitor.getTotalPartitionGauge(), numPartition);
    Assert.assertEquals(monitor.getTotalResourceGauge(), 1);
    Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
    Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);
    Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), 0);
    Assert.assertEquals(monitor.getStateTransitionCounter(), 0);
    Assert.assertEquals(monitor.getPendingStateTransitionGuage(), 0);
    Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), 0);

    int lessMinActiveReplica = 6;
    Random r = new Random();
    externalView = new ExternalView(TestResourceMonitor.deepCopyZNRecord(idealStateRecord));
    int start = r.nextInt(numPartition - lessMinActiveReplica - 1);
    for (int i = start; i < start + lessMinActiveReplica; i++) {
      String partition = testDB + "_" + i;
      Map<String, String> map = externalView.getStateMap(partition);
      Iterator<String> it = map.keySet().iterator();
      int flag = 0;
      while (it.hasNext()) {
        String key = it.next();
        if (map.get(key).equalsIgnoreCase("SLAVE")) {
          if (flag++ % 2 == 0) {
            map.put(key, "OFFLINE");
          } else {
            it.remove();
          }
        }
      }
      externalView.setStateMap(partition, map);
    }

    monitor.setResourceState(testDB, externalView, idealState, stateModelDef);
    Assert.assertEquals(monitor.getTotalPartitionGauge(), numPartition);
    Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), lessMinActiveReplica);
    Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);
    Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), lessMinActiveReplica);
    Assert.assertEquals(monitor.getStateTransitionCounter(), 0);
    Assert.assertEquals(monitor.getPendingStateTransitionGuage(), 0);
    Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), lessMinActiveReplica);

    int missTopState = 7;
    externalView = new ExternalView(TestResourceMonitor.deepCopyZNRecord(idealStateRecord));
    start = r.nextInt(numPartition - missTopState - 1);
    for (int i = start; i < start + missTopState; i++) {
      String partition = testDB + "_" + i;
      Map<String, String> map = externalView.getStateMap(partition);
      int flag = 0;
      for (String key : map.keySet()) {
        if (map.get(key).equalsIgnoreCase("MASTER")) {
          if (flag++ % 2 == 0) {
            map.put(key, "OFFLINE");
          } else {
            map.remove(key);
          }
          break;
        }
      }
      externalView.setStateMap(partition, map);
    }

    monitor.setResourceState(testDB, externalView, idealState, stateModelDef);
    Assert.assertEquals(monitor.getTotalPartitionGauge(), numPartition);
    Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
    Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), missTopState);
    Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), missTopState);
    Assert.assertEquals(monitor.getStateTransitionCounter(), 0);
    Assert.assertEquals(monitor.getPendingStateTransitionGuage(), 0);
    Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), missTopState);

    int missReplica = 5;
    externalView = new ExternalView(TestResourceMonitor.deepCopyZNRecord(idealStateRecord));
    start = r.nextInt(numPartition - missReplica - 1);
    for (int i = start; i < start + missReplica; i++) {
      String partition = testDB + "_" + i;
      Map<String, String> map = externalView.getStateMap(partition);
      Iterator<String> it = map.keySet().iterator();
      while (it.hasNext()) {
        String key = it.next();
        if (map.get(key).equalsIgnoreCase("SLAVE")) {
          it.remove();
          break;
        }
      }
      externalView.setStateMap(partition, map);
    }

    monitor.setResourceState(testDB, externalView, idealState, stateModelDef);
    Assert.assertEquals(monitor.getTotalPartitionGauge(), numPartition);
    Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
    Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);
    Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), missReplica);
    Assert.assertEquals(monitor.getStateTransitionCounter(), 0);
    Assert.assertEquals(monitor.getPendingStateTransitionGuage(), 0);
    Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), missReplica);

    int messageCount = 4;
    List<Message> messages = new ArrayList<>();
    for (int i = 0; i < messageCount; i++) {
      Message message = new Message(Message.MessageType.STATE_TRANSITION, "message" + i);
      message.setResourceName(testDB);
      message.setTgtName(instances.get(i % instances.size()));
      messages.add(message);
    }
    monitor.increaseMessageReceived(messages);
    Assert.assertEquals(monitor.getStateTransitionCounter(), messageCount);
    Assert.assertEquals(monitor.getPendingStateTransitionGuage(), 0);

    // test pending state transition message report and read
    messageCount = new Random().nextInt(numPartition) + 1;
    monitor.setResourcePendingMessages(testDB, messageCount);
    Assert.assertEquals(monitor.getPendingStateTransitionGuage(), messageCount);

    // Reset monitor.
    monitor.reset();
    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName),
        "Failed to unregister ClusterStatusMonitor.");
  }

  @Test
  public void testUpdateInstanceCapacityStatus()
      throws MalformedObjectNameException, IOException, AttributeNotFoundException, MBeanException,
             ReflectionException, InstanceNotFoundException {
    String clusterName = "testCluster";
    List<Double> maxUsageList = ImmutableList.of(0.0d, 0.32d, 0.85d, 1.0d, 0.50d, 0.75d);
    Map<String, Double> maxUsageMap = new HashMap<>();
    Map<String, Map<String, Integer>> instanceCapacityMap = new HashMap<>();
    Random rand = new Random();

    for (int i = 0; i < maxUsageList.size(); i++) {
      String instanceName = "instance" + i;
      maxUsageMap.put(instanceName, maxUsageList.get(i));
      instanceCapacityMap.put(instanceName,
          ImmutableMap.of("capacity1", rand.nextInt(100), "capacity2", rand.nextInt(100)));
    }

    // Setup cluster status monitor.
    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());

    // Cluster status monitor is registered.
    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    // Before calling setClusterInstanceStatus, instance monitors are not yet registered.
    for (Map.Entry<String, Double> entry : maxUsageMap.entrySet()) {
      String instance = entry.getKey();
      String instanceBeanName = String
          .format("%s,%s=%s", monitor.clusterBeanName(), ClusterStatusMonitor.INSTANCE_DN_KEY,
              instance);
      ObjectName instanceObjectName = monitor.getObjectName(instanceBeanName);

      Assert.assertFalse(_server.isRegistered(instanceObjectName));
    }

    // Call setClusterInstanceStatus to register instance monitors.
    monitor.setClusterInstanceStatus(maxUsageMap.keySet(), maxUsageMap.keySet(),
        Collections.emptySet(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap());

    // Update instance capacity status.
    for (Map.Entry<String, Double> usageEntry : maxUsageMap.entrySet()) {
      String instanceName = usageEntry.getKey();
      monitor.updateInstanceCapacityStatus(instanceName, usageEntry.getValue(),
          instanceCapacityMap.get(instanceName));
    }

    verifyCapacityMetrics(monitor, maxUsageMap, instanceCapacityMap);

    // Change capacity keys: "capacity2" -> "capacity3"
    for (String instanceName : instanceCapacityMap.keySet()) {
      instanceCapacityMap.put(instanceName,
          ImmutableMap.of("capacity1", rand.nextInt(100), "capacity3", rand.nextInt(100)));
    }

    // Update instance capacity status.
    for (Map.Entry<String, Double> usageEntry : maxUsageMap.entrySet()) {
      String instanceName = usageEntry.getKey();
      monitor.updateInstanceCapacityStatus(instanceName, usageEntry.getValue(),
          instanceCapacityMap.get(instanceName));
    }

    // "capacity2" metric should not exist in MBean server.
    String removedAttribute = "capacity2Gauge";
    for (Map.Entry<String, Map<String, Integer>> instanceEntry : instanceCapacityMap.entrySet()) {
      String instance = instanceEntry.getKey();
      String instanceBeanName = String
          .format("%s,%s=%s", monitor.clusterBeanName(), ClusterStatusMonitor.INSTANCE_DN_KEY,
              instance);
      ObjectName instanceObjectName = monitor.getObjectName(instanceBeanName);

      try {
        _server.getAttribute(instanceObjectName, removedAttribute);
        Assert.fail();
      } catch (AttributeNotFoundException ex) {
        // Expected AttributeNotFoundException because "capacity2Gauge" metric does not exist in
        // MBean server.
      }
    }

    verifyCapacityMetrics(monitor, maxUsageMap, instanceCapacityMap);

    // Reset monitor.
    monitor.reset();
    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName),
        "Failed to unregister ClusterStatusMonitor.");
    for (String instance : maxUsageMap.keySet()) {
      String instanceBeanName =
          String.format("%s,%s=%s", monitor.clusterBeanName(), ClusterStatusMonitor.INSTANCE_DN_KEY, instance);
      ObjectName instanceObjectName = monitor.getObjectName(instanceBeanName);
      Assert.assertFalse(_server.isRegistered(instanceObjectName),
          "Failed to unregister instance monitor for instance: " + instance);
    }
  }

  @Test
  public void testRecordAvailableThreadsPerType() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());
    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    Map<String, InstanceConfig> instanceConfigMap = new HashMap<>();
    Map<String, LiveInstance> liveInstanceMap = new HashMap<>();
    for (int i = 0; i < 3; i++) {
      String instanceName = "localhost_" + (12918 + i);
      LiveInstance liveInstance = new LiveInstance(instanceName);
      InstanceConfig instanceConfig = new InstanceConfig(instanceName);
      liveInstanceMap.put(instanceName, liveInstance);
      instanceConfigMap.put(instanceName, instanceConfig);
    }

    ClusterConfig clusterConfig = new ClusterConfig(clusterName);
    clusterConfig.resetTaskQuotaRatioMap();
    clusterConfig.setTaskQuotaRatio("type1", 30);
    clusterConfig.setTaskQuotaRatio("type2", 10);

    TaskDataCache taskDataCache = Mockito.mock(TaskDataCache.class);
    when(taskDataCache.getJobConfigMap()).thenReturn(Collections.emptyMap());

    AssignableInstanceManager assignableInstanceManager = new AssignableInstanceManager();
    assignableInstanceManager.buildAssignableInstances(clusterConfig, taskDataCache,
        liveInstanceMap, instanceConfigMap);

    monitor.updateAvailableThreadsPerJob(assignableInstanceManager.getGlobalCapacityMap());
    ObjectName type1ObjectName = monitor.getObjectName(monitor.getJobBeanName("type1"));
    ObjectName type2ObjectName = monitor.getObjectName(monitor.getJobBeanName("type2"));
    Assert.assertTrue(_server.isRegistered(type1ObjectName));
    Assert.assertEquals(_server.getAttribute(type1ObjectName, "AvailableThreadGauge"), 90L);
    Assert.assertTrue(_server.isRegistered(type2ObjectName));
    Assert.assertEquals(_server.getAttribute(type2ObjectName, "AvailableThreadGauge"), 30L);

    TaskAssignResult taskAssignResult = Mockito.mock(TaskAssignResult.class);
    when(taskAssignResult.getQuotaType()).thenReturn("type1");
    // Use non-existing instance to bypass the actual assignment, but still decrease thread counts
    assignableInstanceManager.assign("UnknownInstance", taskAssignResult);
    // Do it twice for type 1
    assignableInstanceManager.assign("UnknownInstance", taskAssignResult);
    when(taskAssignResult.getQuotaType()).thenReturn("type2");
    assignableInstanceManager.assign("UnknownInstance", taskAssignResult);

    monitor.updateAvailableThreadsPerJob(assignableInstanceManager.getGlobalCapacityMap());
    Assert.assertEquals(_server.getAttribute(type1ObjectName, "AvailableThreadGauge"), 88L);
    Assert.assertEquals(_server.getAttribute(type2ObjectName, "AvailableThreadGauge"), 29L);
  }

  @Test
  public void testUpdateInstanceDomainInfoValidity() throws Exception {
    String clusterName = "TestCluster_DomainInfo";
    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();

    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());
    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    int numInstances = 5;
    Set<String> instanceSet = Sets.newHashSet();
    for (int i = 0; i < numInstances; i++) {
      instanceSet.add("instance_" + i);
    }

    // Register instance monitors via setClusterInstanceStatus
    monitor.setClusterInstanceStatus(instanceSet, instanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());

    // All instances should default to valid (1)
    for (String instance : instanceSet) {
      ObjectName objName = monitor.getObjectName(monitor.getInstanceBeanName(instance));
      Assert.assertTrue(_server.isRegistered(objName));
      Object value = _server.getAttribute(objName, "DomainInfoValidGauge");
      Assert.assertTrue(value instanceof Long);
      Assert.assertEquals((long) value, 1L,
          "Instance " + instance + " should default to valid domain info");
    }

    // Mark some instances as invalid
    Set<String> invalidInstances = Sets.newHashSet();
    invalidInstances.add("instance_1");
    invalidInstances.add("instance_3");
    monitor.updateInstanceDomainInfoValidity(invalidInstances);

    // Verify invalid instances have gauge = 0, valid instances have gauge = 1
    for (String instance : instanceSet) {
      ObjectName objName = monitor.getObjectName(monitor.getInstanceBeanName(instance));
      Object value = _server.getAttribute(objName, "DomainInfoValidGauge");
      long expected = invalidInstances.contains(instance) ? 0L : 1L;
      Assert.assertEquals((long) value, expected,
          "Instance " + instance + " DomainInfoValidGauge mismatch");
    }

    // Update again with a different set of invalid instances
    Set<String> newInvalidInstances = Sets.newHashSet();
    newInvalidInstances.add("instance_0");
    monitor.updateInstanceDomainInfoValidity(newInvalidInstances);

    // instance_1 and instance_3 should now be valid (1), instance_0 should be invalid (0)
    for (String instance : instanceSet) {
      ObjectName objName = monitor.getObjectName(monitor.getInstanceBeanName(instance));
      Object value = _server.getAttribute(objName, "DomainInfoValidGauge");
      long expected = newInvalidInstances.contains(instance) ? 0L : 1L;
      Assert.assertEquals((long) value, expected,
          "Instance " + instance + " DomainInfoValidGauge mismatch after update");
    }

    // Update with empty set — all should be valid
    monitor.updateInstanceDomainInfoValidity(Collections.emptySet());
    for (String instance : instanceSet) {
      ObjectName objName = monitor.getObjectName(monitor.getInstanceBeanName(instance));
      Object value = _server.getAttribute(objName, "DomainInfoValidGauge");
      Assert.assertEquals((long) value, 1L,
          "Instance " + instance + " should be valid when no invalid instances");
    }

    monitor.reset();
    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName));
  }

  @Test
  public void testRecordMappingCapacityRejections() throws Exception {
    String clusterName = "TestCluster_MappingCapacityRejection";
    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();

    Set<String> instanceSet = new HashSet<>(ImmutableList.of("instance_0", "instance_1"));
    monitor.setClusterInstanceStatus(instanceSet, instanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());

    // Create and register the resource monitors the way the pipeline does.
    List<String> resources = ImmutableList.of("ResourceA", "ResourceB");
    monitor.setResourceRebalanceStates(resources, ResourceMonitor.RebalanceStatus.NORMAL);
    monitor.retainResourceMonitor(new HashSet<>(resources));

    Map<String, Map<String, Long>> rejections = new HashMap<>();
    rejections.put("ResourceA", ImmutableMap.of("instance_0", 2L, "instance_1", 3L));
    // "instance_missing" has no monitor: it must be skipped rather than blowing up the pass.
    rejections.put("ResourceB", ImmutableMap.of("instance_0", 4L, "instance_missing", 7L));

    monitor.recordMappingCapacityRejections(rejections);

    ObjectName resourceA = monitor.getObjectName(monitor.getResourceBeanName("ResourceA"));
    ObjectName resourceB = monitor.getObjectName(monitor.getResourceBeanName("ResourceB"));
    // Each resource gets a single fixed attribute holding its total, not one per instance.
    Assert.assertEquals(_server.getAttribute(resourceA, "MappingCapacityRejectionCounter"), 5L);
    Assert.assertEquals(_server.getAttribute(resourceB, "MappingCapacityRejectionCounter"), 11L);

    // Instance counters aggregate that instance's rejections across all resources.
    ObjectName instance0 = monitor.getObjectName(monitor.getInstanceBeanName("instance_0"));
    ObjectName instance1 = monitor.getObjectName(monitor.getInstanceBeanName("instance_1"));
    Assert.assertEquals(_server.getAttribute(instance0, "MappingCapacityRejectionCounter"), 6L);
    Assert.assertEquals(_server.getAttribute(instance1, "MappingCapacityRejectionCounter"), 3L);

    // Counters are cumulative across passes.
    monitor.recordMappingCapacityRejections(
        Collections.singletonMap("ResourceA", ImmutableMap.of("instance_1", 1L)));
    Assert.assertEquals(_server.getAttribute(resourceA, "MappingCapacityRejectionCounter"), 6L);
    Assert.assertEquals(_server.getAttribute(instance1, "MappingCapacityRejectionCounter"), 4L);

    monitor.reset();
  }

  @Test
  public void testSetClusterInstanceStatusActualPartitionGauges() throws Exception {
    String clusterName = "TestCluster_ActualPartitionStatus";
    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();

    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());
    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    int numInstances = 4;
    Set<String> instanceSet = Sets.newHashSet();
    for (int i = 0; i < numInstances; i++) {
      instanceSet.add("instance_" + i);
    }

    // Register instance monitors via setClusterInstanceStatus
    monitor.setClusterInstanceStatus(instanceSet, instanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());

    // Gauges default to 0 before any actual partition count update.
    for (String instance : instanceSet) {
      ObjectName objName = monitor.getObjectName(monitor.getInstanceBeanName(instance));
      Assert.assertTrue(_server.isRegistered(objName));
      Assert.assertEquals(_server.getAttribute(objName, "ActualPartitionGauge"), 0L);
      Assert.assertEquals(_server.getAttribute(objName, "ActualTopStatePartitionGauge"), 0L);
    }

    // instance_3 is intentionally absent, standing in for an instance that is not live.
    Map<String, Long> actualPartitionCounts = Maps.newHashMap();
    actualPartitionCounts.put("instance_0", 10L);
    actualPartitionCounts.put("instance_1", 7L);
    actualPartitionCounts.put("instance_2", 0L);
    Map<String, Long> actualTopStatePartitionCounts = Maps.newHashMap();
    actualTopStatePartitionCounts.put("instance_0", 4L);
    actualTopStatePartitionCounts.put("instance_1", 3L);
    actualTopStatePartitionCounts.put("instance_2", 0L);

    monitor.setClusterInstanceStatus(instanceSet, instanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        actualPartitionCounts, actualTopStatePartitionCounts);

    ObjectName instance0 = monitor.getObjectName(monitor.getInstanceBeanName("instance_0"));
    Assert.assertEquals(_server.getAttribute(instance0, "ActualPartitionGauge"), 10L);
    Assert.assertEquals(_server.getAttribute(instance0, "ActualTopStatePartitionGauge"), 4L);

    ObjectName instance1 = monitor.getObjectName(monitor.getInstanceBeanName("instance_1"));
    Assert.assertEquals(_server.getAttribute(instance1, "ActualPartitionGauge"), 7L);
    Assert.assertEquals(_server.getAttribute(instance1, "ActualTopStatePartitionGauge"), 3L);

    // Instances missing from the supplied maps are reset to 0 rather than left stale.
    ObjectName instance3 = monitor.getObjectName(monitor.getInstanceBeanName("instance_3"));
    Assert.assertEquals(_server.getAttribute(instance3, "ActualPartitionGauge"), 0L);
    Assert.assertEquals(_server.getAttribute(instance3, "ActualTopStatePartitionGauge"), 0L);

    // The actual gauges are independent of the best-possible PartitionGauge on the same bean.
    Assert.assertEquals(_server.getAttribute(instance0, "PartitionGauge"), 0L);
    Assert.assertEquals(_server.getAttribute(instance0, "TopStatePartitionGauge"), 0L);

    // A subsequent update that no longer reports instance_0 must clear its previous value.
    monitor.setClusterInstanceStatus(instanceSet, instanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.singletonMap("instance_1", 5L), Collections.singletonMap("instance_1", 2L));
    Assert.assertEquals(_server.getAttribute(instance0, "ActualPartitionGauge"), 0L);
    Assert.assertEquals(_server.getAttribute(instance0, "ActualTopStatePartitionGauge"), 0L);
    Assert.assertEquals(_server.getAttribute(instance1, "ActualPartitionGauge"), 5L);
    Assert.assertEquals(_server.getAttribute(instance1, "ActualTopStatePartitionGauge"), 2L);

    // An instance registered for the first time gets its counts populated in the same call, so a
    // freshly registered bean never publishes 0 for partitions it is really hosting.
    Set<String> grownInstanceSet = new HashSet<>(instanceSet);
    grownInstanceSet.add("instance_4");
    monitor.setClusterInstanceStatus(grownInstanceSet, grownInstanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.singletonMap("instance_4", 9L), Collections.singletonMap("instance_4", 6L));
    ObjectName instance4 = monitor.getObjectName(monitor.getInstanceBeanName("instance_4"));
    Assert.assertTrue(_server.isRegistered(instance4));
    Assert.assertEquals(_server.getAttribute(instance4, "ActualPartitionGauge"), 9L);
    Assert.assertEquals(_server.getAttribute(instance4, "ActualTopStatePartitionGauge"), 6L);

    // Null maps mean "no information supplied" and must leave the existing gauges untouched,
    // so callers that do not compute these counts cannot zero them out.
    monitor.setClusterInstanceStatus(grownInstanceSet, grownInstanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), null, null);
    Assert.assertEquals(_server.getAttribute(instance4, "ActualPartitionGauge"), 9L);
    Assert.assertEquals(_server.getAttribute(instance4, "ActualTopStatePartitionGauge"), 6L);

    // The backward-compatible overload likewise leaves the actual gauges alone.
    monitor.setClusterInstanceStatus(grownInstanceSet, grownInstanceSet, Collections.emptySet(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap());
    Assert.assertEquals(_server.getAttribute(instance4, "ActualPartitionGauge"), 9L);
    Assert.assertEquals(_server.getAttribute(instance4, "ActualTopStatePartitionGauge"), 6L);

    monitor.reset();
    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName));
  }

  private void verifyCapacityMetrics(ClusterStatusMonitor monitor, Map<String, Double> maxUsageMap,
      Map<String, Map<String, Integer>> instanceCapacityMap)
      throws MalformedObjectNameException, IOException, AttributeNotFoundException, MBeanException,
             ReflectionException, InstanceNotFoundException {
    // Verify results.
    for (Map.Entry<String, Map<String, Integer>> instanceEntry : instanceCapacityMap.entrySet()) {
      String instance = instanceEntry.getKey();
      Map<String, Integer> capacityMap = instanceEntry.getValue();
      String instanceBeanName = String
          .format("%s,%s=%s", monitor.clusterBeanName(), ClusterStatusMonitor.INSTANCE_DN_KEY,
              instance);
      ObjectName instanceObjectName = monitor.getObjectName(instanceBeanName);

      Assert.assertTrue(_server.isRegistered(instanceObjectName));
      Assert.assertEquals(_server.getAttribute(instanceObjectName,
          InstanceMonitor.InstanceMonitorMetric.MAX_CAPACITY_USAGE_GAUGE.metricName()),
          maxUsageMap.get(instance));

      for (Map.Entry<String, Integer> capacityEntry : capacityMap.entrySet()) {
        String capacityKey = capacityEntry.getKey();
        String attributeName = capacityKey + "Gauge";
        Assert.assertEquals((long) _server.getAttribute(instanceObjectName, attributeName),
            (long) instanceCapacityMap.get(instance).get(capacityKey));
      }
    }
  }

  private void verifyMessageMetrics(ClusterStatusMonitor monitor, Map<String, Double> maxUsageMap,
      Map<String, Map<String, Integer>> instanceCapacityMap)
      throws MalformedObjectNameException, IOException, AttributeNotFoundException, MBeanException,
             ReflectionException, InstanceNotFoundException {
    // Verify results.
    for (Map.Entry<String, Map<String, Integer>> instanceEntry : instanceCapacityMap.entrySet()) {
      String instance = instanceEntry.getKey();
      Map<String, Integer> capacityMap = instanceEntry.getValue();
      String instanceBeanName = String
          .format("%s,%s=%s", monitor.clusterBeanName(), ClusterStatusMonitor.INSTANCE_DN_KEY,
              instance);
      ObjectName instanceObjectName = monitor.getObjectName(instanceBeanName);

      Assert.assertTrue(_server.isRegistered(instanceObjectName));
      Assert.assertEquals(_server.getAttribute(instanceObjectName,
          InstanceMonitor.InstanceMonitorMetric.MAX_CAPACITY_USAGE_GAUGE.metricName()),
          maxUsageMap.get(instance));

      for (Map.Entry<String, Integer> capacityEntry : capacityMap.entrySet()) {
        String capacityKey = capacityEntry.getKey();
        String attributeName = capacityKey + "Gauge";
        Assert.assertEquals((long) _server.getAttribute(instanceObjectName, attributeName),
            (long) instanceCapacityMap.get(instance).get(capacityKey));
      }
    }
  }

  @Test
  public void testClusterLevelInstanceOperationCounts() throws Exception {
    String clusterName = "TestCluster";
    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();

    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());

    // Create test instances with different operations
    Map<String, org.apache.helix.model.InstanceConfig> instanceConfigMap = new HashMap<>();

    // 3 instances in ENABLE
    for (int i = 0; i < 3; i++) {
      String instanceName = "instance_enable_" + i;
      org.apache.helix.model.InstanceConfig config = new org.apache.helix.model.InstanceConfig(instanceName);
      org.apache.helix.model.InstanceConfig.InstanceOperation enableOp =
          new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
              .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.ENABLE)
              .build();
      config.setInstanceOperation(enableOp);
      instanceConfigMap.put(instanceName, config);
    }

    // 2 instances in EVACUATE
    for (int i = 0; i < 2; i++) {
      String instanceName = "instance_evacuate_" + i;
      org.apache.helix.model.InstanceConfig config = new org.apache.helix.model.InstanceConfig(instanceName);
      org.apache.helix.model.InstanceConfig.InstanceOperation evacuateOp =
          new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
              .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.EVACUATE)
              .build();
      config.setInstanceOperation(evacuateOp);
      instanceConfigMap.put(instanceName, config);
    }

    // 1 instance in DISABLE
    String instanceName = "instance_disable_0";
    org.apache.helix.model.InstanceConfig config = new org.apache.helix.model.InstanceConfig(instanceName);
    org.apache.helix.model.InstanceConfig.InstanceOperation disableOp =
        new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
            .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE)
            .build();
    config.setInstanceOperation(disableOp);
    instanceConfigMap.put(instanceName, config);

    // 1 instance in SWAP_IN
    instanceName = "instance_swapin_0";
    config = new org.apache.helix.model.InstanceConfig(instanceName);
    org.apache.helix.model.InstanceConfig.InstanceOperation swapInOp =
        new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
            .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.SWAP_IN)
            .build();
    config.setInstanceOperation(swapInOp);
    instanceConfigMap.put(instanceName, config);

    // 1 instance in UNKNOWN
    instanceName = "instance_unknown_0";
    config = new org.apache.helix.model.InstanceConfig(instanceName);
    org.apache.helix.model.InstanceConfig.InstanceOperation unknownOp =
        new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
            .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.UNKNOWN)
            .build();
    config.setInstanceOperation(unknownOp);
    instanceConfigMap.put(instanceName, config);

    // 2 instances with no operation set (should default to ENABLE)
    for (int i = 0; i < 2; i++) {
      instanceName = "instance_noOp_" + i;
      config = new org.apache.helix.model.InstanceConfig(instanceName);
      // Don't set any operation - should default to ENABLE
      instanceConfigMap.put(instanceName, config);
    }

    // Update cluster status with these instances
    monitor.setClusterInstanceStatus(
        instanceConfigMap.keySet(),  // liveInstanceSet
        instanceConfigMap.keySet(),  // instanceSet
        Collections.emptySet(),      // disabledInstanceSet
        Collections.emptyMap(),      // disabledPartitions
        Collections.emptyMap(),      // oldDisabledPartitions
        Collections.emptyMap(),      // tags
        Collections.emptyMap(),      // instanceMessageMap
        instanceConfigMap,           // instanceConfigMap
        Collections.emptyMap()       // errorPartitionCounts
    );

    // Verify cluster-level counts
    // ENABLE: 3 explicit + 2 with no operation = 5
    Assert.assertEquals(monitor.getInstancesInOperationEnableGauge(), 5L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName, "InstancesInOperationEnableGauge"), 5L);

    // EVACUATE: 2
    Assert.assertEquals(monitor.getInstancesInOperationEvacuateGauge(), 2L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName, "InstancesInOperationEvacuateGauge"), 2L);

    // DISABLE: 1
    Assert.assertEquals(monitor.getInstancesInOperationDisableGauge(), 1L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName, "InstancesInOperationDisableGauge"), 1L);

    // SWAP_IN: 1
    Assert.assertEquals(monitor.getInstancesInOperationSwapInGauge(), 1L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName, "InstancesInOperationSwapInGauge"), 1L);

    // UNKNOWN: 1
    Assert.assertEquals(monitor.getInstancesInOperationUnknownGauge(), 1L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName, "InstancesInOperationUnknownGauge"), 1L);

    // Now change some operations and verify counts update
    instanceConfigMap.clear();

    // Change to: 8 ENABLE, 1 EVACUATE, 0 others
    for (int i = 0; i < 8; i++) {
      instanceName = "instance_" + i;
      config = new org.apache.helix.model.InstanceConfig(instanceName);
      org.apache.helix.model.InstanceConfig.InstanceOperation enableOp =
          new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
              .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.ENABLE)
              .build();
      config.setInstanceOperation(enableOp);
      instanceConfigMap.put(instanceName, config);
    }

    instanceName = "instance_evacuate";
    config = new org.apache.helix.model.InstanceConfig(instanceName);
    org.apache.helix.model.InstanceConfig.InstanceOperation evacuateOp =
        new org.apache.helix.model.InstanceConfig.InstanceOperation.Builder()
            .setOperation(org.apache.helix.constants.InstanceConstants.InstanceOperation.EVACUATE)
            .build();
    config.setInstanceOperation(evacuateOp);
    instanceConfigMap.put(instanceName, config);

    monitor.setClusterInstanceStatus(
        instanceConfigMap.keySet(),
        instanceConfigMap.keySet(),
        Collections.emptySet(),
        Collections.emptyMap(),
        Collections.emptyMap(),
        Collections.emptyMap(),
        Collections.emptyMap(),
        instanceConfigMap,
        Collections.emptyMap()
    );

    // Verify updated counts
    Assert.assertEquals(monitor.getInstancesInOperationEnableGauge(), 8L);
    Assert.assertEquals(monitor.getInstancesInOperationEvacuateGauge(), 1L);
    Assert.assertEquals(monitor.getInstancesInOperationDisableGauge(), 0L);
    Assert.assertEquals(monitor.getInstancesInOperationSwapInGauge(), 0L);
    Assert.assertEquals(monitor.getInstancesInOperationUnknownGauge(), 0L);

    monitor.reset();
  }

  @Test
  public void testInstancesUnderInstanceOperationMaintenanceGauge() throws Exception {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestMaintenanceMarkerGaugeCluster");
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());
    Assert.assertEquals(monitor.getInstancesUnderInstanceOperationMaintenanceGauge(), 0L);

    long now = System.currentTimeMillis();
    long oneHourMs = 3_600_000L;
    Map<String, InstanceConfig> instanceConfigMap = new HashMap<>();
    // A valid marker counts whether the instance is live or not and whatever its operation is,
    // because that is how the budget it is checked against counts it.
    instanceConfigMap.put("markedLive", configWithMarker("markedLive", now + oneHourMs));
    InstanceConfig markedDisabled = configWithMarker("markedDisabledOffline", now + oneHourMs);
    markedDisabled.setInstanceOperation(
        org.apache.helix.constants.InstanceConstants.InstanceOperation.DISABLE);
    instanceConfigMap.put("markedDisabledOffline", markedDisabled);
    // An expired marker is still on the config but exempts nothing, so it must not count.
    instanceConfigMap.put("expired", configWithMarker("expired", now - 1L));
    instanceConfigMap.put("unmarked", new InstanceConfig("unmarked"));
    Set<String> liveInstances =
        new HashSet<>(ImmutableList.of("markedLive", "expired", "unmarked"));

    updateInstanceStatus(monitor, liveInstances, instanceConfigMap);
    Assert.assertEquals(monitor.getInstancesUnderInstanceOperationMaintenanceGauge(), 2L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName,
        "InstancesUnderInstanceOperationMaintenanceGauge"), 2L);

    // A gauge, not a counter: clearing a marker lowers it on the next refresh.
    instanceConfigMap.get("markedLive").setInstanceOperationMaintenanceUntilMs(
        InstanceConfig.INSTANCE_OPERATION_MAINTENANCE_NOT_SET);
    updateInstanceStatus(monitor, liveInstances, instanceConfigMap);
    Assert.assertEquals(monitor.getInstancesUnderInstanceOperationMaintenanceGauge(), 1L);
    Assert.assertEquals(_server.getAttribute(clusterMonitorObjName,
        "InstancesUnderInstanceOperationMaintenanceGauge"), 1L);

    // A new leader must not inherit the previous leadership period's count.
    monitor.reset();
    Assert.assertEquals(monitor.getInstancesUnderInstanceOperationMaintenanceGauge(), 0L);
  }

  private static InstanceConfig configWithMarker(String instanceName, long untilMs) {
    InstanceConfig config = new InstanceConfig(instanceName);
    config.setInstanceOperationMaintenanceUntilMs(untilMs);
    return config;
  }

  private static void updateInstanceStatus(ClusterStatusMonitor monitor, Set<String> liveInstances,
      Map<String, InstanceConfig> instanceConfigMap) {
    monitor.setClusterInstanceStatus(new HashSet<>(liveInstances),
        new HashSet<>(instanceConfigMap.keySet()), Collections.emptySet(), Collections.emptyMap(),
        Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), instanceConfigMap,
        Collections.emptyMap());
  }

  @Test
  public void testWagedFailureCategoryCountersStartAtZero() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedCategoriesCluster");
    Assert.assertEquals(monitor.getWagedFailureCapacityDeficitCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureNoCandidateNodeCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureInvalidResourceConfigCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureInvalidClusterConfigCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureMetadataStoreIoCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureAlgorithmInternalCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureAsyncExecutionCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureUnknownCounter(), 0L);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedInternalFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFallbackInUseGauge(), 0L);
  }

  @Test
  public void testWagedFailureCategoryReportRoutesToCorrectCountersAndRollup() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedRoutingCluster");

    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.CAPACITY_DEFICIT);
    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.CAPACITY_DEFICIT);
    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.NO_CANDIDATE_NODE);
    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.METADATA_STORE_IO);

    Assert.assertEquals(monitor.getWagedFailureCapacityDeficitCounter(), 2L);
    Assert.assertEquals(monitor.getWagedFailureNoCandidateNodeCounter(), 1L);
    Assert.assertEquals(monitor.getWagedFailureMetadataStoreIoCounter(), 1L);
    // Rollup: 3 customer-actionable (2 capacity + 1 candidate-node), 1 internal (metadata store).
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureCounter(), 3L);
    Assert.assertEquals(monitor.getWagedInternalFailureCounter(), 1L);
    // Unrelated counters should be untouched.
    Assert.assertEquals(monitor.getWagedFailureInvalidResourceConfigCounter(), 0L);
    Assert.assertEquals(monitor.getWagedFailureAsyncExecutionCounter(), 0L);
  }

  @Test
  public void testReportWagedFailureByCategoryHandlesNullAsUnknown() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedNullCategoryCluster");
    monitor.reportWagedFailureByCategory(null);
    Assert.assertEquals(monitor.getWagedFailureUnknownCounter(), 1L);
    Assert.assertEquals(monitor.getWagedInternalFailureCounter(), 1L);
  }

  @Test
  public void testWagedFallbackInUseGaugeReflectsLatestSetter() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedFallbackGaugeCluster");
    Assert.assertEquals(monitor.getWagedFallbackInUseGauge(), 0L);
    monitor.setWagedFallbackInUseGauge(true);
    Assert.assertEquals(monitor.getWagedFallbackInUseGauge(), 1L);
    monitor.setWagedFallbackInUseGauge(false);
    Assert.assertEquals(monitor.getWagedFallbackInUseGauge(), 0L);
  }

  @Test
  public void testControllerEventQueueSizeGaugeStartsAtZero() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestControllerEventQueueGaugeCluster");
    Assert.assertEquals(monitor.getControllerEventQueueSizeGauge(), 0L);
  }

  @Test
  public void testControllerEventQueueSizeGaugeReflectsLatestSetter() {
    ClusterStatusMonitor monitor =
        new ClusterStatusMonitor("TestControllerEventQueueGaugeSetterCluster");
    Assert.assertEquals(monitor.getControllerEventQueueSizeGauge(), 0L);
    monitor.setControllerEventQueueSizeGauge(7L);
    Assert.assertEquals(monitor.getControllerEventQueueSizeGauge(), 7L);
    // Gauge is reversible: draining the pipeline takes it back down to 0.
    monitor.setControllerEventQueueSizeGauge(0L);
    Assert.assertEquals(monitor.getControllerEventQueueSizeGauge(), 0L);
  }

  @Test
  public void testControllerEventQueueSizeGaugeResetsToZeroOnLeadershipChange() {
    ClusterStatusMonitor monitor =
        new ClusterStatusMonitor("TestControllerEventQueueGaugeResetCluster");
    monitor.setControllerEventQueueSizeGauge(5L);
    Assert.assertEquals(monitor.getControllerEventQueueSizeGauge(), 5L);
    // reset() runs on leadership change / monitor teardown. Because the monitor instance is reused
    // across leadership periods, a backlog left over from a prior leader must be zeroed here;
    // otherwise the re-registered bean would re-report it after re-election until the next
    // enqueue/dequeue refreshes the gauge.
    monitor.reset();
    Assert.assertEquals(monitor.getControllerEventQueueSizeGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeStartsAtZero() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledStartCluster");
    // No queue backlog and no pipeline completion reported yet: no baseline, so not stalled.
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeZeroWhenQueueEmpty() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledIdleCluster");
    // Empty queue but a stale last-completion timestamp: an idle controller is healthy, not wedged.
    monitor.setControllerEventQueueSizeGauge(0L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis() - 60000L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeZeroWhenProgressing() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledBusyCluster");
    // Non-empty queue but a pipeline completed just now: busy-but-progressing, not wedged.
    monitor.setControllerEventQueueSizeGauge(5L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis());
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeZeroWithoutBaseline() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledNoBaselineCluster");
    // Non-empty queue but no pipeline completion ever reported (timestamp 0): treated as no data.
    monitor.setControllerEventQueueSizeGauge(5L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeOneWhenWedged() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledWedgedCluster");
    // Non-empty queue whose pipeline last completed longer ago than the (explicitly set) stall
    // threshold: the controller holds events but is not draining them, i.e. wedged.
    monitor.setPipelineStallThresholdMs(5000L);
    monitor.setControllerEventQueueSizeGauge(3L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis() - 6000L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 1L);
  }

  @Test
  public void testControllerPipelineStalledGaugeOneWhenPipelineThreadDead() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledDeadThreadCluster");
    // Queue has pending work and a pipeline completed just now (well within the threshold), but the
    // DEFAULT pipeline thread is dead: the definitive zombie is flagged immediately, no threshold
    // wait, and independent of how recent the last completion was.
    monitor.setControllerEventQueueSizeGauge(1L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis());
    monitor.setPipelineLivenessSupplier(() -> false);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 1L);
  }

  @Test
  public void testControllerPipelineStalledGaugeZeroDuringLongHealthyRun() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledLongRunCluster");
    // A long-but-healthy rebalance: the thread is alive, the queue has events piled up behind the
    // in-progress run, and the last completion is 2 minutes ago. With the default threshold (5 min)
    // above the worst-case run, this must NOT be flagged (the reviewer's false-positive scenario).
    monitor.setControllerEventQueueSizeGauge(4L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis() - 120000L);
    monitor.setPipelineLivenessSupplier(() -> true);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeZeroWhenThreadDeadButQueueEmpty() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledDeadIdleCluster");
    // Even a dead thread is not "wedged" when there is no pending work to process.
    monitor.setControllerEventQueueSizeGauge(0L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis() - 600000L);
    monitor.setPipelineLivenessSupplier(() -> false);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeResetsToZeroOnLeadershipChange() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledResetCluster");
    monitor.setPipelineStallThresholdMs(5000L);
    monitor.setControllerEventQueueSizeGauge(3L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis() - 6000L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 1L);
    // reset() zeroes the progress timestamp so a re-registered bean does not report a stale stall.
    monitor.reset();
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
  }

  @Test
  public void testControllerPipelineStalledGaugeHonorsConfiguredThreshold() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestPipelineStalledThresholdCluster");
    monitor.setControllerEventQueueSizeGauge(2L);
    monitor.setLastPipelineEndTimestamp(System.currentTimeMillis() - 6000L); // 6s since last run
    // With a 10s threshold, a 6s gap is not yet stalled.
    monitor.setPipelineStallThresholdMs(10000L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 0L);
    // Tightening the threshold to 3s makes the same 6s gap count as stalled.
    monitor.setPipelineStallThresholdMs(3000L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 1L);
    // A non-positive threshold is ignored (keeps the last valid value), so it stays stalled.
    monitor.setPipelineStallThresholdMs(0L);
    Assert.assertEquals(monitor.getControllerPipelineStalledGauge(), 1L);
  }

  @Test
  public void testWagedHardConstraintCountersStartAtZero() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedHardConstraintCluster");
    Assert.assertEquals(monitor.getWagedHardConstraintFaultZoneFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintNodeCapacityFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintNodeMaxPartitionLimitFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintReplicaActivateFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintSamePartitionOnInstanceFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintValidGroupTagFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintUnknownFailureCounter(), 0L);
  }

  @Test
  public void testReportWagedHardConstraintFailureIncrementsCorrectCounter() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedHardConstraintReportingCluster");

    monitor.reportWagedHardConstraintFailure(
        org.apache.helix.controller.rebalancer.waged.constraints.HardConstraint.Type.FAULT_ZONE);
    monitor.reportWagedHardConstraintFailure(
        org.apache.helix.controller.rebalancer.waged.constraints.HardConstraint.Type.FAULT_ZONE);
    monitor.reportWagedHardConstraintFailure(
        org.apache.helix.controller.rebalancer.waged.constraints.HardConstraint.Type.VALID_GROUP_TAG);

    Assert.assertEquals(monitor.getWagedHardConstraintFaultZoneFailureCounter(), 2L);
    Assert.assertEquals(monitor.getWagedHardConstraintValidGroupTagFailureCounter(), 1L);
    // Unrelated buckets stay at zero.
    Assert.assertEquals(monitor.getWagedHardConstraintNodeCapacityFailureCounter(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintReplicaActivateFailureCounter(), 0L);
  }

  @Test
  public void testReportWagedHardConstraintFailureHandlesNullAsUnknown() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedHardConstraintNullCluster");
    monitor.reportWagedHardConstraintFailure(null);
    Assert.assertEquals(monitor.getWagedHardConstraintUnknownFailureCounter(), 1L);
  }

  @Test
  public void testWagedHardConstraintBlockingGaugesAreReversible() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedBlockingCluster");

    // All blocking gauges start at 0.
    Assert.assertEquals(monitor.getWagedHardConstraintFaultZoneBlockingGauge(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintNodeCapacityBlockingGauge(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintValidGroupTagBlockingGauge(), 0L);

    // A failed run flags its blocking reason; unrelated reasons stay 0.
    monitor.updateWagedHardConstraintBlocking(Collections.singleton(HardConstraint.Type.FAULT_ZONE));
    Assert.assertEquals(monitor.getWagedHardConstraintFaultZoneBlockingGauge(), 1L);
    Assert.assertEquals(monitor.getWagedHardConstraintNodeCapacityBlockingGauge(), 0L);
    Assert.assertEquals(monitor.getWagedHardConstraintValidGroupTagBlockingGauge(), 0L);

    // A subsequent clean run resets every gauge to 0 -- the reversibility that distinguishes a
    // transient blocker from a persistent one (the whole point of this signal).
    monitor.updateWagedHardConstraintBlocking(Collections.emptySet());
    Assert.assertEquals(monitor.getWagedHardConstraintFaultZoneBlockingGauge(), 0L);

    // The snapshot replaces (not accumulates): a new reason flips on while the prior one flips off.
    monitor.updateWagedHardConstraintBlocking(
        Collections.singleton(HardConstraint.Type.VALID_GROUP_TAG));
    Assert.assertEquals(monitor.getWagedHardConstraintValidGroupTagBlockingGauge(), 1L);
    Assert.assertEquals(monitor.getWagedHardConstraintFaultZoneBlockingGauge(), 0L);

    // null is treated as a clean run (reset all).
    monitor.updateWagedHardConstraintBlocking(null);
    Assert.assertEquals(monitor.getWagedHardConstraintValidGroupTagBlockingGauge(), 0L);
  }

  @Test
  public void testWagedFailureRollupGaugesAreReversible() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedRollupGaugeCluster");

    // Both rollup gauges start at 0.
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 0L);
    Assert.assertEquals(monitor.getWagedInternalFailureGauge(), 0L);

    // A customer-actionable failure flips only the customer gauge to 1.
    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.CAPACITY_DEFICIT);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 1L);
    Assert.assertEquals(monitor.getWagedInternalFailureGauge(), 0L);

    // A Helix-internal failure flips the internal gauge (both can be "currently failing" at once).
    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.METADATA_STORE_IO);
    Assert.assertEquals(monitor.getWagedInternalFailureGauge(), 1L);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 1L);

    // A clean computation resets both gauges to 0 -- the reversibility the counters lack.
    monitor.resetWagedFailureRollupGauges();
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 0L);
    Assert.assertEquals(monitor.getWagedInternalFailureGauge(), 0L);

    // The monotonic rollup counters are NOT touched by the gauge reset -- they keep the lifetime tally.
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureCounter(), 1L);
    Assert.assertEquals(monitor.getWagedInternalFailureCounter(), 1L);
  }

  @Test
  public void testWagedBaselineComputeFailingGaugeIsReversible() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedBaselineGaugeCluster");

    // Starts at 0.
    Assert.assertEquals(monitor.getWagedBaselineComputeFailingGauge(), 0L);

    // A failed Baseline computation flips it to 1.
    monitor.updateWagedBaselineComputeFailing(true);
    Assert.assertEquals(monitor.getWagedBaselineComputeFailingGauge(), 1L);

    // A later successful Baseline computation resets it to 0 -- reversible, like the serving gauges.
    monitor.updateWagedBaselineComputeFailing(false);
    Assert.assertEquals(monitor.getWagedBaselineComputeFailingGauge(), 0L);
  }

  @Test
  public void testWagedRebalanceOverwriteFailingGaugeIsReversible() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedOverwriteGaugeCluster");

    // Starts at 0 -- gives the delayed-rebalance-overwrite phase its own alertable signal instead of
    // sharing the fallback gauge with emergency.
    Assert.assertEquals(monitor.getWagedRebalanceOverwriteFailingGauge(), 0L);

    // A failed overwrite computation flips it to 1.
    monitor.updateWagedRebalanceOverwriteFailing(true);
    Assert.assertEquals(monitor.getWagedRebalanceOverwriteFailingGauge(), 1L);

    // A later successful (or not-needed) overwrite computation resets it to 0.
    monitor.updateWagedRebalanceOverwriteFailing(false);
    Assert.assertEquals(monitor.getWagedRebalanceOverwriteFailingGauge(), 0L);
  }

  @Test
  public void testWagedInstanceTagIsolationSkippedResourcesGauge() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedIsolationGaugeCluster");
    Set<String> resources = ImmutableSet.of("R0", "R1", "R2");
    long generation = monitor.configureWagedInstanceTagIsolation(true, resources);

    // A resource two scopes skip counts once, and a healthy scope clears only its own report.
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.GLOBAL_BASELINE, ImmutableSet.of("R0"));
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.EMERGENCY, ImmutableSet.of("R0", "R1"));
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.PARTIAL, Collections.emptySet());
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 2L);
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.EMERGENCY, Collections.emptySet());
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 1L);

    // A removed resource stops counting, and a report that started before the removal cannot add
    // it back.
    Assert.assertEquals(
        monitor.configureWagedInstanceTagIsolation(true, ImmutableSet.of("R1", "R2")), generation);
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 0L);
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.GLOBAL_BASELINE, ImmutableSet.of("R0", "R2"));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 1L);

    // A reset, as on a leadership change, drops every report and any still in flight.
    monitor.reset();
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 0L);
    long next = monitor.configureWagedInstanceTagIsolation(true, resources);
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.PARTIAL, ImmutableSet.of("R1"));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 0L);

    // Turning isolation off clears it too. Nothing is reported while it is off, nor once it is
    // back on by a calculation that started before.
    monitor.updateWagedInstanceTagIsolationSkippedResources(next, RebalanceScopeType.PARTIAL,
        ImmutableSet.of("R1"));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 1L);
    monitor.configureWagedInstanceTagIsolation(false, resources);
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 0L);
    monitor.updateWagedInstanceTagIsolationSkippedResources(next, RebalanceScopeType.PARTIAL,
        ImmutableSet.of("R1"));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 0L);
    monitor.configureWagedInstanceTagIsolation(true, resources);
    monitor.updateWagedInstanceTagIsolationSkippedResources(next, RebalanceScopeType.PARTIAL,
        ImmutableSet.of("R1"));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationSkippedResourcesGauge(), 0L);
  }

  @Test
  public void testWagedInstanceTagIsolationResourceAndShareBlockGauges() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedIsolationResourceCluster");
    Set<String> resources = ImmutableSet.of("R0", "R1");
    long generation = monitor.configureWagedInstanceTagIsolation(true, resources);
    monitor.updateRebalancerStats("R0", 0L, 0L, 0L, 0L, false);

    // Each resource's own gauge follows the reports, also on a monitor created after them.
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.PARTIAL, resources);
    monitor.updateRebalancerStats("R1", 0L, 0L, 0L, 0L, false);
    Assert.assertEquals(monitor.getResourceMonitor("R0").getInstanceTagIsolationSkippedGauge(), 1L);
    Assert.assertEquals(monitor.getResourceMonitor("R1").getInstanceTagIsolationSkippedGauge(), 1L);
    monitor.updateWagedInstanceTagIsolationSkippedResources(generation,
        RebalanceScopeType.PARTIAL, ImmutableSet.of("R1"));
    Assert.assertEquals(monitor.getResourceMonitor("R0").getInstanceTagIsolationSkippedGauge(), 0L);

    // The share blocks follow the last baseline. A failure isolation contained counts in its
    // category, without lighting the serving gauges.
    monitor.updateWagedInstanceTagIsolationShareBlocks(generation, 1);
    Assert.assertTrue(monitor.countWagedContainedFailure(generation, CAPACITY_DEFICIT));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationShareBlocksGauge(), 1L);
    Assert.assertEquals(monitor.getWagedFailureCapacityDeficitCounter(), 1L);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 0L);

    // Neither counts for a calculation that started before a reset, nor while isolation is off.
    monitor.reset();
    monitor.updateWagedInstanceTagIsolationShareBlocks(generation, 2);
    Assert.assertFalse(monitor.countWagedContainedFailure(generation, CAPACITY_DEFICIT));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationShareBlocksGauge(), 0L);
    Assert.assertEquals(monitor.getWagedFailureCapacityDeficitCounter(), 0L);
    long off = monitor.configureWagedInstanceTagIsolation(false, resources);
    monitor.updateWagedInstanceTagIsolationShareBlocks(off, 2);
    Assert.assertFalse(monitor.countWagedContainedFailure(off, CAPACITY_DEFICIT));
    Assert.assertEquals(monitor.getWagedInstanceTagIsolationShareBlocksGauge(), 0L);
  }

  @Test
  public void testIncrementWagedFailureCategoryCountDoesNotLightRollupGauge() {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("TestWagedBaselineScopeCluster");

    // Counter-only path (used by the Baseline phase): ticks the counters but must NOT light the
    // reversible serving rollup gauge -- a stale baseline must not page the customer while serving
    // (partial) is healthy.
    monitor.incrementWagedFailureCategoryCount(
        org.apache.helix.HelixRebalanceException.FailureCategory.CAPACITY_DEFICIT);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureCounter(), 1L);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 0L);

    // The combined serving-scope path (partial / emergency) ticks the counter AND lights the gauge.
    monitor.reportWagedFailureByCategory(
        org.apache.helix.HelixRebalanceException.FailureCategory.CAPACITY_DEFICIT);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureCounter(), 2L);
    Assert.assertEquals(monitor.getWagedCustomerActionableFailureGauge(), 1L);
  }

  @Test
  public void testClusterCapacityUsageGauge() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());
    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    // Before any update the gauge is 0.0 and is exposed over JMX as a Double attribute.
    Object initial =
        _server.getAttribute(clusterMonitorObjName, "EstimatedMaxClusterCapacityUsageGauge");
    Assert.assertTrue(initial instanceof Double);
    Assert.assertEquals((double) initial, 0.0d, 0.0d);

    // A normal near-capacity reading round-trips through both the getter and the MBean attribute.
    monitor.updateClusterCapacityUsage(0.83d);
    Assert.assertEquals(monitor.getEstimatedMaxClusterCapacityUsageGauge(), 0.83d, 0.0d);
    Object usage =
        _server.getAttribute(clusterMonitorObjName, "EstimatedMaxClusterCapacityUsageGauge");
    Assert.assertTrue(usage instanceof Double);
    Assert.assertEquals((double) usage, 0.83d, 0.0d);

    // Over-subscription (> 1.0) is preserved, not clamped, so operators see how far over capacity.
    monitor.updateClusterCapacityUsage(1.25d);
    Object oversubscribed =
        _server.getAttribute(clusterMonitorObjName, "EstimatedMaxClusterCapacityUsageGauge");
    Assert.assertEquals((double) oversubscribed, 1.25d, 0.0d);

    monitor.reset();
    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName),
        "Cluster monitor should be unregistered after reset");

    System.out.println("END " + clusterName + " at " + new Date(System.currentTimeMillis()));
  }

  @Test
  public void testWeightedUsageStatsGauges() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName clusterMonitorObjName = monitor.getObjectName(monitor.clusterBeanName());
    Assert.assertTrue(_server.isRegistered(clusterMonitorObjName));

    // All eight distribution gauges start at 0.0 and are exposed over JMX as Double attributes.
    String[] attributes = new String[] {
        "WeightedPartitionUsageMaxGauge", "WeightedPartitionUsageMeanGauge",
        "WeightedPartitionUsageMinGauge", "WeightedPartitionUsageMaxMeanRatioGauge",
        "WeightedTopStateUsageMaxGauge", "WeightedTopStateUsageMeanGauge",
        "WeightedTopStateUsageMinGauge", "WeightedTopStateUsageMaxMeanRatioGauge"};
    for (String attribute : attributes) {
      Object value = _server.getAttribute(clusterMonitorObjName, attribute);
      Assert.assertTrue(value instanceof Double, attribute + " should be a Double");
      Assert.assertEquals((double) value, 0.0d, 0.0d, attribute + " should start at 0.0");
    }

    // Partition and top-state distributions are updated together and read back independently.
    monitor.updateWeightedCapacityUsageStats(
        new ClusterStatusMonitor.WeightedUsageStats(0.9d, 0.6d, 0.3d, 1.5d),
        new ClusterStatusMonitor.WeightedUsageStats(0.8d, 0.5d, 0.0d, 1.6d));

    Assert.assertEquals(monitor.getWeightedPartitionUsageMaxGauge(), 0.9d, 0.0d);
    Assert.assertEquals(monitor.getWeightedPartitionUsageMeanGauge(), 0.6d, 0.0d);
    Assert.assertEquals(monitor.getWeightedPartitionUsageMinGauge(), 0.3d, 0.0d);
    Assert.assertEquals(monitor.getWeightedPartitionUsageMaxMeanRatioGauge(), 1.5d, 0.0d);
    Assert.assertEquals(monitor.getWeightedTopStateUsageMaxGauge(), 0.8d, 0.0d);
    Assert.assertEquals(monitor.getWeightedTopStateUsageMeanGauge(), 0.5d, 0.0d);
    Assert.assertEquals(monitor.getWeightedTopStateUsageMinGauge(), 0.0d, 0.0d);
    // Max-to-mean ratio stays defined even when an instance is idle (min == 0).
    Assert.assertEquals(monitor.getWeightedTopStateUsageMaxMeanRatioGauge(), 1.6d, 0.0d);

    // The updated values also round-trip through the JMX attributes.
    Assert.assertEquals((double) _server
        .getAttribute(clusterMonitorObjName, "WeightedPartitionUsageMaxMeanRatioGauge"), 1.5d, 0.0d);
    Assert.assertEquals((double) _server
        .getAttribute(clusterMonitorObjName, "WeightedTopStateUsageMaxGauge"), 0.8d, 0.0d);

    monitor.reset();
    Assert.assertFalse(_server.isRegistered(clusterMonitorObjName),
        "Cluster monitor should be unregistered after reset");

    System.out.println("END " + clusterName + " at " + new Date(System.currentTimeMillis()));
  }

  @Test
  public void testCapacityKeyUsageStatsGauges() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    ObjectName cuObjName = getCapacityKeyUsageObjectName(monitor, "CU");
    ObjectName diskObjName = getCapacityKeyUsageObjectName(monitor, "DISK");
    Assert.assertFalse(_server.isRegistered(cuObjName));
    Assert.assertFalse(_server.isRegistered(diskObjName));

    // One MBean per capacity key, each with its own partition and top-state distributions.
    monitor.updateCapacityKeyUsageStats(
        ImmutableMap.of("CU", new ClusterStatusMonitor.WeightedUsageStats(0.9d, 0.6d, 0.3d, 1.5d),
            "DISK", new ClusterStatusMonitor.WeightedUsageStats(0.5d, 0.4d, 0.3d, 1.25d)),
        ImmutableMap.of("CU", new ClusterStatusMonitor.WeightedUsageStats(0.8d, 0.4d, 0.0d, 2.0d),
            "DISK", new ClusterStatusMonitor.WeightedUsageStats(0.2d, 0.2d, 0.2d, 1.0d)));
    Assert.assertTrue(_server.isRegistered(cuObjName));
    Assert.assertTrue(_server.isRegistered(diskObjName));
    Assert.assertEquals(_server.getAttribute(cuObjName, "SensorName"),
        "CapacityKeyUsage." + clusterName + ".CU");
    assertCapacityKeyUsageGauges(cuObjName, 0.9d, 0.6d, 0.3d, 1.5d, 0.8d, 0.4d, 0.0d, 2.0d);
    assertCapacityKeyUsageGauges(diskObjName, 0.5d, 0.4d, 0.3d, 1.25d, 0.2d, 0.2d, 0.2d, 1.0d);
    // The cluster-level gauges are not changed by the per-key ones.
    Assert.assertEquals(monitor.getWeightedTopStateUsageMaxMeanRatioGauge(), 0.0d, 0.0d);

    // A later update overwrites the values, a key without top-state data reports 0.0 for those
    // gauges, and the MBean of a key that is no longer reported is unregistered.
    monitor.updateCapacityKeyUsageStats(
        ImmutableMap.of("CU", new ClusterStatusMonitor.WeightedUsageStats(0.7d, 0.7d, 0.7d, 1.0d)),
        Collections.emptyMap());
    Assert.assertTrue(_server.isRegistered(cuObjName));
    Assert.assertFalse(_server.isRegistered(diskObjName));
    assertCapacityKeyUsageGauges(cuObjName, 0.7d, 0.7d, 0.7d, 1.0d, 0.0d, 0.0d, 0.0d, 0.0d);

    // No data (e.g. no capacity keys) unregisters all the per-key MBeans.
    monitor.updateCapacityKeyUsageStats(null, null);
    Assert.assertFalse(_server.isRegistered(cuObjName));

    // reset() unregisters the per-key MBeans along with the cluster MBean.
    monitor.updateCapacityKeyUsageStats(
        ImmutableMap.of("DISK",
            new ClusterStatusMonitor.WeightedUsageStats(0.5d, 0.5d, 0.5d, 1.0d)),
        ImmutableMap.of("DISK",
            new ClusterStatusMonitor.WeightedUsageStats(0.3d, 0.2d, 0.1d, 1.5d)));
    assertCapacityKeyUsageGauges(diskObjName, 0.5d, 0.5d, 0.5d, 1.0d, 0.3d, 0.2d, 0.1d, 1.5d);
    monitor.reset();
    Assert.assertFalse(_server.isRegistered(diskObjName));
    Assert.assertFalse(_server.isRegistered(monitor.getObjectName(monitor.clusterBeanName())));

    System.out.println("END " + clusterName + " at " + new Date(System.currentTimeMillis()));
  }

  @Test
  public void testCapacityKeyUsageStatsGaugesForSpecialKeys() throws Exception {
    String className = TestHelper.getTestClassName();
    String methodName = TestHelper.getTestMethodName();
    String clusterName = className + "_" + methodName;

    System.out.println("START " + clusterName + " at " + new Date(System.currentTimeMillis()));

    ClusterStatusMonitor monitor = new ClusterStatusMonitor(clusterName);
    monitor.active();
    // "Q*" and "Q?" would make the ObjectName a pattern, and ':', '=' and ',' are not allowed in an
    // unquoted value. Such keys are quoted, like resource names, and every key is updated.
    List<String> specialKeys = ImmutableList.of("Q*", "Q?", "a:b", "a=b", "a,b");
    List<String> keys = new ArrayList<>(specialKeys);
    keys.addAll(ImmutableList.of("CU", "DISK", "PARTCOUNT"));
    for (double scale : new double[] {1.0d, 2.0d}) {
      Map<String, ClusterStatusMonitor.WeightedUsageStats> stats = new HashMap<>();
      for (String key : keys) {
        stats.put(key, new ClusterStatusMonitor.WeightedUsageStats(0.4d * scale, 0.2d * scale,
            0.1d * scale, 2.0d));
      }
      monitor.updateCapacityKeyUsageStats(stats, stats);
    }

    List<ObjectName> objectNames = new ArrayList<>();
    for (String key : keys) {
      String beanKey = specialKeys.contains(key) ? ObjectName.quote(key) : key;
      ObjectName objectName = monitor.getObjectName(String.format("%s,%s=%s",
          monitor.clusterBeanName(), CapacityKeyUsageMonitor.CAPACITY_KEY_DN_KEY, beanKey));
      Assert.assertEquals(_server.getAttribute(objectName, "SensorName"),
          "CapacityKeyUsage." + clusterName + "." + key);
      assertCapacityKeyUsageGauges(objectName, 0.8d, 0.4d, 0.2d, 2.0d, 0.8d, 0.4d, 0.2d, 2.0d);
      objectNames.add(objectName);
    }

    monitor.reset();
    for (ObjectName objectName : objectNames) {
      Assert.assertFalse(_server.isRegistered(objectName), objectName.toString());
    }

    System.out.println("END " + clusterName + " at " + new Date(System.currentTimeMillis()));
  }

  private static ObjectName getCapacityKeyUsageObjectName(ClusterStatusMonitor monitor,
      String capacityKey) throws MalformedObjectNameException {
    return monitor.getObjectName(String.format("%s,%s=%s", monitor.clusterBeanName(),
        CapacityKeyUsageMonitor.CAPACITY_KEY_DN_KEY, capacityKey));
  }

  private static void assertCapacityKeyUsageGauges(ObjectName objectName, double... expected)
      throws Exception {
    String[] attributes = new String[] {
        "WeightedPartitionUsageMaxGauge", "WeightedPartitionUsageMeanGauge",
        "WeightedPartitionUsageMinGauge", "WeightedPartitionUsageMaxMeanRatioGauge",
        "WeightedTopStateUsageMaxGauge", "WeightedTopStateUsageMeanGauge",
        "WeightedTopStateUsageMinGauge", "WeightedTopStateUsageMaxMeanRatioGauge"};
    Assert.assertEquals(expected.length, attributes.length);
    for (int i = 0; i < attributes.length; i++) {
      Object value = _server.getAttribute(objectName, attributes[i]);
      Assert.assertTrue(value instanceof Double, attributes[i] + " should be a Double");
      Assert.assertEquals((double) value, expected[i], 0.0d, attributes[i]);
    }
  }

  @Test
  public void testAutoPauseMonitorQuotesOnlyWhenNeededAndResetClearsCounters() throws Exception {
    ClusterStatusMonitor monitor = new ClusterStatusMonitor("AutoPauseQuoteTest");
    monitor.active();
    ObjectName plain = monitor.getObjectName(monitor.clusterBeanName()
        + ",autoPauseRule=rule,autoPauseTrigger=DOWN_INSTANCES");
    try {
      Map<String, Map<String, double[]>> metrics = new HashMap<>();
      metrics.put("rule", Collections.singletonMap("DOWN_INSTANCES", new double[] {1.0, 1.0}));
      monitor.updateAutoPauseMetrics(metrics);
      Assert.assertTrue(_server.isRegistered(plain));

      monitor.invalidateAutoPauseMetrics();
      Assert.assertEquals(_server.getAttribute(plain, "ValueRatioGauge"), -1.0);
      Assert.assertEquals(_server.getAttribute(plain, "WindowProgressGauge"), -1.0);

      monitor.incrementAutoPauseTriggered();
      monitor.incrementAutoPauseWouldFire();
      monitor.incrementAutoPauseWriteFailure();
      monitor.incrementAutoPauseSkippedUnhealthy();
      monitor.setAutoPaused(true);
      monitor.reset();
      Assert.assertEquals(monitor.getAutoPauseTriggeredCounter(), 0L);
      Assert.assertEquals(monitor.getAutoPauseWouldFireCounter(), 0L);
      Assert.assertEquals(monitor.getAutoPauseWriteFailureCounter(), 0L);
      Assert.assertEquals(monitor.getAutoPauseSkippedUnhealthyCounter(), 0L);
      Assert.assertEquals(monitor.getAutoPaused(), 0L);
    } finally {
      monitor.reset();
    }
  }
}
