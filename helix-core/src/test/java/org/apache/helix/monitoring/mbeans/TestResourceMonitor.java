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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import javax.management.AttributeNotFoundException;
import javax.management.InstanceNotFoundException;
import javax.management.JMException;
import javax.management.MBeanException;
import javax.management.MBeanServerConnection;
import javax.management.ObjectName;
import javax.management.ReflectionException;

import com.google.common.collect.ImmutableMap;
import org.apache.helix.TestHelper;
import org.apache.helix.model.ResourceConfig;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.model.BuiltInStateModelDefinitions;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.model.StateModelDefinition;
import org.apache.helix.tools.DefaultIdealStateCalculator;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestResourceMonitor {
  String _clusterName = "Test-cluster";
  String _dbName = "TestDB";
  int _replicas = 3;
  int _partitions = 50;

  @Test()
  public void testReportData() throws JMException {
    final int n = 5;
    ResourceMonitor monitor =
        new ResourceMonitor(_clusterName, _dbName, new ObjectName("testDomain:key=value"));
    monitor.register();

    try {
      List<String> instances = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        String instance = "localhost_" + (12918 + i);
        instances.add(instance);
      }

      ZNRecord idealStateRecord = DefaultIdealStateCalculator
          .calculateIdealState(instances, _partitions, _replicas - 1, _dbName, "MASTER", "SLAVE");
      IdealState idealState = new IdealState(deepCopyZNRecord(idealStateRecord));
      idealState.setMinActiveReplicas(_replicas - 1);
      ExternalView externalView = new ExternalView(deepCopyZNRecord(idealStateRecord));
      StateModelDefinition stateModelDef =
          BuiltInStateModelDefinitions.MasterSlave.getStateModelDefinition();

      monitor.updateResourceState(externalView, idealState, stateModelDef);

      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), 0);
      Assert.assertEquals(monitor.getErrorPartitionGauge(), 0);
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), 0);
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);
      Assert.assertEquals(monitor.getBeanName(), _clusterName + " " + _dbName);

      int errorCount = 5;
      Random r = new Random();
      int start = r.nextInt(_partitions - errorCount - 1);
      for (int i = start; i < start + errorCount; i++) {
        String partition = _dbName + "_" + i;
        Map<String, String> map = externalView.getStateMap(partition);
        for (String key : map.keySet()) {
          if (map.get(key).equalsIgnoreCase("SLAVE")) {
            map.put(key, "ERROR");
            break;
          }
        }
        externalView.setStateMap(partition, map);
      }

      monitor.updateResourceState(externalView, idealState, stateModelDef);

      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), errorCount);
      Assert.assertEquals(monitor.getErrorPartitionGauge(), errorCount);
      Assert.assertEquals(monitor.getPartitionsWithErrorReplicaGauge(), errorCount);
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), errorCount);
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);

      // A second ERROR replica in an already-errored partition raises only the replica count.
      String errPartition = _dbName + "_" + start;
      Map<String, String> errMap = externalView.getStateMap(errPartition);
      for (String key : errMap.keySet()) {
        if (errMap.get(key).equalsIgnoreCase("SLAVE")) {
          errMap.put(key, "ERROR");
          break;
        }
      }
      externalView.setStateMap(errPartition, errMap);
      monitor.updateResourceState(externalView, idealState, stateModelDef);
      Assert.assertEquals(monitor.getErrorPartitionGauge(), errorCount + 1);
      Assert.assertEquals(monitor.getPartitionsWithErrorReplicaGauge(), errorCount);

      int lessMinActiveReplica = 6;
      externalView = new ExternalView(deepCopyZNRecord(idealStateRecord));
      start = r.nextInt(_partitions - lessMinActiveReplica - 1);
      for (int i = start; i < start + lessMinActiveReplica; i++) {
        String partition = _dbName + "_" + i;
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

      monitor.updateResourceState(externalView, idealState, stateModelDef);

      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), lessMinActiveReplica);
      Assert.assertEquals(monitor.getErrorPartitionGauge(), 0);
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), lessMinActiveReplica);
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), lessMinActiveReplica);
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);

      int lessReplica = 4;
      externalView = new ExternalView(deepCopyZNRecord(idealStateRecord));
      start = r.nextInt(_partitions - lessReplica - 1);
      for (int i = start; i < start + lessReplica; i++) {
        String partition = _dbName + "_" + i;
        Map<String, String> map = externalView.getStateMap(partition);
        int flag = 0;
        Iterator<String> it = map.keySet().iterator();
        while (it.hasNext()) {
          String key = it.next();
          if (map.get(key).equalsIgnoreCase("SLAVE")) {
            if (flag++ % 2 == 0) {
              map.put(key, "OFFLINE");
            } else {
              it.remove();
            }
            break;
          }
        }
        externalView.setStateMap(partition, map);
      }

      monitor.updateResourceState(externalView, idealState, stateModelDef);

      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), lessReplica);
      Assert.assertEquals(monitor.getErrorPartitionGauge(), 0);
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), lessReplica);
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0);

      int missTopState = 7;
      externalView = new ExternalView(deepCopyZNRecord(idealStateRecord));
      start = r.nextInt(_partitions - missTopState - 1);
      for (int i = start; i < start + missTopState; i++) {
        String partition = _dbName + "_" + i;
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

      monitor.updateResourceState(externalView, idealState, stateModelDef);

      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), missTopState);
      Assert.assertEquals(monitor.getErrorPartitionGauge(), 0);
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getPartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), missTopState);
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), missTopState);

      Assert.assertEquals(monitor.getNumPendingStateTransitionGauge(), 0);
      // test pending state transition message report and read
      int messageCount = new Random().nextInt(_partitions) + 1;
      monitor.updatePendingStateTransitionMessages(messageCount);
      Assert.assertEquals(monitor.getNumPendingStateTransitionGauge(), messageCount);

      Assert.assertEquals(monitor.getRebalanceState(),
          ResourceMonitor.RebalanceStatus.UNKNOWN.name());
      monitor.setRebalanceState(ResourceMonitor.RebalanceStatus.NORMAL);
      Assert
          .assertEquals(monitor.getRebalanceState(), ResourceMonitor.RebalanceStatus.NORMAL.name());
      monitor.setRebalanceState(ResourceMonitor.RebalanceStatus.BEST_POSSIBLE_STATE_CAL_FAILED);
      Assert.assertEquals(monitor.getRebalanceState(),
          ResourceMonitor.RebalanceStatus.BEST_POSSIBLE_STATE_CAL_FAILED.name());
      monitor.setRebalanceState(ResourceMonitor.RebalanceStatus.INTERMEDIATE_STATE_CAL_FAILED);
      Assert.assertEquals(monitor.getRebalanceState(),
          ResourceMonitor.RebalanceStatus.INTERMEDIATE_STATE_CAL_FAILED.name());

      // test when replica is set to ANY_LIVEINSTANCE and all instances are taken offline.
      idealState.setReplicas(ResourceConfig.ResourceConfigConstants.ANY_LIVEINSTANCE.name());

      for (int i = 0; i < _partitions; i++) {
        String partition = _dbName + "_" + i;
        Map<String, String> externalViewStateMap = externalView.getStateMap(partition);
        for (String key : externalViewStateMap.keySet()) {
          if (externalViewStateMap.get(key).equalsIgnoreCase("MASTER")) {
            externalViewStateMap.put(key, "OFFLINE");
          }
        }
        externalView.setStateMap(partition, externalViewStateMap);
      }

      monitor.updateResourceState(externalView, idealState, stateModelDef);

      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), _partitions);
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), 0);
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0);
    } finally {
      // Has to unregister this monitor to clean up. Otherwise, later tests may be affected and fail.
      monitor.unregister();
    }
  }

  @Test
  public void testCapacityRejectionCounter() throws JMException {
    ResourceMonitor monitor =
        new ResourceMonitor(_clusterName, _dbName, new ObjectName("testDomain:key=value2"));
    monitor.register();

    try {
      int attributeCountBefore = monitor.getMBeanInfo().getAttributes().length;

      monitor.incrementMappingCapacityRejectionCounter(2);
      monitor.incrementMappingCapacityRejectionCounter(3);
      Assert.assertEquals(monitor.getMappingCapacityRejectionCounter(), 5L);

      // Non-positive increments are ignored.
      monitor.incrementMappingCapacityRejectionCounter(0);
      monitor.incrementMappingCapacityRejectionCounter(-4);
      Assert.assertEquals(monitor.getMappingCapacityRejectionCounter(), 5L);

      // The counter is a single fixed attribute, so recording rejections must never grow the
      // MBean's attribute set no matter how many instances were involved.
      Assert.assertEquals(monitor.getMBeanInfo().getAttributes().length, attributeCountBefore);
      Assert.assertEquals(monitor.getAttribute("MappingCapacityRejectionCounter"), 5L);
    } finally {
      monitor.unregister();
    }
  }

  @Test
  public void testNoMetricsRecordedForNullOrDisabledIdealState() throws JMException {
    final int n = 5;
    ResourceMonitor monitor =
        new ResourceMonitor(_clusterName, _dbName, new ObjectName("testDomain:key=nullOrDisabledTest"));
    monitor.register();

    try {
      List<String> instances = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        String instance = "localhost_" + (12918 + i);
        instances.add(instance);
      }

      ZNRecord idealStateRecord = DefaultIdealStateCalculator
          .calculateIdealState(instances, _partitions, _replicas - 1, _dbName, "MASTER", "SLAVE");
      IdealState idealState = new IdealState(deepCopyZNRecord(idealStateRecord));
      idealState.setMinActiveReplicas(_replicas - 1);
      ExternalView externalView = new ExternalView(deepCopyZNRecord(idealStateRecord));
      StateModelDefinition stateModelDef =
          BuiltInStateModelDefinitions.MasterSlave.getStateModelDefinition();

      // Create a scenario where some partitions are missing top state
      int missTopState = 10;
      Random r = new Random();
      int start = r.nextInt(_partitions - missTopState - 1);
      for (int i = start; i < start + missTopState; i++) {
        String partition = _dbName + "_" + i;
        Map<String, String> map = externalView.getStateMap(partition);
        for (String key : map.keySet()) {
          if (map.get(key).equalsIgnoreCase("MASTER")) {
            map.put(key, "SLAVE");
            break;
          }
        }
        externalView.setStateMap(partition, map);
      }

      // Update with null ideal state - should not record any metrics
      monitor.updateResourceState(externalView, null, stateModelDef);

      Assert.assertEquals(monitor.getPartitionGauge(), 0,
          "PartitionGauge should be 0 when ideal state is null");
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0,
          "MissingTopStatePartitionGauge should be 0 when ideal state is null");
      Assert.assertEquals(monitor.getErrorPartitionGauge(), 0,
          "ErrorPartitionGauge should be 0 when ideal state is null");
      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), 0,
          "DifferenceWithIdealStateGauge should be 0 when ideal state is null");
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), 0,
          "ExternalViewPartitionGauge should be 0 when ideal state is null");
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0,
          "MissingMinActiveReplicaPartitionGauge should be 0 when ideal state is null");
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), 0,
          "MissingReplicaPartitionGauge should be 0 when ideal state is null");

      // Update with disabled ideal state - should not record any metrics
      idealState.enable(false);
      monitor.updateResourceState(externalView, idealState, stateModelDef);
      
      Assert.assertEquals(monitor.getPartitionGauge(), 0,
          "PartitionGauge should be 0 when ideal state is disabled");
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), 0,
          "MissingTopStatePartitionGauge should be 0 when ideal state is disabled");
      Assert.assertEquals(monitor.getErrorPartitionGauge(), 0,
          "ErrorPartitionGauge should be 0 when ideal state is disabled");
      Assert.assertEquals(monitor.getDifferenceWithIdealStateGauge(), 0,
          "DifferenceWithIdealStateGauge should be 0 when ideal state is disabled");
      Assert.assertEquals(monitor.getExternalViewPartitionGauge(), 0,
          "ExternalViewPartitionGauge should be 0 when ideal state is disabled");
      Assert.assertEquals(monitor.getMissingMinActiveReplicaPartitionGauge(), 0,
          "MissingMinActiveReplicaPartitionGauge should be 0 when ideal state is disabled");
      Assert.assertEquals(monitor.getMissingReplicaPartitionGauge(), 0,
          "MissingReplicaPartitionGauge should be 0 when ideal state is disabled");

      // Enable the resource and verify metrics are now recorded
      idealState.enable(true);
      monitor.updateResourceState(externalView, idealState, stateModelDef);
      
      Assert.assertEquals(monitor.getPartitionGauge(), _partitions,
          "PartitionGauge should be recorded when ideal state is enabled");
      Assert.assertEquals(monitor.getMissingTopStatePartitionGauge(), missTopState,
          "MissingTopStatePartitionGauge should be recorded when ideal state is enabled");
      Assert.assertTrue(monitor.getExternalViewPartitionGauge() > 0,
          "ExternalViewPartitionGauge should be recorded when ideal state is enabled");
    } finally {
      monitor.unregister();
    }
  }

  @Test
  public void testUpdatePartitionRecoveryStats() throws JMException {
    ResourceMonitor monitor =
        new ResourceMonitor(_clusterName, _dbName, new ObjectName("testDomain:key=recoveryTest"));
    monitor.register();
    try {
      // A successful recovery records the total duration and increments the counter.
      monitor.updatePartitionRecoveryStats(4000L, -1L, true);
      Assert.assertEquals(monitor.getSucceededPartitionRecoveryCounter(), 1L);
      Assert.assertEquals(monitor.getPartitionRecoveryDurationGauge()
          .getAttributeValue("PartitionRecoveryDurationGauge.Max").longValue(), 4000L);
      // Do not add a Helix-only sample when the duration cannot be calculated.
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencyGauge()
          .getAttributeValue("PartitionRecoveryHelixLatencyGauge.Max").longValue(), 0L);
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencySampleCounter(), 0L);

      // A second successful recovery increments the counter and records the larger max, and a
      // non-negative helixLatency is now recorded.
      monitor.updatePartitionRecoveryStats(9000L, 2000L, true);
      Assert.assertEquals(monitor.getSucceededPartitionRecoveryCounter(), 2L);
      Assert.assertEquals(monitor.getPartitionRecoveryDurationGauge()
          .getAttributeValue("PartitionRecoveryDurationGauge.Max").longValue(), 9000L);
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencyGauge()
          .getAttributeValue("PartitionRecoveryHelixLatencyGauge.Max").longValue(), 2000L);
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencySampleCounter(), 1L);

      // A non-successful update records nothing.
      monitor.updatePartitionRecoveryStats(1000L, 500L, false);
      Assert.assertEquals(monitor.getSucceededPartitionRecoveryCounter(), 2L);
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencySampleCounter(), 1L);

      // A negative totalDuration (possible if the wall clock steps backward between the start and
      // end samples) must NOT be recorded into the histogram -- it would corrupt min/p99/max. The
      // recovery is still counted; only the invalid duration sample is skipped.
      monitor.updatePartitionRecoveryStats(-500L, -1L, true);
      Assert.assertEquals(monitor.getSucceededPartitionRecoveryCounter(), 3L,
          "A negative-duration recovery is still counted");
      Assert.assertEquals(monitor.getPartitionRecoveryDurationGauge()
              .getAttributeValue("PartitionRecoveryDurationGauge.Max").longValue(), 9000L,
          "A negative duration must not be recorded into the histogram");
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencySampleCounter(), 1L);

      monitor.updatePartitionRecoveryStats(1000L, 0L, true);
      Assert.assertEquals(monitor.getPartitionRecoveryHelixLatencySampleCounter(), 2L,
          "A measured zero must be distinguishable from unavailable attribution");
      Assert.assertEquals(monitor.getAttribute("PartitionRecoveryHelixLatencySampleCounter"), 2L);

      // The beyond-threshold counter is monotonic: it only ever increments and is never decremented,
      // so scrape-robust increase() queries can count breaches even when they heal between scrapes.
      monitor.incrementPartitionRecoveryBeyondThresholdCounter();
      monitor.incrementPartitionRecoveryBeyondThresholdCounter();
      Assert.assertEquals(monitor.getPartitionsRecoveryDurationBeyondThresholdCounter(), 2L);
      monitor.incrementPartitionRecoveryBeyondThresholdCounter();
      Assert.assertEquals(monitor.getPartitionsRecoveryDurationBeyondThresholdCounter(), 3L,
          "Beyond-threshold counter must be monotonically increasing");
    } finally {
      monitor.unregister();
    }
  }

  @Test
  public void testUpdatePartitionWeightStats() throws JMException, IOException {
    final MBeanServerConnection mBeanServer = ManagementFactory.getPlatformMBeanServer();
    final String clusterName = TestHelper.getTestMethodName();
    final String resource = "testDB";
    final ObjectName resourceObjectName = new ObjectName("testDomain:key=value");
    final ResourceMonitor monitor =
        new ResourceMonitor(clusterName, resource, resourceObjectName);
    monitor.register();

    try {
      Map<String, Map<String, Integer>> partitionWeightMap =
          ImmutableMap.of(resource, ImmutableMap.of("capacity1", 20, "capacity2", 40));

      // Update Metrics
      partitionWeightMap.values().forEach(monitor::updatePartitionWeightStats);

      verifyPartitionWeightMetrics(mBeanServer, resourceObjectName, partitionWeightMap);

      // Change capacity keys: "capacity2" -> "capacity3"
      partitionWeightMap =
          ImmutableMap.of(resource, ImmutableMap.of("capacity1", 20, "capacity3", 60));

      // Update metrics.
      partitionWeightMap.values().forEach(monitor::updatePartitionWeightStats);

      // Verify results.
      verifyPartitionWeightMetrics(mBeanServer, resourceObjectName, partitionWeightMap);

      // "capacity2" metric should not exist in MBean server.
      String removedAttribute = "capacity2Gauge";
      try {
        mBeanServer.getAttribute(resourceObjectName, removedAttribute);
        Assert.fail("AttributeNotFoundException should be thrown because attribute [capacity2Gauge]"
            + " is removed.");
      } catch (AttributeNotFoundException expected) {
      }
    } finally {
      // Reset monitor.
      monitor.unregister();
      Assert.assertFalse(mBeanServer.isRegistered(resourceObjectName),
          "Failed to unregister resource monitor.");
    }
  }

  /**
   * Return a deep copy of a ZNRecord.
   *
   * @return
   */
  public static ZNRecord deepCopyZNRecord(ZNRecord record) {
    ZNRecord copy = new ZNRecord(record.getId());

    copy.getSimpleFields().putAll(record.getSimpleFields());
    for (String mapKey : record.getMapFields().keySet()) {
      Map<String, String> mapField = record.getMapFields().get(mapKey);
      copy.getMapFields().put(mapKey, new TreeMap<>(mapField));
    }

    for (String listKey : record.getListFields().keySet()) {
      copy.getListFields().put(listKey, new ArrayList<>(record.getListFields().get(listKey)));
    }
    if (record.getRawPayload() != null) {
      byte[] rawPayload = new byte[record.getRawPayload().length];
      System.arraycopy(record.getRawPayload(), 0, rawPayload, 0, record.getRawPayload().length);
      copy.setRawPayload(rawPayload);
    }

    copy.setVersion(record.getVersion());
    copy.setCreationTime(record.getCreationTime());
    copy.setModifiedTime(record.getModifiedTime());
    copy.setEphemeralOwner(record.getEphemeralOwner());

    return copy;
  }

  private void verifyPartitionWeightMetrics(MBeanServerConnection mBeanServer,
      ObjectName objectName, Map<String, Map<String, Integer>> expectedPartitionWeightMap)
      throws IOException, AttributeNotFoundException, MBeanException, ReflectionException,
             InstanceNotFoundException {
    final String gaugeMetricSuffix = "Gauge";
    for (Map.Entry<String, Map<String, Integer>> entry : expectedPartitionWeightMap.entrySet()) {
      // Resource monitor for this resource is already registered.
      Assert.assertTrue(mBeanServer.isRegistered(objectName));

      for (Map.Entry<String, Integer> capacityEntry : entry.getValue().entrySet()) {
        String attributeName = capacityEntry.getKey() + gaugeMetricSuffix;
        try {
          // Wait until the attribute is already registered to mbean server.
          Assert.assertTrue(TestHelper.verify(
              () -> !mBeanServer.getAttributes(objectName, new String[]{attributeName}).isEmpty(),
              2000));
        } catch (Exception ignored) {
        }
        Assert.assertEquals((long) mBeanServer.getAttribute(objectName, attributeName),
            (long) capacityEntry.getValue());
      }
    }
  }
}
