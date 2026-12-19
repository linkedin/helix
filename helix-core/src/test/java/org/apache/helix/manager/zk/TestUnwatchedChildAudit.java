package org.apache.helix.manager.zk;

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

import org.apache.helix.HelixConstants.ChangeType;
import org.apache.helix.InstanceType;
import org.apache.helix.PropertyKey;
import org.apache.helix.TestHelper;
import org.apache.helix.common.ZkTestBase;
import org.apache.helix.monitoring.mbeans.HelixCallbackMonitor;
import org.apache.helix.monitoring.mbeans.MBeanRegistrar;
import org.apache.helix.monitoring.mbeans.MonitorDomainNames;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestUnwatchedChildAudit extends ZkTestBase {

  @Test
  public void testGaugeCountsChildMissingDataListener() throws Exception {
    String clusterName = TestHelper.getTestClassName();
    String instanceName = "localhost_12918";
    String stateType = "testState";
    TestHelper.setupEmptyCluster(_gZkClient, clusterName);
    String path =
        new PropertyKey.Builder(clusterName).customizedStates(instanceName, stateType).getPath();
    _gZkClient.createPersistent(path, true);
    _gZkClient.createPersistent(path + "/r1", new ZNRecord("r1"));
    _gZkClient.createPersistent(path + "/r2", new ZNRecord("r2"));

    ZKHelixManager manager =
        new ZKHelixManager(clusterName, "spectator", InstanceType.SPECTATOR, ZK_ADDR);
    try {
      manager.connect();
      manager.addCustomizedStateChangeListener((instance, states, context) -> {
      }, instanceName, stateType);
      CallbackHandler handler = manager._handlers.stream()
          .filter(h -> h.getChangeType() == ChangeType.CUSTOMIZED_STATE).findFirst().get();
      ObjectName gauge = MBeanRegistrar.buildObjectName(MonitorDomainNames.HelixCallback.name(),
          HelixCallbackMonitor.MONITOR_TYPE, InstanceType.SPECTATOR.name(),
          HelixCallbackMonitor.MONITOR_KEY, clusterName + ".spectator",
          HelixCallbackMonitor.MONITOR_CHANGE_TYPE, ChangeType.CUSTOMIZED_STATE.name());

      // Every child watched: stays 0.
      Assert.assertEquals(audit(manager, gauge), 0L);
      Assert.assertEquals(audit(manager, gauge), 0L);

      // Simulate the lost child-change callback: r1 has no data listener. Counted on the second
      // audit in a row only.
      manager._zkclient.unsubscribeDataChanges(path + "/r1", handler);
      Assert.assertEquals(audit(manager, gauge), 0L);
      Assert.assertEquals(audit(manager, gauge), 1L);
      Assert.assertEquals(audit(manager, gauge), 1L);

      manager._zkclient.subscribeDataChanges(path + "/r1", handler);
      Assert.assertEquals(audit(manager, gauge), 0L);
    } finally {
      manager.disconnect();
      deleteCluster(clusterName);
    }
  }

  private static long audit(ZKHelixManager manager, ObjectName gauge) throws Exception {
    manager.updateUnwatchedChildGauges(manager.auditUnwatchedChildren());
    return (long) ManagementFactory.getPlatformMBeanServer()
        .getAttribute(gauge, "UnwatchedChildGauge");
  }
}
