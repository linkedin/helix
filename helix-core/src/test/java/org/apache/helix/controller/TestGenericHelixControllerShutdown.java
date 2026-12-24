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
import java.util.Collections;
import java.util.Optional;
import javax.management.MBeanServer;
import javax.management.ObjectName;
import org.apache.helix.HelixManager;
import org.apache.helix.NotificationContext;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestGenericHelixControllerShutdown {
  @Test
  public void testShutdownDuringLeadershipCheck() throws Exception {
    String cluster = "testShutdownDuringLeadershipCheck";
    GenericHelixController controller = new GenericHelixController(cluster);
    HelixManager manager = mock(HelixManager.class);
    NotificationContext context = new NotificationContext(manager);
    context.setType(NotificationContext.Type.INIT);
    MBeanServer server = ManagementFactory.getPlatformMBeanServer();
    ObjectName bean = new ObjectName("ClusterStatus:cluster=" + cluster);
    when(manager.isLeader()).thenAnswer(invocation -> {
      controller.shutdown();
      return true;
    });

    controller.onControllerChange(context);
    Assert.assertFalse(server.isRegistered(bean), "Late INIT revived the cluster monitor");
    Assert.assertTrue(controller.isEventQueueEmpty(false));
    Assert.assertTrue(controller.isEventQueueEmpty(true));
  }

  @Test
  public void testLateFinalizeDoesNotRemoveReplacementMonitor() throws Exception {
    String cluster = "testLateFinalizeDoesNotRemoveReplacementMonitor";
    GenericHelixController old = new GenericHelixController(cluster);
    old.shutdown();
    GenericHelixController replacement = new GenericHelixController(cluster, Collections.emptySet());
    try {
      HelixManager manager = mock(HelixManager.class);
      when(manager.isLeader()).thenReturn(true);
      NotificationContext context = new NotificationContext(manager);
      context.setType(NotificationContext.Type.INIT);
      replacement.onControllerChange(context);
      MBeanServer server = ManagementFactory.getPlatformMBeanServer();
      ObjectName bean = new ObjectName("ClusterStatus:cluster=" + cluster);
      Assert.assertTrue(server.isRegistered(bean));

      context.setType(NotificationContext.Type.FINALIZE);
      old.onControllerChange(context);
      Assert.assertTrue(server.isRegistered(bean));
      replacement.onControllerChange(context);
      Assert.assertFalse(server.isRegistered(bean));
    } finally {
      replacement.shutdown();
    }
  }

  @Test
  public void testShutdownDuringEventCreation() throws Exception {
    GenericHelixController controller = new GenericHelixController("testShutdownDuringEventCreation");
    HelixManager manager = mock(HelixManager.class);
    NotificationContext context = new NotificationContext(manager);
    context.setType(NotificationContext.Type.INIT);
    when(manager.isLeader()).thenReturn(true);
    when(manager.getSessionIdIfLead()).thenAnswer(invocation -> {
      controller.shutdown();
      return Optional.of("session");
    });

    controller.onControllerChange(context);
    Assert.assertTrue(controller.isEventQueueEmpty(false));
    Assert.assertTrue(controller.isEventQueueEmpty(true));
  }
}
