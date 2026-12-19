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

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.apache.helix.HelixManager;
import org.apache.helix.NotificationContext;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TestCallbackEventExecutor {

  @Test
  public void testDedupKeepsPendingChildChange() throws Exception {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getClusterName()).thenReturn("TestCluster");
    CallbackHandler handler = mock(CallbackHandler.class);
    BlockingQueue<NotificationContext> invoked = new LinkedBlockingQueue<>();
    CountDownLatch release = new CountDownLatch(1);
    doAnswer(invocation -> {
      invoked.add(invocation.getArgument(0));
      release.await();
      return null;
    }).when(handler).invoke(any(NotificationContext.class));

    CallbackEventExecutor executor = new CallbackEventExecutor(manager);
    try {
      executor.submitEventToExecutor(NotificationContext.Type.CALLBACK, callback(manager, false),
          handler);
      // While the first callback runs, a child change is queued and then deduped by a data change
      executor.submitEventToExecutor(NotificationContext.Type.CALLBACK, callback(manager, true),
          handler);
      NotificationContext dataChange = callback(manager, false);
      executor.submitEventToExecutor(NotificationContext.Type.CALLBACK, dataChange, handler);
      Assert.assertNotNull(invoked.poll(10, TimeUnit.SECONDS));
      release.countDown();

      NotificationContext second = invoked.poll(10, TimeUnit.SECONDS);
      Assert.assertSame(second, dataChange);
      Assert.assertTrue(second.getIsChildChange(),
          "A deduped child change must still make the handler resubscribe children");
    } finally {
      release.countDown();
      executor.unregisterFromFactory();
    }
  }

  private static NotificationContext callback(HelixManager manager, boolean isChildChange) {
    NotificationContext context = new NotificationContext(manager);
    context.setType(NotificationContext.Type.CALLBACK);
    context.setIsChildChange(isChildChange);
    return context;
  }
}
