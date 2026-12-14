package org.apache.helix.controller.autopause;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Collections;
import org.apache.helix.AccessOption;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.manager.zk.ZkBaseDataAccessor;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.zookeeper.data.Stat;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

public class TestPauseAction {
  @Test
  @SuppressWarnings("unchecked")
  public void testHighBitSessionOwner() {
    HelixManager manager = mock(HelixManager.class);
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    ZkBaseDataAccessor<ZNRecord> base = mock(ZkBaseDataAccessor.class);
    PropertyKey.Builder keys = new PropertyKey.Builder("cluster");
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    when(manager.getInstanceName()).thenReturn("controller");
    when(accessor.getBaseDataAccessor()).thenReturn(base);
    when(accessor.keyBuilder()).thenReturn(keys);
    when(base.get(eq(keys.controllerLeader().getPath()), any(Stat.class),
        eq(AccessOption.PERSISTENT))).thenAnswer(invocation -> {
          Stat stat = invocation.getArgument(1);
          stat.setEphemeralOwner(Long.MIN_VALUE + 1);
          return new ZNRecord("leader");
        });
    when(base.createAndUpdate(anyString(), any(ZNRecord.class), anyString(), any(),
        anyString(), anyInt(), anyString())).thenReturn(true);

    PauseAction action = new PauseAction();
    Assert.assertEquals(action.engage(manager, "reason", Collections.singleton("rule"),
        "8000000000000001"), AutoPauseAction.Result.APPLIED);
    Assert.assertEquals(action.engage(manager, "reason", Collections.singleton("rule"),
        "8000000000000002"), AutoPauseAction.Result.FAILED);
    verify(base, times(1)).createAndUpdate(anyString(), any(ZNRecord.class), anyString(), any(),
        anyString(), anyInt(), eq("8000000000000001"));
  }
}
