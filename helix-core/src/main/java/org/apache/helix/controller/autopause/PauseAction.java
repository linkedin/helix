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

import java.time.Instant;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.model.PauseSignal;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Pauses the controller by writing a plain (non-freeze) {@link PauseSignal}. Participants are
 * not touched. An existing pause or freeze is kept as is.
 */
public class PauseAction implements AutoPauseAction {
  private static final Logger LOG = LoggerFactory.getLogger(PauseAction.class);

  @Override
  public boolean engage(HelixManager manager, String reason) {
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    PauseSignal signal = new PauseSignal();
    signal.setClusterPause(false);
    signal.setAutoTriggered(true);
    signal.setAutoPauseReason(reason);
    signal.setReason("AUTO_PAUSE: " + reason);
    signal.setFromHost(manager.getInstanceName());
    signal.setTriggerTime(Instant.now().toEpochMilli());
    try {
      // create() fails if a pause already exists, which also keeps an operator's signal intact
      if (accessor.createPause(signal)) {
        LOG.error("Auto-paused cluster {}: {}", manager.getClusterName(), reason);
        return true;
      }
      boolean exists = accessor.getProperty(accessor.keyBuilder().pause()) != null;
      if (!exists) {
        LOG.error("Failed to write auto-pause signal for cluster {}", manager.getClusterName());
      }
      return exists;
    } catch (Exception e) {
      LOG.error("Failed to write auto-pause signal for cluster {}", manager.getClusterName(), e);
      return false;
    }
  }
}
