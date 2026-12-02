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

import java.util.HashMap;
import java.util.Map;

import org.apache.helix.model.ClusterConfig;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestAutoPauseDetector {
  private static final long NOW = 1_000_000_000L;
  private final AutoPauseDetector _detector =
      new AutoPauseDetector(AutoPauseTriggerRegistry.withBuiltIns());

  private static Map<String, String> map(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put(kv[i], kv[i + 1]);
    }
    return m;
  }

  private static ClusterConfig config(String clusterMode, String ruleMode, String operator,
      String triggers) {
    ClusterConfig cc = new ClusterConfig("c");
    cc.setAutoPauseMode(clusterMode);
    cc.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "10", "durationMs", "120000"));
    cc.setAutoPauseTrigger("STUCK_TRANSITIONS",
        map("mode", "ENFORCE", "percent", "5", "durationMs", "180000"));
    cc.setAutoPauseTrigger("ERROR_PARTITIONS",
        map("mode", "ENFORCE", "percent", "3", "durationMs", "300000"));
    cc.setAutoPauseRule("r", map("mode", ruleMode, "operator", operator, "triggers", triggers));
    return cc;
  }

  private static AutoPauseSnapshot snapshot(long now, int downCount, long downSince,
      int stuckCount, long stuckSince, int errors) {
    Map<String, Long> down = new HashMap<>();
    for (int i = 0; i < downCount; i++) {
      down.put("d" + i, downSince);
    }
    Map<String, Long> stuck = new HashMap<>();
    for (int i = 0; i < stuckCount; i++) {
      stuck.put("l" + i, stuckSince);
    }
    return new AutoPauseSnapshot(now, 100, 100 - downCount, down, stuck, 1000, errors, 0);
  }

  @Test
  public void testAllRequiresEverySignal() {
    AutoPauseConfig cfg = AutoPauseConfig
        .from(config("ENFORCE", "ENFORCE", "ALL", "DOWN_INSTANCES,STUCK_TRANSITIONS"));
    Map<String, Long> none = new HashMap<>();
    // Down long enough, nothing stuck
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 15, NOW - 130_000, 0, 0, 0), none, 0)
        .getFirings().isEmpty());
    // Both hold
    AutoPauseDetector.Decision d =
        _detector.evaluate(cfg, snapshot(NOW, 15, NOW - 130_000, 6, NOW - 200_000, 0), none, 0);
    Assert.assertNotNull(d.getEnforcedFiring());
    Assert.assertTrue(d.getEnforcedFiring().getDescription().contains("DOWN_INSTANCES"));
  }

  @Test
  public void testDurationNotElapsedKeepsPollingAndDoesNotFire() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    AutoPauseDetector.Decision d =
        _detector.evaluate(cfg, snapshot(NOW, 15, NOW - 30_000, 0, 0, 0), new HashMap<>(), 0);
    Assert.assertNull(d.getEnforcedFiring());
    Assert.assertTrue(d.getNextEvalDelayMs() > 0);
  }

  @Test
  public void testNoPollingForInstancesThatCannotMature() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    // Unknown offline time (since == now), e.g. disabled instances, never matures
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 15, NOW, 0, 0, 0), new HashMap<>(), 0)
        .getNextEvalDelayMs() < 0);
    // Already past the duration but below the threshold: events drive any change
    Assert.assertTrue(_detector
        .evaluate(cfg, snapshot(NOW, 5, NOW - 130_000, 0, 0, 0), new HashMap<>(), 0)
        .getNextEvalDelayMs() < 0);
  }

  @Test
  public void testNoPollingForUnreferencedTriggers() {
    // Only ERROR_PARTITIONS is referenced, so down and stuck data must not cause polling
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    Assert.assertTrue(_detector
        .evaluate(cfg, snapshot(NOW, 15, NOW - 30_000, 6, NOW - 30_000, 0), new HashMap<>(), 0)
        .getNextEvalDelayMs() < 0);
  }

  @Test
  public void testModeIsMostConservative() {
    AutoPauseConfig logOnlyRule =
        AutoPauseConfig.from(config("ENFORCE", "LOG_ONLY", "ANY", "DOWN_INSTANCES"));
    AutoPauseDetector.Decision d = _detector.evaluate(logOnlyRule,
        snapshot(NOW, 15, NOW - 130_000, 0, 0, 0), new HashMap<>(), 0);
    Assert.assertEquals(d.getFirings().size(), 1);
    Assert.assertNull(d.getEnforcedFiring());

    AutoPauseConfig off = AutoPauseConfig.from(config("OFF", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    Assert.assertTrue(_detector
        .evaluate(off, snapshot(NOW, 15, NOW - 130_000, 0, 0, 0), new HashMap<>(), 0).getFirings()
        .isEmpty());
  }

  @Test
  public void testPersistedWindowSurvivesRestartButNotGap() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    AutoPauseSnapshot errors = snapshot(NOW, 0, 0, 0, 0, 50);

    // First sighting only opens the window and asks for a state write
    AutoPauseDetector.Decision first = _detector.evaluate(cfg, errors, new HashMap<>(), 0);
    Assert.assertNull(first.getEnforcedFiring());
    Assert.assertTrue(first.isStateChanged());
    Assert.assertEquals(first.getBreachSince().get("ERROR_PARTITIONS").longValue(), NOW);

    // A new controller 5m later reads the persisted start and fires
    Map<String, Long> persisted = new HashMap<>();
    persisted.put("ERROR_PARTITIONS", NOW);
    AutoPauseSnapshot later = snapshot(NOW + 300_000, 0, 0, 0, 0, 50);
    Assert.assertNotNull(
        _detector.evaluate(cfg, later, persisted, NOW + 290_000).getEnforcedFiring());

    // If nothing evaluated for longer than the max gap the window restarts
    AutoPauseSnapshot muchLater = snapshot(NOW + 800_000, 0, 0, 0, 0, 50);
    AutoPauseDetector.Decision gap =
        _detector.evaluate(cfg, muchLater, persisted, NOW + 1000);
    Assert.assertNull(gap.getEnforcedFiring());
    Assert.assertEquals(gap.getBreachSince().get("ERROR_PARTITIONS").longValue(), NOW + 800_000);
  }

  @Test
  public void testRecoveryClearsWindow() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    Map<String, Long> persisted = new HashMap<>();
    persisted.put("ERROR_PARTITIONS", NOW);
    AutoPauseDetector.Decision d =
        _detector.evaluate(cfg, snapshot(NOW + 10_000, 0, 0, 0, 0, 0), persisted, NOW);
    Assert.assertTrue(d.getBreachSince().isEmpty());
    Assert.assertTrue(d.isStateChanged());
  }

  @Test
  public void testBadConfigNeverEnforces() {
    ClusterConfig cc = config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES");
    cc.setAutoPauseTrigger("DOWN_INSTANCES", map("mode", "ENFORCE", "percent", "abc"));
    AutoPauseDetector.Decision d = _detector.evaluate(AutoPauseConfig.from(cc),
        snapshot(NOW, 50, NOW - 999_999, 0, 0, 0), new HashMap<>(), 0);
    Assert.assertTrue(d.getFirings().isEmpty());
  }

  @Test
  public void testPercentAndCountBothRequired() {
    ClusterConfig cc = config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES");
    cc.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "10", "count", "20", "durationMs", "0"));
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 15, NOW, 0, 0, 0), new HashMap<>(), 0)
        .getFirings().isEmpty());
    Assert.assertEquals(
        _detector.evaluate(cfg, snapshot(NOW, 25, NOW, 0, 0, 0), new HashMap<>(), 0).getFirings()
            .size(), 1);
  }
}
