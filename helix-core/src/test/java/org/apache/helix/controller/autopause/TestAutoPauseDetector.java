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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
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
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), none, 0)
        .getFirings().isEmpty());
    // Both hold
    AutoPauseDetector.Decision d =
        _detector.evaluate(cfg, snapshot(NOW, 15, NOW - 190_000, 6, NOW - 400_000, 0), none, 0);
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
    // Unknown offline times, e.g. disabled instances, never mature.
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 15, -1, 0, 0, 0), new HashMap<>(), 0)
        .getNextEvalDelayMs() < 0);
    // Already past the duration but below the threshold: events drive any change
    Assert.assertTrue(_detector
        .evaluate(cfg, snapshot(NOW, 5, NOW - 190_000, 0, 0, 0), new HashMap<>(), 0)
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
        snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), new HashMap<>(), 0);
    Assert.assertEquals(d.getFirings().size(), 1);
    Assert.assertNull(d.getEnforcedFiring());

    AutoPauseConfig off = AutoPauseConfig.from(config("OFF", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    Assert.assertTrue(_detector
        .evaluate(off, snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), new HashMap<>(), 0).getFirings()
        .isEmpty());
  }

  @Test
  public void testHeartbeatOnlyWriteIsDistinguishedFromRealChange() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    AutoPauseSnapshot errors = snapshot(NOW + 70_000, 0, 0, 0, 0, 50);
    Map<String, Long> persisted = new HashMap<>(Collections.singletonMap("ERROR_PARTITIONS", NOW));

    AutoPauseDetector.Decision heartbeat =
        _detector.evaluate(cfg, errors, persisted, NOW + 1000);
    Assert.assertTrue(heartbeat.isStateChanged());
    Assert.assertTrue(heartbeat.isHeartbeatOnly());

    AutoPauseDetector.Decision recent =
        _detector.evaluate(cfg, errors, persisted, NOW + 69_000);
    Assert.assertFalse(recent.isStateChanged());

    AutoPauseDetector.Decision cleared = _detector.evaluate(cfg,
        snapshot(NOW + 70_000, 0, 0, 0, 0, 0), persisted, NOW + 69_000);
    Assert.assertTrue(cleared.isStateChanged());
    Assert.assertFalse(cleared.isHeartbeatOnly());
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

    // A gap just over the maximum restarts the window even though it is shorter than the duration
    AutoPauseDetector.Decision shortGap = _detector.evaluate(cfg,
        snapshot(NOW + 400_000, 0, 0, 0, 0, 50), persisted,
        NOW + 400_000 - AutoPauseDetector.MAX_EVALUATION_GAP_MS - 1);
    Assert.assertNull(shortGap.getEnforcedFiring());
    Assert.assertEquals(shortGap.getBreachSince().get("ERROR_PARTITIONS").longValue(),
        NOW + 400_000);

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

  @Test
  public void testStuckTransitionsDurationHasFloor() {
    // Configured 3 minutes is raised to 5 minutes
    AutoPauseConfig cfg = AutoPauseConfig
        .from(config("ENFORCE", "ENFORCE", "ANY", "STUCK_TRANSITIONS"));
    Assert.assertTrue(_detector
        .evaluate(cfg, snapshot(NOW, 0, 0, 6, NOW - 200_000, 0), new HashMap<>(), 0).getFirings()
        .isEmpty());
    Assert.assertEquals(_detector
        .evaluate(cfg, snapshot(NOW, 0, 0, 6, NOW - 370_000, 0), new HashMap<>(), 0).getFirings()
        .size(), 1);
  }

  private static ClusterConfig churnConfig(String minLosses) {
    ClusterConfig cc = new ClusterConfig("c");
    cc.setAutoPauseMode("ENFORCE");
    Map<String, String> trigger =
        map("mode", "ENFORCE", "percent", "30", "windowMs", "600000");
    if (minLosses != null) {
      trigger.put("minLosses", minLosses);
    }
    cc.setAutoPauseTrigger("SESSION_CHURN", trigger);
    cc.setAutoPauseRule("r", map("mode", "ENFORCE", "operator", "ANY", "triggers", "SESSION_CHURN"));
    return cc;
  }

  // 10 instances, the first `churning` of them with `sessions` recent session starts
  private static AutoPauseSnapshot churnSnapshot(int churning, int sessions, long start) {
    Map<String, List<Long>> history = new HashMap<>();
    for (int i = 0; i < 10; i++) {
      List<Long> starts = new ArrayList<>();
      for (int j = 0; j < (i < churning ? sessions : 1); j++) {
        starts.add(start - j * 1000L);
      }
      history.put("i" + i, starts);
    }
    return new AutoPauseSnapshot(NOW, 10, 10, new HashMap<>(), new HashMap<>(), 0, 0, 0, history);
  }

  @Test
  public void testSessionChurnFiresOnRepeatedSessionsEvenWhenOnline() {
    AutoPauseConfig cfg = AutoPauseConfig.from(churnConfig(null));
    // Default minLosses is 5: 3 of 10 instances with 5 recent sessions is 30%
    Assert.assertEquals(_detector.evaluate(cfg, churnSnapshot(3, 5, NOW - 1000), new HashMap<>(), 0)
        .getFirings().size(), 1);
    // 4 sessions each is below minLosses
    Assert.assertTrue(_detector.evaluate(cfg, churnSnapshot(3, 4, NOW - 1000), new HashMap<>(), 0)
        .getFirings().isEmpty());
    // Sessions older than windowMs do not count
    Assert.assertTrue(_detector
        .evaluate(cfg, churnSnapshot(3, 5, NOW - 700_000), new HashMap<>(), 0).getFirings()
        .isEmpty());
  }

  @Test
  public void testSessionChurnMinLossesIsValidated() {
    Assert.assertEquals(AutoPauseConfig.from(churnConfig("20")).getTriggers()
        .get("SESSION_CHURN").getMinLosses(), 20);
    // More than ParticipantHistory keeps, so it could never fire: the trigger turns OFF
    Assert.assertEquals(AutoPauseConfig.from(churnConfig("21")).getTriggers()
        .get("SESSION_CHURN").getMode(), AutoPauseMode.OFF);
    Assert.assertEquals(AutoPauseConfig.from(churnConfig("0")).getTriggers()
        .get("SESSION_CHURN").getMode(), AutoPauseMode.OFF);
  }

  @Test
  public void testLatchedRuleStaysQuietUntilConditionFalseForClearPeriod() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    Map<String, Long> none = new HashMap<>();

    AutoPauseDetector.Decision first =
        _detector.evaluate(cfg, snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), none, 0);
    Assert.assertEquals(first.getRulesToLatch().size(), 1);

    // Outage continues after resume: latched rule does not fire again
    Map<String, Long> latched = new HashMap<>();
    latched.put("r", 0L);
    AutoPauseDetector.Decision still = _detector.evaluate(cfg,
        snapshot(NOW + 1000, 20, NOW - 190_000, 0, 0, 0), none, 0, latched);
    Assert.assertNull(still.getEnforcedFiring());
    Assert.assertEquals(still.getLatched().get("r"), Long.valueOf(0L));

    // A brief false evaluation does not release it; a breach in between is still quiet
    AutoPauseDetector.Decision healthy = _detector.evaluate(cfg,
        snapshot(NOW + 2000, 0, 0, 0, 0, 0), none, 0, still.getLatched());
    Assert.assertEquals(healthy.getLatched().get("r"), Long.valueOf(NOW + 2000));
    Assert.assertTrue(healthy.getNextEvalDelayMs() > 0);
    AutoPauseDetector.Decision again = _detector.evaluate(cfg,
        snapshot(NOW + 3000, 20, NOW - 190_000, 0, 0, 0), none, 0, healthy.getLatched());
    Assert.assertNull(again.getEnforcedFiring());
    Assert.assertEquals(again.getLatched().get("r"), Long.valueOf(0L));

    // False for the clear period releases the latch, then the rule can fire again
    AutoPauseDetector.Decision cleared = _detector.evaluate(cfg,
        snapshot(NOW + 200_000, 0, 0, 0, 0, 0), none, 0, healthy.getLatched());
    Assert.assertTrue(cleared.getLatched().isEmpty());
    Assert.assertNotNull(_detector.evaluate(cfg,
        snapshot(NOW + 201_000, 20, NOW + 201_000 - 190_000, 0, 0, 0), none, 0,
        cleared.getLatched()).getEnforcedFiring());
  }

  @Test
  public void testLatchDoesNotBlockOtherRulesAndDropsRemovedRules() {
    ClusterConfig cc = config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES");
    cc.setAutoPauseRule("other", map("mode", "ENFORCE", "operator", "ANY", "triggers",
        "ERROR_PARTITIONS"));
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);
    Map<String, Long> latched = new HashMap<>();
    latched.put("r", 0L);
    latched.put("gone", 0L);
    AutoPauseDetector.Decision d = _detector.evaluate(cfg,
        snapshot(NOW, 15, NOW - 190_000, 0, 0, 100),
        new HashMap<>(Collections.singletonMap("ERROR_PARTITIONS", NOW - 400_000)), NOW - 1000,
        latched);
    Assert.assertEquals(d.getEnforcedFiring().getRule(), "other");
    Assert.assertFalse(d.getLatched().containsKey("gone"));
    Assert.assertTrue(d.getLatched().containsKey("r"));
  }

  @Test
  public void testLatchUsesUnderlyingConditionNotMaturedWindow() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", NOW - 140_000));
    AutoPauseDetector.Decision decision = _detector.evaluate(cfg,
        snapshot(NOW, 15, NOW - 1000, 0, 0, 0), new HashMap<>(), 0, latched);
    Assert.assertEquals(decision.getLatched().get("r"), Long.valueOf(0L));
    Assert.assertNull(decision.getEnforcedFiring());
  }

  @Test
  public void testStuckLatchDoesNotClearWhileTransitionsAreStillPending() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "STUCK_TRANSITIONS"));
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", NOW - 400_000));
    AutoPauseDetector.Decision decision = _detector.evaluate(cfg,
        snapshot(NOW, 0, 0, 6, NOW - 1000, 0), new HashMap<>(), 0, latched);
    Assert.assertEquals(decision.getLatched().get("r"), Long.valueOf(0L));
    Assert.assertEquals(decision.getNextEvalDelayMs(), AutoPauseDetector.POLL_INTERVAL_MS);
  }

  @Test
  public void testFastLossLatchRequiresRecoveryAfterLossWindowExpires() {
    ClusterConfig cc = config("ENFORCE", "ENFORCE", "ANY", "FAST_LOSS");
    cc.setAutoPauseTrigger("FAST_LOSS",
        map("mode", "ENFORCE", "count", "10", "windowMs", "60000"));
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", 0L));
    AutoPauseDetector.Decision down = _detector.evaluate(cfg,
        snapshot(NOW, 10, NOW - 120_000, 0, 0, 0), new HashMap<>(), 0, latched);
    Assert.assertEquals(down.getLatched().get("r"), Long.valueOf(0L));
    Assert.assertEquals(down.getNextEvalDelayMs(), AutoPauseDetector.POLL_INTERVAL_MS);

    AutoPauseDetector.Decision recovered = _detector.evaluate(cfg,
        snapshot(NOW + 1000, 0, 0, 0, 0, 0), new HashMap<>(), 0, down.getLatched());
    Assert.assertEquals(recovered.getLatched().get("r"), Long.valueOf(NOW + 1000));
    AutoPauseDetector.Decision rearmed = recovered;
    for (long elapsed = 11_000; elapsed <= 61_000; elapsed += 10_000) {
      rearmed = _detector.evaluate(cfg, snapshot(NOW + elapsed, 0, 0, 0, 0, 0),
          new HashMap<>(), 0, rearmed.getLatched());
    }
    Assert.assertTrue(rearmed.getLatched().isEmpty());
  }

  @Test
  public void testUnknownOfflineTimesNeitherFireNorBlockLatchRelease() {
    ClusterConfig cc = config("ENFORCE", "ENFORCE", "ANY", "FAST_LOSS");
    cc.setAutoPauseTrigger("FAST_LOSS",
        map("mode", "ENFORCE", "count", "10", "windowMs", "60000"));
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);
    // For example live but disabled instances, which have no offline time
    AutoPauseSnapshot unknown = snapshot(NOW, 10, -1, 0, 0, 0);
    Assert.assertNull(_detector.evaluate(cfg, unknown, new HashMap<>(), 0).getEnforcedFiring());
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", 0L));
    Assert.assertEquals(_detector.evaluate(cfg, unknown, new HashMap<>(), 0, latched)
        .getLatched().get("r"), Long.valueOf(NOW));

    // Instances with a known offline time still block the release
    AutoPauseSnapshot known = snapshot(NOW, 10, NOW - 1000, 0, 0, 0);
    Assert.assertEquals(_detector.evaluate(cfg, known, new HashMap<>(), 0, latched)
        .getLatched().get("r"), Long.valueOf(0L));
  }

  @Test
  public void testUnknownHistoryCannotClearLatchOrBlockIndependentRule() {
    ClusterConfig cc = churnConfig("5");
    cc.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", "ENFORCE", "count", "10", "durationMs", "0"));
    cc.setAutoPauseRule("down", map("mode", "ENFORCE", "operator", "ANY", "triggers",
        "DOWN_INSTANCES"));
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", NOW - 140_000));
    Map<String, Long> down = new HashMap<>();
    for (int i = 0; i < 15; i++) {
      down.put("d" + i, NOW - 1000);
    }
    AutoPauseSnapshot s = new AutoPauseSnapshot(NOW, 100, 85, down, null, 0, 0, 0, null, false);
    AutoPauseDetector.Decision d = _detector.evaluate(cfg, s, new HashMap<>(), 0, latched);
    Assert.assertEquals(d.getEnforcedFiring().getRule(), "down");
    Assert.assertEquals(d.getLatched().get("r"), Long.valueOf(0L));
  }

  @Test
  public void testWindowProgressTracksThresholdCohort() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    AutoPauseDetector.Decision decision = _detector.evaluate(cfg,
        snapshot(NOW, 15, NOW - 60_000, 0, 0, 0), new HashMap<>(), 0);
    double[] metrics = decision.getMetrics().get("r").get("DOWN_INSTANCES");
    Assert.assertEquals(metrics[0], 0.0);
    Assert.assertEquals(metrics[1], 0.5);
  }

  @Test
  public void testTriggersOfOneTypeKeepSeparateThresholds() {
    ClusterConfig cc = new ClusterConfig("c");
    cc.setAutoPauseMode("ENFORCE");
    cc.setAutoPauseTrigger("down_severe",
        map("type", "DOWN_INSTANCES", "mode", "ENFORCE", "percent", "30", "durationMs", "0"));
    cc.setAutoPauseTrigger("down_mild",
        map("type", "DOWN_INSTANCES", "mode", "ENFORCE", "percent", "10", "durationMs", "300000"));
    cc.setAutoPauseRule("fast", map("mode", "ENFORCE", "triggers", "down_severe"));
    cc.setAutoPauseRule("slow", map("mode", "ENFORCE", "triggers", "down_mild"));
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);

    // 35% down only just now: only the severe rule has matured
    AutoPauseDetector.Decision severe = _detector
        .evaluate(cfg, snapshot(NOW, 35, NOW - 10_000, 0, 0, 0), new HashMap<>(), 0);
    Assert.assertEquals(severe.getFirings().size(), 1);
    Assert.assertEquals(severe.getFirings().get(0).getRule(), "fast");

    // 15% down for a long time: below the severe threshold, above the mild one for long enough
    AutoPauseDetector.Decision mild = _detector
        .evaluate(cfg, snapshot(NOW, 15, NOW - 400_000, 0, 0, 0), new HashMap<>(), 0);
    Assert.assertEquals(mild.getFirings().size(), 1);
    Assert.assertEquals(mild.getFirings().get(0).getRule(), "slow");
  }

  private static ClusterConfig mixedConfig(String operator, String downMode, String stuckMode) {
    ClusterConfig cc = new ClusterConfig("c");
    cc.setAutoPauseMode("ENFORCE");
    cc.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", downMode, "percent", "10", "durationMs", "120000"));
    cc.setAutoPauseTrigger("STUCK_TRANSITIONS",
        map("mode", stuckMode, "percent", "5", "durationMs", "180000"));
    cc.setAutoPauseRule("r", map("mode", "ENFORCE", "operator", operator,
        "triggers", "DOWN_INSTANCES,STUCK_TRANSITIONS"));
    return cc;
  }

  @Test
  public void testAnyRuleEnforcesWhenLogOnlySiblingAlsoBreaches() {
    AutoPauseConfig cfg = AutoPauseConfig.from(mixedConfig("ANY", "ENFORCE", "LOG_ONLY"));
    AutoPauseDetector.Decision both = _detector.evaluate(cfg,
        snapshot(NOW, 15, NOW - 190_000, 6, NOW - 400_000, 0), new HashMap<>(), 0);
    Assert.assertNotNull(both.getEnforcedFiring());
    Assert.assertEquals(both.getRulesToLatch().size(), 1);
    Assert.assertTrue(both.getEnforcedFiring().getDescription().contains("STUCK_TRANSITIONS"));

    // Only the LOG_ONLY trigger breaches: report, never pause
    AutoPauseDetector.Decision logOnly = _detector.evaluate(cfg,
        snapshot(NOW, 0, 0, 6, NOW - 400_000, 0), new HashMap<>(), 0);
    Assert.assertEquals(logOnly.getFirings().size(), 1);
    Assert.assertNull(logOnly.getEnforcedFiring());
    Assert.assertTrue(logOnly.getRulesToLatch().isEmpty());
  }

  @Test
  public void testAllRuleStillRequiresLogOnlyTriggerAndOnlyLogs() {
    AutoPauseConfig cfg = AutoPauseConfig.from(mixedConfig("ALL", "ENFORCE", "LOG_ONLY"));
    // The LOG_ONLY trigger does not breach, so the ALL rule does not fire at all
    Assert.assertTrue(_detector.evaluate(cfg,
        snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), new HashMap<>(), 0).getFirings().isEmpty());
    // Both breach: the rule fires, but the LOG_ONLY trigger lowers it to logging
    AutoPauseDetector.Decision both = _detector.evaluate(cfg,
        snapshot(NOW, 15, NOW - 190_000, 6, NOW - 400_000, 0), new HashMap<>(), 0);
    Assert.assertEquals(both.getFirings().size(), 1);
    Assert.assertNull(both.getEnforcedFiring());
    Assert.assertTrue(both.getRulesToLatch().isEmpty());
  }

  @Test
  public void testLatchReleasesWhenAnotherTriggerOfTheRuleIsOff() {
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", 0L));
    AutoPauseSnapshot healthy = snapshot(NOW, 0, 0, 0, 0, 0);

    // ANY: the OFF trigger can never fire, so it must not hold the latch
    AutoPauseDetector.Decision any = _detector.evaluate(
        AutoPauseConfig.from(mixedConfig("ANY", "ENFORCE", "OFF")), healthy, new HashMap<>(), 0,
        latched);
    Assert.assertEquals(any.getLatched().get("r"), Long.valueOf(NOW));

    // ALL with an OFF trigger cannot fire at all
    AutoPauseDetector.Decision all = _detector.evaluate(
        AutoPauseConfig.from(mixedConfig("ALL", "ENFORCE", "OFF")),
        snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), new HashMap<>(), 0, latched);
    Assert.assertEquals(all.getLatched().get("r"), Long.valueOf(NOW));
  }

  @Test
  public void testAllLatchReleasesOnceOneKnownTriggerIsClear() {
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", 0L));
    // DOWN_INSTANCES is still down but STUCK_TRANSITIONS is clear, so the ALL rule cannot fire
    AutoPauseDetector.Decision d = _detector.evaluate(
        AutoPauseConfig.from(mixedConfig("ALL", "ENFORCE", "ENFORCE")),
        snapshot(NOW, 15, NOW - 190_000, 0, 0, 0), new HashMap<>(), 0, latched);
    Assert.assertEquals(d.getLatched().get("r"), Long.valueOf(NOW));
  }

  @Test
  public void testUnknownLastEvaluationOrBadWindowStartDoesNotFireImmediately() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    AutoPauseSnapshot errors = snapshot(NOW, 0, 0, 0, 0, 50);

    // A day-old window with an unreadable last evaluation time restarts
    Map<String, Long> old = new HashMap<>(
        Collections.singletonMap("ERROR_PARTITIONS", NOW - 86_400_000L));
    AutoPauseDetector.Decision unknown = _detector.evaluate(cfg, errors, old, 0);
    Assert.assertNull(unknown.getEnforcedFiring());
    Assert.assertEquals(unknown.getBreachSince().get("ERROR_PARTITIONS"), Long.valueOf(NOW));

    // A zero or negative window start is not trusted either
    Map<String, Long> zero = new HashMap<>(Collections.singletonMap("ERROR_PARTITIONS", 0L));
    AutoPauseDetector.Decision bad = _detector.evaluate(cfg, errors, zero, NOW - 1000);
    Assert.assertNull(bad.getEnforcedFiring());
    Assert.assertEquals(bad.getBreachSince().get("ERROR_PARTITIONS"), Long.valueOf(NOW));
  }

  @Test
  public void testFractionalPercentCohortMatchesExceeds() {
    AutoPauseTriggerConfig c = AutoPauseConfig.from(
        cfgWithPercent("2.2")).getTriggers().get("DOWN_INSTANCES");
    // 33 of 1500 is 2.2%, so exceeds() fires at 33 and the cohort size must agree
    Assert.assertTrue(BuiltInAutoPauseTriggers.exceeds(33, 1500, c));
    Assert.assertEquals(BuiltInAutoPauseTriggers.minCountForPercent(1500, 2.2), 33);
    Assert.assertEquals(BuiltInAutoPauseTriggers.minCountForPercent(100, 10), 10);
  }

  private static ClusterConfig cfgWithPercent(String percent) {
    ClusterConfig cc = new ClusterConfig("c");
    cc.setAutoPauseMode("ENFORCE");
    cc.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", percent, "durationMs", "120000"));
    return cc;
  }

  @Test
  public void testFutureSessionStartsAreNotChurn() {
    AutoPauseTriggerConfig churn = AutoPauseTriggerConfig.parse("SESSION_CHURN",
        map("mode", "ENFORCE", "percent", "1", "windowMs", "60000", "minLosses", "2"));
    Map<String, List<Long>> starts = new HashMap<>();
    starts.put("i1", java.util.Arrays.asList(NOW + 5000, NOW + 6000));
    AutoPauseSnapshot s = new AutoPauseSnapshot(NOW, 100, 100, new HashMap<>(), new HashMap<>(),
        1000, 0, 0, starts, true);
    Assert.assertFalse(new BuiltInAutoPauseTriggers.SessionChurn().evaluate(s, churn).isBreached());
  }

  @Test
  public void testChangedTriggerTypeDoesNotInheritWindow() {
    ClusterConfig cc = new ClusterConfig("c");
    cc.setAutoPauseMode("ENFORCE");
    cc.setAutoPauseTrigger("T", map("type", "ERROR_PARTITIONS", "mode", "ENFORCE",
        "percent", "3", "durationMs", "300000"));
    cc.setAutoPauseRule("r", map("mode", "ENFORCE", "triggers", "T"));
    AutoPauseSnapshot errors = snapshot(NOW, 0, 0, 0, 0, 50);
    AutoPauseDetector.Decision first = _detector.evaluate(AutoPauseConfig.from(cc), errors,
        new HashMap<>(), 0);
    Assert.assertEquals(first.getBreachSince().keySet().iterator().next(), "T|ERROR_PARTITIONS");

    cc.setAutoPauseTrigger("T", map("type", "MISSING_TOP_STATE", "mode", "ENFORCE",
        "percent", "3", "durationMs", "300000"));
    AutoPauseSnapshot later = new AutoPauseSnapshot(NOW + 400_000, 100, 100, new HashMap<>(),
        new HashMap<>(), 1000, 0, 50);
    Map<String, Long> old = new HashMap<>(first.getBreachSince());
    AutoPauseDetector.Decision d = _detector.evaluate(AutoPauseConfig.from(cc), later, old,
        NOW + 399_000);
    Assert.assertNull(d.getEnforcedFiring());
  }

  @Test
  public void testSimultaneousFiringsAreReportedInRuleNameOrder() {
    ClusterConfig cc = config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS");
    cc.setAutoPauseRule("a", map("mode", "ENFORCE", "triggers", "ERROR_PARTITIONS"));
    cc.setAutoPauseRule("z", map("mode", "ENFORCE", "triggers", "ERROR_PARTITIONS"));
    Map<String, Long> persisted =
        new HashMap<>(Collections.singletonMap("ERROR_PARTITIONS", NOW - 400_000));
    AutoPauseDetector.Decision d = _detector.evaluate(AutoPauseConfig.from(cc),
        snapshot(NOW, 0, 0, 0, 0, 50), persisted, NOW - 1000);
    Assert.assertEquals(d.getFirings().get(0).getRule(), "a");
    Assert.assertEquals(d.getEnforcedFiring().getRule(), "a");
  }

  private static AutoPauseSnapshot bigCluster(long now, int down, long downSince, int stuck,
      long stuckSince) {
    Map<String, Long> d = new HashMap<>();
    for (int i = 0; i < down; i++) {
      d.put("d" + i, downSince);
    }
    Map<String, Long> st = new HashMap<>();
    for (int i = 0; i < stuck; i++) {
      st.put("l" + i, stuckSince);
    }
    return new AutoPauseSnapshot(now, 500, 500 - down, d, st, 1000, 0, 0);
  }

  @Test
  public void testNoPollingUntilEnoughInstancesCouldMature() {
    // 10% of 500 is 50 instances held for 120s
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));

    // One host down is far below 50: waiting cannot make the trigger fire
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 1, NOW - 10_000, 0, 0),
        new HashMap<>(), 0).getNextEvalDelayMs() < 0);
    // 49 is still one short
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 49, NOW - 10_000, 0, 0),
        new HashMap<>(), 0).getNextEvalDelayMs() < 0);
    // 50 are down but not for long enough: poll until they mature
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 50, NOW - 10_000, 0, 0),
        new HashMap<>(), 0).getNextEvalDelayMs() > 0);
  }

  @Test
  public void testRemainingIsTimeUntilThresholdCohortMatures() {
    AutoPauseTriggerConfig c = AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "10", "durationMs", "120000"));
    Map<String, Long> down = new HashMap<>();
    for (int i = 0; i < 40; i++) {
      down.put("old" + i, NOW - 100_000);
    }
    for (int i = 0; i < 20; i++) {
      down.put("new" + i, NOW - 30_000);
    }
    AutoPauseSnapshot s = new AutoPauseSnapshot(NOW, 500, 440, down, new HashMap<>(), 1000, 0, 0);
    // The 50th oldest is a "new" host down 30s, so 90s remain
    Assert.assertEquals(
        new BuiltInAutoPauseTriggers.DownInstances().remainingUntilMatureMs(s, c), 90_000L);
  }

  @Test
  public void testOrdinaryPendingMessagesDoNotCausePolling() {
    // 5% of 500 live instances must hold a stuck candidate before polling is useful
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "STUCK_TRANSITIONS"));
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 0, 0, 3, NOW - 1000),
        new HashMap<>(), 0).getNextEvalDelayMs() < 0);
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 0, 0, 25, NOW - 1000),
        new HashMap<>(), 0).getNextEvalDelayMs() > 0);
  }

  @Test
  public void testMatureWindowStillSchedulesHeartbeat() {
    AutoPauseConfig cfg = AutoPauseConfig.from(
        config("ENFORCE", "ENFORCE", "ALL", "ERROR_PARTITIONS,DOWN_INSTANCES"));
    // Errors held past their 300s duration but DOWN_INSTANCES is not breached: no firing
    Map<String, Long> persisted =
        new HashMap<>(Collections.singletonMap("ERROR_PARTITIONS", NOW - 310_000));
    AutoPauseSnapshot errors = snapshot(NOW, 0, 0, 0, 0, 50);

    // Just evaluated 20s ago, so the next run is due in 40s
    AutoPauseDetector.Decision recent = _detector.evaluate(cfg, errors, persisted, NOW - 20_000);
    Assert.assertTrue(recent.getFirings().isEmpty());
    Assert.assertEquals(recent.getNextEvalDelayMs(), 40_000L);

    // The heartbeat is written now, so the next run is a full interval away
    AutoPauseDetector.Decision due = _detector.evaluate(cfg, errors, persisted, NOW - 70_000);
    Assert.assertTrue(due.isStateChanged());
    Assert.assertEquals(due.getNextEvalDelayMs(), AutoPauseDetector.HEARTBEAT_INTERVAL_MS);
  }

  @Test
  public void testNoHeartbeatWhenNoWindowIsOpen() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 0, 0, 0, 0, 0), new HashMap<>(),
        NOW - 1000).getNextEvalDelayMs() < 0);
  }

  @Test
  public void testControllerClockAheadDoesNotMakeFreshMessagesStuck() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "STUCK_TRANSITIONS"));
    // Read 5 minutes ago by a participant clock that is 40s behind: really 4m20s old
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 0, 0, 50, NOW - 300_000),
        new HashMap<>(), 0).getFirings().isEmpty());
    // Old enough even after allowing for the skew
    Assert.assertNotNull(_detector.evaluate(cfg,
        bigCluster(NOW, 0, 0, 50, NOW - 370_000), new HashMap<>(), 0).getEnforcedFiring());
  }

  @Test
  public void testDownInstancesDurationIsNotPadded() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "DOWN_INSTANCES"));
    Assert.assertNotNull(_detector.evaluate(cfg, snapshot(NOW, 15, NOW - 125_000, 0, 0, 0),
        new HashMap<>(), 0).getEnforcedFiring());
  }

  @Test
  public void testOffTriggerDoesNotLengthenLatchRelease() {
    ClusterConfig cc = mixedConfig("ANY", "ENFORCE", "OFF");
    AutoPauseConfig cfg = AutoPauseConfig.from(cc);
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", NOW - 20_000));
    // DOWN_INSTANCES (120s) is clear; the OFF STUCK_TRANSITIONS must not add its 5 min floor
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 0, 0, 0, 0, 0), new HashMap<>(), 0,
        latched).getLatched().containsKey("r"));
    latched.put("r", NOW - 130_000);
    Assert.assertTrue(_detector.evaluate(cfg, snapshot(NOW, 0, 0, 0, 0, 0), new HashMap<>(), 0,
        latched).getLatched().isEmpty());
  }

  @Test
  public void testFutureDatedReadTimestampsStillSchedulePolling() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "STUCK_TRANSITIONS"));
    // 25 of 500 messages stamped by a participant clock slightly ahead of the controller
    Assert.assertTrue(_detector.evaluate(cfg, bigCluster(NOW, 0, 0, 25, NOW + 300),
        new HashMap<>(), 0).getNextEvalDelayMs() > 0);
  }

  @Test
  public void testLogOnlyShadowDoesNotLengthenAnyLatchButDoesForAll() {
    AutoPauseSnapshot healthy = snapshot(NOW, 0, 0, 0, 0, 0);
    Map<String, Long> latched = new HashMap<>(Collections.singletonMap("r", NOW - 130_000));
    // ANY: only the 120s DOWN_INSTANCES matters, so the latch is released
    Assert.assertTrue(_detector.evaluate(
        AutoPauseConfig.from(mixedConfig("ANY", "ENFORCE", "LOG_ONLY")), healthy,
        new HashMap<>(), 0, latched).getLatched().isEmpty());
    // ALL needs the LOG_ONLY STUCK_TRANSITIONS too, so it is still held
    Assert.assertTrue(_detector.evaluate(
        AutoPauseConfig.from(mixedConfig("ALL", "ENFORCE", "LOG_ONLY")), healthy,
        new HashMap<>(), 0, latched).getLatched().containsKey("r"));
  }

  @Test
  public void testEvaluationTimeInTheFutureRestartsWindows() {
    AutoPauseConfig cfg =
        AutoPauseConfig.from(config("ENFORCE", "ENFORCE", "ANY", "ERROR_PARTITIONS"));
    Map<String, Long> persisted =
        new HashMap<>(Collections.singletonMap("ERROR_PARTITIONS", NOW - 310_000));
    AutoPauseSnapshot errors = snapshot(NOW, 0, 0, 0, 0, 50);
    Assert.assertNotNull(_detector.evaluate(cfg, errors, persisted, NOW - 20_000)
        .getEnforcedFiring());
    Assert.assertNull(_detector.evaluate(cfg, errors, new HashMap<>(persisted), NOW + 300_000)
        .getEnforcedFiring());
  }
}
