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

public class TestAutoPauseConfig {
  private static Map<String, String> map(String... kv) {
    Map<String, String> m = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      m.put(kv[i], kv[i + 1]);
    }
    return m;
  }

  @Test
  public void testInvalidThresholdsAreDisabled() {
    Assert.assertEquals(AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "NaN")).getMode(), AutoPauseMode.OFF);
    Assert.assertEquals(AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "0")).getMode(), AutoPauseMode.OFF);
    Assert.assertEquals(AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "count", "20", "durationMs", "-1")).getMode(),
        AutoPauseMode.OFF);
    Assert.assertEquals(AutoPauseTriggerConfig.parse("FAST_LOSS",
        map("mode", "ENFORCE", "count", "20")).getMode(), AutoPauseMode.OFF);
  }

  @Test
  public void testNullValuesAreDisabledNotThrown() {
    Assert.assertEquals(AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", null)).getMode(), AutoPauseMode.OFF);
    Assert.assertEquals(AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "count", "5", "durationMs", null)).getMode(), AutoPauseMode.OFF);
    // A null operator falls back to the default instead of throwing
    Assert.assertEquals(AutoPauseRuleConfig.parse("rule",
        map("mode", "ENFORCE", "operator", null, "triggers", "DOWN_INSTANCES")).getOperator(),
        AutoPauseRuleConfig.Operator.ALL);
  }

  @Test
  public void testConfigFromClusterConfigParsesTriggersAndRules() {
    ClusterConfig clusterConfig = new ClusterConfig("cluster");
    clusterConfig.setAutoPauseMode("ENFORCE");
    clusterConfig.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "30", "durationMs", "1000"));
    clusterConfig.setAutoPauseRule("rule",
        map("mode", "LOG_ONLY", "operator", "any", "triggers", "DOWN_INSTANCES, FAST_LOSS"));

    AutoPauseConfig config = AutoPauseConfig.from(clusterConfig);
    Assert.assertEquals(config.getMode(), AutoPauseMode.ENFORCE);
    Assert.assertEquals(config.getTriggers().get("DOWN_INSTANCES").getPercent(), 30.0);
    Assert.assertEquals(config.getRules().get("rule").getOperator(),
        AutoPauseRuleConfig.Operator.ANY);
    Assert.assertEquals(config.getRules().get("rule").getTriggers().size(), 2);
    Assert.assertEquals(config.getRules().get("rule").getMode(), AutoPauseMode.LOG_ONLY);
  }

  @Test
  public void testDefinitionsAreDefensivelyCopied() {
    ClusterConfig clusterConfig = new ClusterConfig("cluster");
    clusterConfig.setAutoPauseRule("rule", map("mode", "ENFORCE"));
    clusterConfig.getAutoPauseDefinitions(true).get("rule").put("mode", "OFF");
    Assert.assertEquals(clusterConfig.getAutoPauseDefinitions(true).get("rule").get("mode"),
        "ENFORCE");
  }

  @Test
  public void testRuleTriggerNamesAreNormalizedAndChecked() {
    Assert.assertEquals(AutoPauseRuleConfig.parse("rule",
        map("mode", "ENFORCE", "triggers", "down_instances, Fast_Loss")).getTriggers(),
        java.util.Arrays.asList("DOWN_INSTANCES", "FAST_LOSS"));

    ClusterConfig clusterConfig = new ClusterConfig("cluster");
    clusterConfig.setAutoPauseTrigger("DOWN_INSTANCES",
        map("mode", "OFF", "percent", "30"));
    clusterConfig.setAutoPauseRule("typo",
        map("mode", "ENFORCE", "triggers", "DOWN_INSTANCE,down_instances"));
    clusterConfig.setAutoPauseRule("off", map("mode", "OFF", "triggers", "MISSING"));
    // A defined trigger that is OFF is deliberate and not reported
    Assert.assertEquals(AutoPauseConfig.from(clusterConfig).getProblems(),
        java.util.Collections.singletonList("Rule typo references undefined trigger DOWN_INSTANCE"));
  }

  @Test
  public void testTriggerTypeDefaultsToNameAndAllowsSeveralInstances() {
    AutoPauseTriggerConfig byName = AutoPauseTriggerConfig.parse("DOWN_INSTANCES",
        map("mode", "ENFORCE", "percent", "10"));
    Assert.assertEquals(byName.getType(), "DOWN_INSTANCES");

    ClusterConfig clusterConfig = new ClusterConfig("cluster");
    clusterConfig.setAutoPauseTrigger("down_severe",
        map("type", "down_instances", "mode", "ENFORCE", "percent", "30"));
    clusterConfig.setAutoPauseTrigger("down_mild",
        map("type", "DOWN_INSTANCES", "mode", "ENFORCE", "percent", "10", "durationMs", "300000"));
    clusterConfig.setAutoPauseRule("fast", map("mode", "ENFORCE", "triggers", "down_severe"));
    AutoPauseConfig config = AutoPauseConfig.from(clusterConfig);
    Assert.assertEquals(config.getTriggers().get("DOWN_SEVERE").getType(), "DOWN_INSTANCES");
    Assert.assertEquals(config.getTriggers().get("DOWN_SEVERE").getPercent(), 30.0);
    Assert.assertEquals(config.getTriggers().get("DOWN_MILD").getPercent(), 10.0);
    Assert.assertTrue(config.getProblems().isEmpty());
  }

  @Test
  public void testWindowRequirementFollowsType() {
    Assert.assertEquals(AutoPauseTriggerConfig.parse("recent_loss",
        map("type", "FAST_LOSS", "mode", "ENFORCE", "count", "20")).getMode(), AutoPauseMode.OFF);
    Assert.assertEquals(AutoPauseTriggerConfig.parse("recent_loss",
        map("type", "FAST_LOSS", "mode", "ENFORCE", "count", "20", "windowMs", "60000")).getMode(),
        AutoPauseMode.ENFORCE);
  }
}
