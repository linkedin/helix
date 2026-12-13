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
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Arrays;
import javax.management.JMException;
import javax.management.ObjectName;

import org.apache.helix.monitoring.mbeans.dynamicMBeans.DynamicMBeanProvider;
import org.apache.helix.monitoring.mbeans.dynamicMBeans.SimpleDynamicMetric;

/**
 * Per rule and trigger gauges of how close an auto pause rule is to firing: the observed value as
 * a fraction of its threshold, and the fraction of the required duration that has elapsed. -1
 * means unavailable or not meaningful.
 */
public class AutoPauseTriggerMonitor extends DynamicMBeanProvider {
  private final ClusterStatusMonitor _cluster;
  private final String _rule;
  private final String _trigger;
  private final SimpleDynamicMetric<Double> _valueRatio =
      new SimpleDynamicMetric<>("ValueRatioGauge", -1.0);
  private final SimpleDynamicMetric<Double> _windowProgress =
      new SimpleDynamicMetric<>("WindowProgressGauge", -1.0);

  public AutoPauseTriggerMonitor(ClusterStatusMonitor cluster, String rule, String trigger) {
    _cluster = cluster;
    _rule = rule;
    _trigger = trigger;
  }

  public void update(double valueRatio, double windowProgress) {
    _valueRatio.updateValue(valueRatio);
    _windowProgress.updateValue(windowProgress);
  }

  @Override
  public String getSensorName() {
    return "AutoPause." + _cluster.getClusterName() + "." + _rule + "." + _trigger;
  }

  // Quote only when needed, so normal names stay unquoted in JMX keys and metric labels
  private static String beanValue(String value) {
    return ClusterStatusMonitor.JMX_SPECIAL_CHARS.matcher(value).find()
        ? ObjectName.quote(value) : value;
  }

  @Override
  public AutoPauseTriggerMonitor register() throws JMException {
    String name = _cluster.clusterBeanName() + ",autoPauseRule=" + beanValue(_rule)
        + ",autoPauseTrigger=" + beanValue(_trigger);
    doRegister(Arrays.asList(_valueRatio, _windowProgress), _cluster.getObjectName(name));
    return this;
  }
}
