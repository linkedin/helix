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

/**
 * How the auto-pause detector reacts to a breach. Ordered from least to most intrusive.
 */
public enum AutoPauseMode {
  OFF,
  LOG_ONLY,
  ENFORCE;

  public static AutoPauseMode parse(String value, AutoPauseMode defaultMode) {
    if (value == null) {
      return defaultMode;
    }
    try {
      return valueOf(value.trim().toUpperCase());
    } catch (IllegalArgumentException e) {
      // An unreadable mode must never enforce
      return OFF;
    }
  }

  /**
   * @return the least intrusive of the given modes
   */
  public static AutoPauseMode mostConservative(AutoPauseMode first, AutoPauseMode... others) {
    AutoPauseMode result = first;
    for (AutoPauseMode mode : others) {
      if (mode.ordinal() < result.ordinal()) {
        result = mode;
      }
    }
    return result;
  }
}
