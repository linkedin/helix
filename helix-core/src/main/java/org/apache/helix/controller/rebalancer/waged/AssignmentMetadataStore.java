package org.apache.helix.controller.rebalancer.waged;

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

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import java.util.stream.Collectors;
import org.apache.helix.BucketDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixProperty;
import org.apache.helix.manager.zk.ZkBucketDataAccessor;
import org.apache.helix.model.ResourceAssignment;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.datamodel.serializer.ZNRecordJacksonSerializer;
import org.apache.helix.zookeeper.zkclient.exception.ZkNoNodeException;
import org.apache.helix.zookeeper.zkclient.serialize.ZkSerializer;

/**
 * A placeholder before we have the real assignment metadata store.
 */
public class AssignmentMetadataStore {
  private static final String ASSIGNMENT_METADATA_KEY = "ASSIGNMENT_METADATA";
  private static final String BASELINE_TEMPLATE = "/%s/%s/BASELINE";
  private static final String BEST_POSSIBLE_TEMPLATE = "/%s/%s/BEST_POSSIBLE";
  private static final String BASELINE_KEY = "BASELINE";
  private static final String BEST_POSSIBLE_KEY = "BEST_POSSIBLE";
  private static final ZkSerializer SERIALIZER = new ZNRecordJacksonSerializer();

  private final BucketDataAccessor _dataAccessor;
  private final String _baselinePath;
  private final String _bestPossiblePath;
  // The map structure is copy-on-write: a published map is never structurally modified. Writers
  // replace the reference under the store's lock, so the getters can hand out the current map
  // without locking. The ResourceAssignment values are shared with callers, not copied, so
  // callers must treat them as read-only.
  protected volatile Map<String, ResourceAssignment> _globalBaseline;
  protected volatile Map<String, ResourceAssignment> _bestPossibleAssignment;
  protected volatile int _bestPossibleVersion = 0;
  protected volatile int _lastPersistedBestPossibleVersion = 0;

  AssignmentMetadataStore(String metadataStoreAddrs, String clusterName) {
    this(new ZkBucketDataAccessor(metadataStoreAddrs), clusterName);
  }

  protected AssignmentMetadataStore(BucketDataAccessor bucketDataAccessor, String clusterName) {
    _dataAccessor = bucketDataAccessor;
    _baselinePath = getBaselinePath(clusterName);
    _bestPossiblePath = getBestPossiblePath(clusterName);
  }

  /**
   * Returns the metadata store path holding the persisted WAGED baseline assignment.
   * Exposed so that read-only consumers, such as the REST layer, can locate the assignment without
   * duplicating the path layout.
   * @param clusterName the cluster whose baseline assignment is being located
   * @return the bucketized root path of the baseline assignment
   */
  public static String getBaselinePath(String clusterName) {
    return String.format(BASELINE_TEMPLATE, clusterName, ASSIGNMENT_METADATA_KEY);
  }

  /**
   * Returns the metadata store path holding the persisted WAGED best possible assignment.
   * Exposed so that read-only consumers, such as the REST layer, can locate the assignment without
   * duplicating the path layout.
   * @param clusterName the cluster whose best possible assignment is being located
   * @return the bucketized root path of the best possible assignment
   */
  public static String getBestPossiblePath(String clusterName) {
    return String.format(BEST_POSSIBLE_TEMPLATE, clusterName, ASSIGNMENT_METADATA_KEY);
  }

  /**
   * @return the cached baseline assignment, read from the metadata store if not cached yet. The
   *         returned map is unmodifiable and later persists or {@link #reset()} do not change its
   *         structure. Its ResourceAssignment values are shared, not copied, so treat them as
   *         read-only.
   */
  public Map<String, ResourceAssignment> getBaseline() {
    // Return the in-memory baseline. If null, read from ZK. This is to minimize reads from ZK
    Map<String, ResourceAssignment> baseline = _globalBaseline;
    if (baseline == null) {
      // double-checked locking
      synchronized (this) {
        baseline = _globalBaseline;
        if (baseline == null) {
          baseline = fetchAssignmentOrDefault(_baselinePath);
          _globalBaseline = baseline;
        }
      }
    }
    return baseline;
  }

  /**
   * Check to see if the latest persisted version of best possible assignment in the cache has been
   * persisted to metadata store.
   *
   * @return true if the latest version has been persisted, false otherwise.
   */
  protected boolean hasPersistedLatestBestPossibleAssignment() {
    return _lastPersistedBestPossibleVersion == _bestPossibleVersion;
  }

  /**
   * @return the cached best possible assignment, read from the metadata store if not cached yet.
   *         The returned map is unmodifiable and later persists or {@link #reset()} do not change
   *         its structure. Its ResourceAssignment values are shared, not copied, so treat them as
   *         read-only.
   */
  public Map<String, ResourceAssignment> getBestPossibleAssignment() {
    // Return the in-memory baseline. If null, read from ZK. This is to minimize reads from ZK
    Map<String, ResourceAssignment> bestPossibleAssignment = _bestPossibleAssignment;
    if (bestPossibleAssignment == null) {
      // double-checked locking
      synchronized (this) {
        bestPossibleAssignment = _bestPossibleAssignment;
        if (bestPossibleAssignment == null) {
          bestPossibleAssignment = fetchAssignmentOrDefault(_bestPossiblePath);
          _bestPossibleAssignment = bestPossibleAssignment;
        }
      }
    }
    return bestPossibleAssignment;
  }

  private Map<String, ResourceAssignment> fetchAssignmentOrDefault(String path) {
    try {
      HelixProperty assignment = _dataAccessor.compressedBucketRead(path, HelixProperty.class);
      return Collections.unmodifiableMap(splitAssignments(assignment));
    } catch (ZkNoNodeException ex) {
      // Metadata does not exist, so return an empty map
      return Collections.emptyMap();
    }
  }

  /**
   * @param newAssignment
   * @param path the path of the assignment record
   * @param key  the key of the assignment in the record
   * @throws HelixException if the method failed to persist the baseline.
   */
  private void persistAssignmentToMetadataStore(Map<String, ResourceAssignment> newAssignment, String path, String key)
      throws HelixException {
    // TODO: Make the write async?
    // Persist to ZK
    HelixProperty combinedAssignments = combineAssignments(key, newAssignment);
    try {
      _dataAccessor.compressedBucketWrite(path, combinedAssignments);
    } catch (IOException e) {
      throw new HelixException(String.format("Failed to persist %s assignment to path %s", key, path), e);
    }
  }

  /**
   * Persist a new baseline assignment to metadata store first, then to memory
   * @param globalBaseline
   */
  public synchronized void persistBaseline(Map<String, ResourceAssignment> globalBaseline) {
    // Create defensive copy so that the in-memory assignment is not modified after it is persisted
    Map<String, ResourceAssignment> baselineCopy = globalBaseline.entrySet().stream().collect(
        Collectors.toMap(Map.Entry::getKey,
            entry -> new ResourceAssignment(entry.getValue().getRecord())));
    // write to metadata store
    persistAssignmentToMetadataStore(baselineCopy, _baselinePath, BASELINE_KEY);
    // write to memory
    _globalBaseline = Collections.unmodifiableMap(baselineCopy);
  }

  /**
   * Persist a new best possible assignment to metadata store first, then to memory.
   * Increment best possible version by 1 - this is a high priority in-memory write.
   * @param bestPossibleAssignment
   */
  public synchronized void persistBestPossibleAssignment(Map<String, ResourceAssignment> bestPossibleAssignment) {
    // Create defensive copy so that the in-memory assignment is not modified after it is persisted
    Map<String, ResourceAssignment> bestPossibleAssignmentCopy = bestPossibleAssignment.entrySet().stream().collect(
        Collectors.toMap(Map.Entry::getKey,
            entry -> new ResourceAssignment(entry.getValue().getRecord())));
    // write to metadata store
    persistAssignmentToMetadataStore(bestPossibleAssignmentCopy, _bestPossiblePath, BEST_POSSIBLE_KEY);
    // write to memory
    _bestPossibleAssignment = Collections.unmodifiableMap(bestPossibleAssignmentCopy);
    _bestPossibleVersion++;
    _lastPersistedBestPossibleVersion = _bestPossibleVersion;
  }

  /**
   * Attempts to persist Best Possible Assignment in memory from an asynchronous thread.
   * Persist only happens when the provided version is not stale - this is a low priority in-memory write.
   * @param bestPossibleAssignment - new assignment to be persisted
   * @param newVersion - attempted new version to write. This version is obtained earlier from getBestPossibleVersion()
   * @return true if the attempt succeeded, false otherwise.
   */
  public synchronized boolean asyncUpdateBestPossibleAssignmentCache(
      Map<String, ResourceAssignment> bestPossibleAssignment, int newVersion) {
    // Check if the version is stale by this point
    if (newVersion > _bestPossibleVersion) {
      _bestPossibleAssignment = Collections.unmodifiableMap(new HashMap<>(bestPossibleAssignment));
      _bestPossibleVersion = newVersion;
      return true;
    }

    return false;
  }

  public int getBestPossibleVersion() {
    return _bestPossibleVersion;
  }

  public synchronized void clearAssignmentMetadata() {
    persistAssignmentToMetadataStore(Collections.emptyMap(), _baselinePath, BASELINE_KEY);
    persistAssignmentToMetadataStore(Collections.emptyMap(), _bestPossiblePath, BEST_POSSIBLE_KEY);
    _globalBaseline = Collections.emptyMap();
    _bestPossibleAssignment = Collections.emptyMap();
  }

  /**
   * Drops the cached assignments so that the next read loads them from the metadata store. The
   * maps handed out before are not cleared.
   */
  protected synchronized void reset() {
    _bestPossibleAssignment = null;
    _globalBaseline = null;
  }

  protected void finalize() {
    // To ensure all resources are released.
    close();
  }

  // Close to release all the resources.
  public void close() {
    _dataAccessor.disconnect();
  }

  /**
   * Produces one HelixProperty that contains all assignment data.
   * @param name
   * @param assignmentMap
   * @return
   */
  private HelixProperty combineAssignments(String name,
      Map<String, ResourceAssignment> assignmentMap) {
    HelixProperty property = new HelixProperty(name);
    // Add each resource's assignment as a simple field in one ZNRecord
    // Node that don't use Arrays.toString() for the record converting. The deserialize will fail.
    assignmentMap.forEach((resource, assignment) -> property.getRecord().setSimpleField(resource,
        new String(SERIALIZER.serialize(assignment.getRecord()))));
    return property;
  }

  /**
   * Returns a Map of (ResourceName, ResourceAssignment) pairs.
   * This is the inverse of {@link #combineAssignments(String, Map)} and is exposed so that
   * read-only consumers, such as the REST layer, decode a persisted assignment with the exact same
   * contract the controller used to encode it.
   * @param property the combined assignment read from the bucketized metadata store
   * @return the per-resource assignments
   */
  public static Map<String, ResourceAssignment> splitAssignments(HelixProperty property) {
    Map<String, ResourceAssignment> assignmentMap = new HashMap<>();
    // Convert each resource's assignment String into a ResourceAssignment object and put it in a
    // map
    property.getRecord().getSimpleFields()
        .forEach((resource, assignmentStr) -> assignmentMap.put(resource,
            new ResourceAssignment((ZNRecord) SERIALIZER.deserialize(assignmentStr.getBytes()))));
    return assignmentMap;
  }

  protected boolean isBaselineChanged(Map<String, ResourceAssignment> newBaseline) {
    return !getBaseline().equals(newBaseline);
  }

  protected boolean isBestPossibleChanged(Map<String, ResourceAssignment> newBestPossible) {
    return !getBestPossibleAssignment().equals(newBestPossible);
  }
}
