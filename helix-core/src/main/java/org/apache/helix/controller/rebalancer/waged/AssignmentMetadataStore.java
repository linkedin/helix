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
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.helix.BucketDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixProperty;
import org.apache.helix.manager.zk.ZkBucketDataAccessor;
import org.apache.helix.model.Partition;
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
  // volatile for double-checked locking
  protected volatile Map<String, ResourceAssignment> _globalBaseline;
  protected volatile Map<String, ResourceAssignment> _bestPossibleAssignment;
  protected volatile int _bestPossibleVersion = 0;
  protected volatile int _lastPersistedBestPossibleVersion = 0;
  protected volatile int _baselineVersion = 0;
  private PendingPartial _pendingPartial;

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

  public Map<String, ResourceAssignment> getBaseline() {
    Map<String, ResourceAssignment> snapshot = _globalBaseline;
    if (snapshot != null) {
      return snapshot;
    }
    synchronized (this) {
      if (_globalBaseline == null) {
        _globalBaseline = fetchAssignmentOrDefault(_baselinePath);
      }
      return _globalBaseline;
    }
  }

  // A disk reservation is optional. Never load the baseline from storage for one.
  ResourceAssignment getCachedBaseline(String resource) {
    Map<String, ResourceAssignment> baseline = _globalBaseline;
    return baseline == null ? null : baseline.get(resource);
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

  public Map<String, ResourceAssignment> getBestPossibleAssignment() {
    Map<String, ResourceAssignment> snapshot = _bestPossibleAssignment;
    if (snapshot != null) {
      return snapshot;
    }
    synchronized (this) {
      if (_bestPossibleAssignment == null) {
        _bestPossibleAssignment = fetchAssignmentOrDefault(_bestPossiblePath);
      }
      return _bestPossibleAssignment;
    }
  }

  private Map<String, ResourceAssignment> fetchAssignmentOrDefault(String path) {
    try {
      HelixProperty assignment = _dataAccessor.compressedBucketRead(path, HelixProperty.class);
      return splitAssignments(assignment);
    } catch (ZkNoNodeException ex) {
      // Metadata does not exist, so return an empty map
      return new HashMap<>();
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
    // Publish the whole snapshot. A partial worker can still be reading the previous one.
    _globalBaseline = baselineCopy;
    _baselineVersion++;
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
    _bestPossibleAssignment = bestPossibleAssignmentCopy;
    _bestPossibleVersion++;
    _lastPersistedBestPossibleVersion = _bestPossibleVersion;
    _pendingPartial = null;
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
      _bestPossibleAssignment = new HashMap<>(bestPossibleAssignment);
      _bestPossibleVersion = newVersion;
      return true;
    }

    return false;
  }

  // Keep the input with its cache version, not with the worker that computed it.
  // A new rebalancer can take over the same cache before the first dispatch.
  static final class PendingPartial {
    final int version;
    final Set<String> live;
    final Map<String, ResourceAssignment> baseline;
    final Map<String, ResourceAssignment> input;

    PendingPartial(int version, Set<String> live, Map<String, ResourceAssignment> baseline,
        Map<String, ResourceAssignment> input) {
      this.version = version;
      this.live = live;
      this.baseline = baseline;
      this.input = input;
    }
  }

  synchronized boolean cachePartial(Map<String, ResourceAssignment> assignment, PendingPartial pending) {
    if (!asyncUpdateBestPossibleAssignmentCache(assignment, pending.version)) {
      return false;
    }
    _pendingPartial = pending;
    return true;
  }

  // Reading a proposal does not commit it. A failed write must leave it subject
  // to the same checks on the next pass.
  synchronized PendingPartial getPendingPartial() {
    PendingPartial pending = _pendingPartial;
    return pending != null && pending.version == _bestPossibleVersion
        && !hasPersistedLatestBestPossibleAssignment() ? pending : null;
  }

  public int getBestPossibleVersion() {
    return _bestPossibleVersion;
  }

  public int getBaselineVersion() {
    return _baselineVersion;
  }

  /**
   * Writes the given partitions (resource -> partition -> instance state map) into the baseline and
   * the best possible assignment, in one step against the async baseline and partial runners,
   * unless either was written since the given versions were read.
   * @return true if it wrote anything
   */
  public synchronized boolean overwritePartitionsIfUnchanged(
      Map<String, Map<Partition, Map<String, String>>> baselinePartitions,
      Map<String, Map<Partition, Map<String, String>>> bestPossiblePartitions,
      int baselineVersion, int bestPossibleVersion) {
    // A partial worker may have updated the cache before the caller read the version.
    // A reset must not persist that proposal before the next pass validates its slots.
    if (baselineVersion != _baselineVersion || bestPossibleVersion != _bestPossibleVersion
        || getPendingPartial() != null) {
      return false;
    }
    Map<String, ResourceAssignment> baseline = withPartitions(getBaseline(), baselinePartitions);
    Map<String, ResourceAssignment> bestPossible =
        withPartitions(getBestPossibleAssignment(), bestPossiblePartitions);
    boolean baselineChanged = isBaselineChanged(baseline);
    boolean bestPossibleChanged = isBestPossibleChanged(bestPossible);
    if (baselineChanged) {
      persistBaseline(baseline);
    }
    if (bestPossibleChanged) {
      persistBestPossibleAssignment(bestPossible);
    }
    return baselineChanged || bestPossibleChanged;
  }

  static Map<String, ResourceAssignment> withPartitions(
      Map<String, ResourceAssignment> assignments,
      Map<String, Map<Partition, Map<String, String>>> partitions) {
    Map<String, ResourceAssignment> result = new HashMap<>(assignments);
    partitions.forEach((resource, stateMaps) -> {
      ResourceAssignment old = result.get(resource);
      ResourceAssignment updated = old == null ? new ResourceAssignment(resource)
          : new ResourceAssignment(old.getRecord());
      stateMaps.forEach(updated::addReplicaMap);
      result.put(resource, updated);
    });
    return result;
  }

  public synchronized void clearAssignmentMetadata() {
    persistBaseline(Collections.emptyMap());
    persistBestPossibleAssignment(Collections.emptyMap());
  }

  protected synchronized void reset() {
    // Reject outstanding writes from the previous leadership term, including workers
    // that have read their inputs but have not published a result yet.
    _baselineVersion++;
    _bestPossibleVersion++;
    _lastPersistedBestPossibleVersion = _bestPossibleVersion;
    _pendingPartial = null;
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
