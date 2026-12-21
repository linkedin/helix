package org.apache.helix.task;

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

import java.util.concurrent.TimeUnit;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.SystemPropertyKeys;
import org.apache.helix.manager.zk.ZKHelixManager;
import org.apache.helix.model.CurrentState;
import org.apache.helix.task.TaskResult.Status;
import org.apache.helix.util.InstanceValidationUtil;
import org.apache.helix.zookeeper.zkclient.exception.ZkInterruptedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A wrapping {@link Runnable} used to manage the life-cycle of a user-defined {@link Task}
 * implementation.
 */
public class TaskRunner implements Runnable {
  private static final Logger LOG = LoggerFactory.getLogger(TaskRunner.class);
  static final long DEFAULT_FINAL_STATE_RETRY_TIMEOUT_MS = 30 * 60 * 1000L;
  static final long DEFAULT_FINAL_STATE_RETRY_INITIAL_INTERVAL_MS = 1000L;
  static final long DEFAULT_FINAL_STATE_RETRY_MAX_INTERVAL_MS = 15 * 1000L;
  static final int MAX_WRITE_FALSE_ATTEMPTS = 3;

  private enum WriteOutcome {
    WRITTEN,
    SKIPPED_UNREGISTERED,
    FAILED
  }

  private final HelixManager _manager;
  private final String _taskName;
  private final String _taskPartition;
  private final String _sessionId;
  private final String _instance;
  // Synchronization object used to signal that the task has been scheduled on a thread.
  private final Object _startedSync = new Object();
  // Synchronization object used to signal that the task has finished.
  private final Object _doneSync = new Object();
  // Synchronization object used to wake a retrying final-state write on reset() or controller cancel.
  private final Object _resetSync = new Object();
  private final Task _task;
  private final long _finalStateRetryTimeoutMs;
  private final long _finalStateRetryInitialIntervalMs;
  private final long _finalStateRetryMaxIntervalMs;
  // Stores the result of the task once it has finished.
  private volatile TaskResult _result = null;
  // If true, indicates that the task has started.
  private volatile boolean _started = false;
  // If true, indicates that the task was canceled due to a task timeout.
  private volatile boolean _timeout = false;
  // If true, indicates that the task has finished.
  private volatile boolean _done = false;
  // If true, the participant reset this partition (manager disconnect or new session).
  private volatile boolean _reset = false;
  // If true, a controller transition is moving this partition out of RUNNING, so do not retry a failed write.
  private volatile boolean _retryAborted = false;
  private TaskStateModel _stateModel;


  public TaskRunner(Task task, String taskName, String taskPartition, String instance,
      HelixManager manager, String sessionId, TaskStateModel stateModel) {
    this(task, taskName, taskPartition, instance, manager, sessionId, stateModel,
        DEFAULT_FINAL_STATE_RETRY_TIMEOUT_MS, DEFAULT_FINAL_STATE_RETRY_INITIAL_INTERVAL_MS,
        DEFAULT_FINAL_STATE_RETRY_MAX_INTERVAL_MS);
  }

  TaskRunner(Task task, String taskName, String taskPartition, String instance,
      HelixManager manager, String sessionId, TaskStateModel stateModel,
      long finalStateRetryTimeoutMs, long finalStateRetryInitialIntervalMs,
      long finalStateRetryMaxIntervalMs) {
    _task = task;
    _taskName = taskName;
    _taskPartition = taskPartition;
    _instance = instance;
    _manager = manager;
    _sessionId = sessionId;
    _stateModel = stateModel;
    _finalStateRetryTimeoutMs = finalStateRetryTimeoutMs;
    _finalStateRetryInitialIntervalMs = finalStateRetryInitialIntervalMs;
    _finalStateRetryMaxIntervalMs = finalStateRetryMaxIntervalMs;
  }

  @Override
  public void run() {
    try {
      signalStarted();
      try {
        _result = _task.run();
      } catch (ThreadDeath death) {
        throw death;
      } catch (Throwable t) {
        LOG.error("Problem running the task, report task as FAILED.", t);
        _result = new TaskResult(Status.FAILED, "Exception happened in running task: " + t.getMessage());
      }

      switch (_result.getStatus()) {
      case COMPLETED:
        updateCurrentState(TaskPartitionState.COMPLETED);
        break;
      case CANCELED:
        if (_timeout) {
          updateCurrentState(TaskPartitionState.TIMED_OUT);
        }
        // Else the state transition to CANCELED was initiated by the controller.
        break;
      case ERROR:
        updateCurrentState(TaskPartitionState.TASK_ERROR);
        break;
      case FAILED:
        updateCurrentState(TaskPartitionState.TASK_ERROR);
        break;
      case FATAL_FAILED:
        updateCurrentState(TaskPartitionState.TASK_ABORTED);
        break;
      default:
        throw new AssertionError("Unknown task result type: " + _result.getStatus().name());
      }
    } catch (Exception e) {
      LOG.error("Problem running the task, report task as FAILED.", e);
      _result =
          new TaskResult(Status.FAILED, "Exception happened in running task: " + e.getMessage());
      updateCurrentState(TaskPartitionState.TASK_ERROR);
    } finally {
      synchronized (_doneSync) {
        _done = true;
        _doneSync.notifyAll();
      }
    }
  }

  /**
   * Signals the task to cancel itself.
   */
  public void timeout() {
    if (!_done) {
      _timeout = true;
      cancel();
    }
  }

  /**
   * Signals the task to cancel itself.
   */
  public void cancel() {
    // Once the task has returned, only its final state write is left, which cancel must not stop.
    if (!_done && _result == null) {
      _task.cancel();
    }
  }

  /**
   * Called by controller-driven transitions leaving RUNNING (STOPPED, DROPPED, INIT, TASK_ABORTED).
   * Cancels the task if still running and wakes any pending final-state retry so waitTillDone()
   * does not block the state-transition thread.
   */
  void cancelForTransition() {
    synchronized (_resetSync) {
      _retryAborted = true;
      _resetSync.notifyAll();
    }
    cancel();
  }

  /**
   * Called when the participant resets this partition. Cancels the task and wakes any pending
   * final-state retry so it stops immediately, since Helix no longer expects this session's state.
   */
  void reset() {
    synchronized (_resetSync) {
      _reset = true;
      _resetSync.notifyAll();
    }
    cancel();
  }

  /**
   * Waits until the task has started.
   */
  public void waitTillStarted() {
    synchronized (_startedSync) {
      while (!_started) {
        try {
          _startedSync.wait();
        } catch (InterruptedException e) {
          throw new HelixException(
              String.format("Interrupted while waiting for task %s to start.", _taskPartition), e);
        }
      }
    }
  }

  /**
   * Waits until the task has finished, either normally or due to an
   * error/cancellation..
   */
  public TaskResult waitTillDone() {
    synchronized (_doneSync) {
      while (!_done) {
        try {
          _doneSync.wait();
        } catch (InterruptedException e) {
          throw new HelixException(
              String.format("Interrupted while waiting for task %s to complete.", _taskPartition),
              e);
        }
      }
    }
    return _result;
  }

  /**
   * Signals any threads waiting for this task to start.
   */
  private void signalStarted() {
    synchronized (_startedSync) {
      _started = true;
      _startedSync.notifyAll();
    }
  }

  /**
   * Requests the controller for a state transition. The final state is the only signal the
   * controller gets that the task ended, and nothing resends it, so transient ZK failures are
   * retried with backoff until the write lands. Retrying stops when the partition is reset, the
   * manager is closed, the session changes, the instance is no longer registered, the thread is
   * interrupted, or the retry deadline passes.
   * @param state The state transition that is being requested.
   */
  private void updateCurrentState(TaskPartitionState state) {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(_finalStateRetryTimeoutMs);
    long backoffMs = _finalStateRetryInitialIntervalMs;
    int writeFalseAttempts = 0;
    for (int attempt = 1; ; attempt++) {
      if (shouldStopRetrying(state)) {
        return;
      }
      String failureReason = null;
      Throwable failureCause = null;
      try {
        HelixDataAccessor accessor = _manager.getHelixDataAccessor();
        if (hasSessionChanged()) {
          LOG.warn("Session {} ended, not writing state {} for task partition {}.", _sessionId,
              state, _taskPartition);
          return;
        }
        synchronized (_stateModel) {
          if (shouldStopRetrying(state)) {
            return;
          }
          if (hasLiveSessionChanged()) {
            LOG.warn("Session {} ended, not writing state {} for task partition {}.", _sessionId,
                state, _taskPartition);
            return;
          }
          WriteOutcome outcome =
              setZKCurrentState(accessor, _instance, _sessionId, _taskName, _taskPartition, state);
          if (outcome == WriteOutcome.WRITTEN) {
            _stateModel.updateState(state.name());
            return;
          }
          if (outcome == WriteOutcome.SKIPPED_UNREGISTERED) {
            return;
          }
          writeFalseAttempts++;
          if (writeFalseAttempts >= MAX_WRITE_FALSE_ATTEMPTS) {
            LOG.error(
                "Giving up writing state {} for instance {}, session id {}, task partition {} "
                    + "after {} consecutive failed ZK updates; current state remains RUNNING.",
                state, _instance, _sessionId, _taskPartition, writeFalseAttempts);
            return;
          }
          failureReason = "ZK current state update returned false";
        }
      } catch (ZkInterruptedException e) {
        LOG.warn("Interrupted while writing state {} for task partition {}.", state,
            _taskPartition);
        return;
      } catch (Exception e) {
        writeFalseAttempts = 0;
        failureReason = e.getMessage();
        failureCause = e;
      }

      if (shouldStopRetrying(state) || _retryAborted) {
        if (_retryAborted) {
          LOG.warn("Controller transition superseded state {} for task partition {}, stopping retry.",
              state, _taskPartition);
        }
        return;
      }
      long remainingNanos = deadline - System.nanoTime();
      if (remainingNanos <= 0) {
        LOG.error(
            "Giving up writing state {} for instance {}, session id {}, task partition {} after "
                + "{} attempts; current state remains RUNNING.",
            state, _instance, _sessionId, _taskPartition, attempt, failureCause);
        return;
      }
      long sleepMs = Math.min(backoffMs, Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos)));
      LOG.warn(
          "Failed to write state {} for task partition {} (attempt {}), retrying in {} ms: {}",
          state, _taskPartition, attempt, sleepMs, failureReason);
      if (!waitForRetry(sleepMs)) {
        if (_reset) {
          LOG.warn("Task partition {} was reset, not writing state {}.", _taskPartition, state);
        } else if (_retryAborted) {
          LOG.warn("Controller transition superseded state {} for task partition {}, stopping retry.",
              state, _taskPartition);
        } else {
          LOG.warn("Interrupted while retrying state {} for task partition {}.", state,
              _taskPartition);
        }
        return;
      }
      backoffMs = Math.min(backoffMs * 2, _finalStateRetryMaxIntervalMs);
    }
  }

  private boolean shouldStopRetrying(TaskPartitionState state) {
    if (_reset) {
      LOG.warn("Task partition {} was reset, not writing state {}.", _taskPartition, state);
      return true;
    }
    if (isManagerClosed()) {
      LOG.warn("HelixManager is closed, not writing state {} for task partition {}.", state,
          _taskPartition);
      return true;
    }
    return false;
  }

  private boolean isManagerClosed() {
    return _manager instanceof ZKHelixManager && ((ZKHelixManager) _manager).isClosed();
  }

  private boolean hasLiveSessionChanged() {
    if (_sessionId == null || !(_manager instanceof ZKHelixManager)) {
      return false;
    }
    String liveSessionId = ((ZKHelixManager) _manager).getLiveSessionId();
    return liveSessionId != null && !_sessionId.equals(liveSessionId);
  }

  private boolean hasSessionChanged() {
    if (_sessionId == null) {
      return false;
    }
    if (hasLiveSessionChanged()) {
      return true;
    }
    return !_sessionId.equals(_manager.getSessionId());
  }

  private boolean waitForRetry(long waitMs) {
    if (Thread.currentThread().isInterrupted()) {
      return false;
    }
    if (waitMs <= 0) {
      return !_reset && !_retryAborted;
    }
    synchronized (_resetSync) {
      if (_reset || _retryAborted) {
        return false;
      }
      try {
        _resetSync.wait(waitMs);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
      return !_reset && !_retryAborted;
    }
  }

  /**
   * Request a state change for a specific task.
   *
   * @param accessor  connected Helix data accessor
   * @param instance  the instance serving the task
   * @param sessionId the current session of the instance
   * @param resource  the job name
   * @param partition the task partition name
   * @param state     the requested state
   * @return outcome of the ZK persistence attempt
   */
  private WriteOutcome setZKCurrentState(HelixDataAccessor accessor, String instance,
      String sessionId, String resource, String partition, TaskPartitionState state) {
    LOG.debug(
        String.format("Updating current state %s for partition %s.", state, partition));
    // Re-validate immediately before the actual ZK write: the instance may have been cleanly
    // dropped (InstanceConfig + /INSTANCES/{instance} removed, e.g. during a hardware swap)
    // while this task was still running and ignoring cancellation. The underlying ZK accessor
    // recursively recreates any missing parent znodes as a side effect of a write, so writing
    // here after a drop would silently resurrect the dropped instance's ZK subtree as an
    // orphan TaskCurrentState/CurrentState node. This check is not atomic with the write below,
    // so it narrows (does not eliminate) that race window -- see
    // InstanceValidationUtil#isInstanceRegistered for the full rationale.
    if (!InstanceValidationUtil.isInstanceRegistered(accessor, instance)) {
      LOG.warn(String.format(
          "Instance %s is no longer a registered cluster member (InstanceConfig not found). "
              + "Skipping current state ZK update to %s for partition %s to avoid "
              + "resurrecting a dropped instance's ZK node.", instance, state, partition));
      return WriteOutcome.SKIPPED_UNREGISTERED;
    }

    PropertyKey.Builder keyBuilder = accessor.keyBuilder();
    PropertyKey key =
        Boolean.getBoolean(SystemPropertyKeys.TASK_CURRENT_STATE_PATH_DISABLED) ? keyBuilder
            .currentState(instance, sessionId, resource)
            : keyBuilder.taskCurrentState(instance, sessionId, resource);

    String prevState = _stateModel.getCurrentState();
    CurrentState currentStateDelta = new CurrentState(resource);
    currentStateDelta.setSessionId(sessionId);
    currentStateDelta.setStateModelDefRef(TaskConstants.STATE_MODEL_NAME);
    currentStateDelta.setState(partition, state.name());
    currentStateDelta.setInfo(partition, _result.getInfo());
    currentStateDelta.setPreviousState(partition, prevState);

    return accessor.updateProperty(key, currentStateDelta) ? WriteOutcome.WRITTEN
        : WriteOutcome.FAILED;
  }
}
