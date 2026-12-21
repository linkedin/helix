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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.apache.helix.AccessOption;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixProperty;
import org.apache.helix.MockAccessor;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.PropertyKey.Builder;
import org.apache.helix.manager.zk.ZKHelixManager;
import org.apache.helix.mock.MockManager;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.Message;
import org.apache.helix.store.zk.ZkHelixPropertyStore;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.helix.zookeeper.zkclient.exception.ZkInterruptedException;
import org.apache.helix.zookeeper.zkclient.exception.ZkTimeoutException;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Regression coverage for the instance-registration guard in
 * {@link TaskRunner#setZKCurrentState}. A bulk/long-running task (e.g. DataExpiry,
 * sync-colo, MV recovery) can still be executing -- and therefore still issuing periodic or
 * completion current-state writes -- after its instance has already been cleanly dropped from
 * the cluster (InstanceConfig + /INSTANCES/{instance} removed). Without the guard, that write
 * would silently resurrect the dropped instance's ZK node as an orphan TaskCurrentState.
 */
public class TestTaskRunner {

  private static final String RESOURCE_NAME = "TestJob";
  private static final String PARTITION_NAME = "TestJob_0";

  private TaskRunner createTaskRunner(MockManager manager, TaskResult taskResult) {
    ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
    TaskStateModel stateModel = new TaskStateModel(manager, new HashMap<String, TaskFactory>(),
        executorService, executorService);
    Task task = new Task() {
      @Override
      public TaskResult run() {
        return taskResult;
      }

      @Override
      public void cancel() {
      }
    };
    TaskRunner taskRunner =
        new TaskRunner(task, RESOURCE_NAME, PARTITION_NAME, manager.getInstanceName(), manager,
            manager.getSessionId(), stateModel);
    executorService.shutdown();
    return taskRunner;
  }

  @Test
  public void testWritesCurrentStateWhenInstanceStillRegistered() {
    MockManager manager = new MockManager("testCluster");
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));

    TaskRunner taskRunner =
        createTaskRunner(manager, new TaskResult(TaskResult.Status.COMPLETED, "done"));
    taskRunner.run();

    CurrentState currentState = accessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
            RESOURCE_NAME));
    Assert.assertNotNull(currentState,
        "Expected TaskRunner to persist current state to ZK when the instance is still a "
            + "registered cluster member.");
    Assert.assertEquals(currentState.getState(PARTITION_NAME),
        TaskPartitionState.COMPLETED.name());
  }

  @Test
  public void testSkipsCurrentStateWriteWhenInstanceDropped() {
    MockManager manager = new MockManager("testCluster");
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    // No InstanceConfig is provisioned: simulates a clean ACM drop (InstanceConfig +
    // /INSTANCES/{instance} removed) racing with the task's periodic/completion checkpoint
    // write while the task thread is still alive and running.

    TaskRunner taskRunner =
        createTaskRunner(manager, new TaskResult(TaskResult.Status.COMPLETED, "done"));
    taskRunner.run();

    CurrentState currentState = accessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
            RESOURCE_NAME));
    Assert.assertNull(currentState,
        "TaskRunner must not write (and thereby resurrect) current state ZK nodes for an "
            + "instance that is no longer a registered cluster member.");
  }

  private static class FlakyManager extends MockManager {
    final AtomicInteger _failuresLeft = new AtomicInteger();
    volatile String _liveSessionId;
    volatile Supplier<RuntimeException> _customExceptionSupplier;
    volatile CountDownLatch _onFailure;
    volatile HelixDataAccessor _overrideAccessor;
    volatile ZkHelixPropertyStore<ZNRecord> _propertyStore;

    FlakyManager() {
      super("testCluster");
      _liveSessionId = super.getSessionId();
    }

    @Override
    public HelixDataAccessor getHelixDataAccessor() {
      Supplier<RuntimeException> supplier = _customExceptionSupplier;
      if (supplier != null) {
        throw supplier.get();
      }
      if (_failuresLeft.getAndDecrement() > 0) {
        CountDownLatch latch = _onFailure;
        if (latch != null) {
          latch.countDown();
        }
        throw new HelixException("HelixManager is not connected within retry timeout");
      }
      return _overrideAccessor != null ? _overrideAccessor : super.getHelixDataAccessor();
    }

    @Override
    public String getSessionId() {
      return _liveSessionId;
    }

    @Override
    public ZkHelixPropertyStore<ZNRecord> getHelixPropertyStore() {
      return _propertyStore;
    }
  }

  private TaskRunner createFastRetryTaskRunner(FlakyManager manager, Task task,
      TaskStateModel stateModel, long timeoutMs) {
    return new TaskRunner(task, RESOURCE_NAME, PARTITION_NAME, manager.getInstanceName(), manager,
        manager.getSessionId(), stateModel, timeoutMs, 10L, 40L);
  }

  private TaskStateModel createStateModel(MockManager manager) {
    ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
    TaskStateModel stateModel = new TaskStateModel(manager, new HashMap<String, TaskFactory>(),
        executorService, executorService);
    stateModel.updateState(TaskPartitionState.RUNNING.name());
    executorService.shutdown();
    return stateModel;
  }

  private Task constantTask(TaskResult result) {
    return new Task() {
      @Override
      public TaskResult run() {
        return result;
      }

      @Override
      public void cancel() {
      }
    };
  }

  @Test
  public void testRetriesFinalStateUntilZkIsBack() {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    TaskStateModel stateModel = createStateModel(manager);

    TaskRunner taskRunner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel, 5_000L);
    manager._failuresLeft.set(2);
    taskRunner.run();

    CurrentState currentState = accessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
            RESOURCE_NAME));
    Assert.assertNotNull(currentState, "The final state must be written once ZK is back.");
    Assert.assertEquals(currentState.getState(PARTITION_NAME),
        TaskPartitionState.COMPLETED.name());
    Assert.assertEquals(stateModel.getCurrentState(), TaskPartitionState.COMPLETED.name());
  }

  @Test
  public void testRetriesFinalStateWhenZkWriteFails() {
    FlakyManager manager = new FlakyManager();
    AtomicInteger writeAttempts = new AtomicInteger();
    HelixDataAccessor flakyAccessor = new MockAccessor("testCluster") {
      @Override
      public <T extends HelixProperty> boolean updateProperty(PropertyKey key, T value) {
        int attempt = writeAttempts.incrementAndGet();
        if (attempt == 1) {
          return false;
        }
        if (attempt == 2) {
          throw new ZkTimeoutException("Simulated ZK write timeout");
        }
        return super.updateProperty(key, value);
      }
    };
    manager._overrideAccessor = flakyAccessor;
    Builder keyBuilder = flakyAccessor.keyBuilder();
    flakyAccessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    TaskStateModel stateModel = createStateModel(manager);

    TaskRunner taskRunner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel, 5_000L);
    taskRunner.run();

    Assert.assertEquals(writeAttempts.get(), 3);
    CurrentState currentState = flakyAccessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
            RESOURCE_NAME));
    Assert.assertNotNull(currentState, "The final state must land after transient write failures.");
    Assert.assertEquals(currentState.getState(PARTITION_NAME),
        TaskPartitionState.COMPLETED.name());
    Assert.assertEquals(stateModel.getCurrentState(), TaskPartitionState.COMPLETED.name());
  }

  @Test
  public void testStopsRetryingFinalStateWhenSessionChanges() {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    String oldSessionId = manager.getSessionId();

    // Case 1: session already changed before attempt 1 (e.g. FROZEN mode or pre-reset race).
    TaskStateModel stateModel1 = createStateModel(manager);
    TaskRunner attempt1Runner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel1, 5_000L);
    manager._liveSessionId = "newSession";
    attempt1Runner.run();

    Assert.assertNull(accessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), oldSessionId, RESOURCE_NAME)),
        "No state may be written under the ended session on attempt 1.");
    Assert.assertEquals(stateModel1.getCurrentState(), TaskPartitionState.RUNNING.name());

    // Case 2: session changes after an initial disconnect failure.
    manager._liveSessionId = oldSessionId;
    TaskStateModel stateModel2 = createStateModel(manager);
    TaskRunner retryRunner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel2, 5_000L);
    manager._failuresLeft.set(1);
    manager._liveSessionId = "newSession";
    retryRunner.run();

    Assert.assertNull(accessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), oldSessionId, RESOURCE_NAME)),
        "No state may be written under the ended session after reconnect.");
    Assert.assertEquals(stateModel2.getCurrentState(), TaskPartitionState.RUNNING.name());
  }

  @Test
  public void testStopsWhenZkHelixManagerClosedOrLiveSessionChanges() {
    MockAccessor accessor = new MockAccessor("testCluster");
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig("inst_0"), new InstanceConfig("inst_0"));

    // Case 1: ZKHelixManager is closed without TaskStateModel.reset() firing.
    ZKHelixManager closedManager = Mockito.mock(ZKHelixManager.class);
    Mockito.when(closedManager.isClosed()).thenReturn(true);
    Mockito.when(closedManager.getHelixDataAccessor())
        .thenThrow(new HelixException("Call HelixManager#connect()"));
    TaskStateModel closedStateModel = createStateModel(new MockManager("testCluster"));
    TaskRunner closedRunner = new TaskRunner(
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), RESOURCE_NAME,
        PARTITION_NAME, "inst_0", closedManager, "session1", closedStateModel);
    long start = System.nanoTime();
    closedRunner.run();
    Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 5_000L,
        "A closed ZKHelixManager must stop retrying immediately.");
    Mockito.verify(closedManager, Mockito.never()).getHelixDataAccessor();

    // Case 2: ZkClient reconnected with session2 while ZKHelixManager.getSessionId() is still
    // stale session1 (before handleNewSession dequeues).
    ZKHelixManager staleSessionManager = Mockito.mock(ZKHelixManager.class);
    Mockito.when(staleSessionManager.isClosed()).thenReturn(false);
    Mockito.when(staleSessionManager.getHelixDataAccessor()).thenReturn(accessor);
    Mockito.when(staleSessionManager.getSessionId()).thenReturn("session1");
    Mockito.when(staleSessionManager.getLiveSessionId()).thenReturn("session2");
    TaskStateModel staleStateModel = createStateModel(new MockManager("testCluster"));
    TaskRunner staleRunner = new TaskRunner(
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), RESOURCE_NAME,
        PARTITION_NAME, "inst_0", staleSessionManager, "session1", staleStateModel);
    staleRunner.run();

    Assert.assertNull(
        accessor.getProperty(keyBuilder.taskCurrentState("inst_0", "session1", RESOURCE_NAME)),
        "Must not write under expired session1 once the live ZK session is session2.");
    Assert.assertEquals(staleStateModel.getCurrentState(), TaskPartitionState.RUNNING.name());
  }

  @Test
  public void testStopsRetryingFinalStateOnStateModelReset() throws Exception {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));

    JobConfig.Builder jobCfgBuilder = new JobConfig.Builder().setWorkflow("wf").setCommand("cmd")
        .setTargetResource("targetDb").setTimeoutPerTask(60_000L);
    accessor.setProperty(keyBuilder.resourceConfig(RESOURCE_NAME),
        new HelixProperty(jobCfgBuilder.build().getRecord()));

    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> propertyStore = Mockito.mock(ZkHelixPropertyStore.class);
    Mockito.when(propertyStore.get(Mockito.anyString(), Mockito.isNull(),
        Mockito.eq(AccessOption.PERSISTENT)))
        .thenReturn(new JobContext(new ZNRecord(RESOURCE_NAME)).getRecord());
    manager._propertyStore = propertyStore;

    CountDownLatch retryEntered = new CountDownLatch(1);
    CountDownLatch taskCanFinish = new CountDownLatch(1);
    Map<String, TaskFactory> registry = new HashMap<>();
    registry.put("cmd", ctx -> new Task() {
      @Override
      public TaskResult run() {
        try {
          taskCanFinish.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return new TaskResult(TaskResult.Status.COMPLETED, "done");
      }

      @Override
      public void cancel() {
      }
    });

    ScheduledExecutorService taskExecutor = Executors.newSingleThreadScheduledExecutor();
    ScheduledExecutorService timerExecutor = Executors.newSingleThreadScheduledExecutor();
    try {
      TaskStateModel stateModel =
          new TaskStateModel(manager, registry, taskExecutor, timerExecutor);
      Message msg = new Message(Message.MessageType.STATE_TRANSITION, "msg1");
      msg.setResourceName(RESOURCE_NAME);
      msg.setPartitionName(PARTITION_NAME);
      msg.setTgtName(manager.getInstanceName());
      msg.setTgtSessionId(manager.getSessionId());

      stateModel.onBecomeRunningFromInit(msg, new NotificationContext(manager));

      // Now simulate ZK going down while the task finishes, then reset() mid-retry.
      manager._onFailure = retryEntered;
      manager._failuresLeft.set(Integer.MAX_VALUE);
      taskCanFinish.countDown();
      Assert.assertTrue(retryEntered.await(5, TimeUnit.SECONDS),
          "TaskRunner should have entered its final-state retry loop.");

      long resetStart = System.nanoTime();
      stateModel.reset();
      taskExecutor.shutdown();
      Assert.assertTrue(taskExecutor.awaitTermination(5, TimeUnit.SECONDS),
          "TaskStateModel.reset() must wake and stop the retrying TaskRunner immediately.");
      Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - resetStart) < 5_000L);
      Assert.assertNull(accessor.getProperty(
          keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
              RESOURCE_NAME)));
    } finally {
      taskExecutor.shutdownNow();
      timerExecutor.shutdownNow();
    }
  }

  @Test
  public void testZkInterruptedExceptionDoesNotReportTaskError() {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    TaskStateModel stateModel = createStateModel(manager);

    TaskRunner taskRunner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel, 5_000L);
    // Construct ZkInterruptedException inside getHelixDataAccessor() so the interrupt flag is
    // initially false on this thread and only set when the lookup throws.
    manager._customExceptionSupplier =
        () -> new ZkInterruptedException(new InterruptedException("shutdown"));
    try {
      Assert.assertFalse(Thread.currentThread().isInterrupted());
      taskRunner.run();
      Assert.assertTrue(Thread.currentThread().isInterrupted(),
          "Interrupt flag must remain set after ZkInterruptedException.");
      Assert.assertEquals(taskRunner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED,
          "ZkInterruptedException must not overwrite a COMPLETED result with FAILED.");
      Assert.assertNull(accessor.getProperty(
          keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
              RESOURCE_NAME)),
          "Interrupted write must not fall through and write TASK_ERROR.");
    } finally {
      Thread.interrupted();
    }
  }

  @Test
  public void testStopsRetryingAfterPermanentWriteFailure() {
    FlakyManager manager = new FlakyManager();
    AtomicInteger writeAttempts = new AtomicInteger();
    HelixDataAccessor failingAccessor = new MockAccessor("testCluster") {
      @Override
      public <T extends HelixProperty> boolean updateProperty(PropertyKey key, T value) {
        writeAttempts.incrementAndGet();
        return false;
      }
    };
    manager._overrideAccessor = failingAccessor;
    Builder keyBuilder = failingAccessor.keyBuilder();
    failingAccessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    TaskStateModel stateModel = createStateModel(manager);

    TaskRunner taskRunner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel, 60_000L);
    long start = System.nanoTime();
    taskRunner.run();

    Assert.assertEquals(writeAttempts.get(), TaskRunner.MAX_WRITE_FALSE_ATTEMPTS,
        "Permanent updateProperty=false failures must be capped instead of retrying until deadline.");
    Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 5_000L);
    Assert.assertEquals(stateModel.getCurrentState(), TaskPartitionState.RUNNING.name());
  }

  @Test
  public void testControllerTransitionAbortsPendingRetry() throws Exception {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));

    JobConfig.Builder jobCfgBuilder = new JobConfig.Builder().setWorkflow("wf").setCommand("cmd")
        .setTargetResource("targetDb").setTimeoutPerTask(60_000L);
    accessor.setProperty(keyBuilder.resourceConfig(RESOURCE_NAME),
        new HelixProperty(jobCfgBuilder.build().getRecord()));

    @SuppressWarnings("unchecked")
    ZkHelixPropertyStore<ZNRecord> propertyStore = Mockito.mock(ZkHelixPropertyStore.class);
    Mockito.when(propertyStore.get(Mockito.anyString(), Mockito.isNull(),
        Mockito.eq(AccessOption.PERSISTENT)))
        .thenReturn(new JobContext(new ZNRecord(RESOURCE_NAME)).getRecord());
    manager._propertyStore = propertyStore;

    CountDownLatch retryEntered = new CountDownLatch(1);
    CountDownLatch taskCanFinish = new CountDownLatch(1);
    Map<String, TaskFactory> registry = new HashMap<>();
    registry.put("cmd", ctx -> new Task() {
      @Override
      public TaskResult run() {
        try {
          taskCanFinish.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return new TaskResult(TaskResult.Status.COMPLETED, "done");
      }

      @Override
      public void cancel() {
      }
    });

    ScheduledExecutorService taskExecutor = Executors.newSingleThreadScheduledExecutor();
    ScheduledExecutorService timerExecutor = Executors.newSingleThreadScheduledExecutor();
    try {
      TaskStateModel stateModel =
          new TaskStateModel(manager, registry, taskExecutor, timerExecutor);
      Message msg = new Message(Message.MessageType.STATE_TRANSITION, "msg1");
      msg.setResourceName(RESOURCE_NAME);
      msg.setPartitionName(PARTITION_NAME);
      msg.setTgtName(manager.getInstanceName());
      msg.setTgtSessionId(manager.getSessionId());

      stateModel.onBecomeRunningFromInit(msg, new NotificationContext(manager));

      manager._onFailure = retryEntered;
      manager._failuresLeft.set(Integer.MAX_VALUE);
      taskCanFinish.countDown();
      Assert.assertTrue(retryEntered.await(5, TimeUnit.SECONDS));

      long stopStart = System.nanoTime();
      String info = stateModel.onBecomeStoppedFromRunning(msg, new NotificationContext(manager));
      Assert.assertEquals(info, "done");
      Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStart) < 5_000L,
          "Controller STOPPED transition must wake a pending retry and not block in waitTillDone().");
    } finally {
      taskExecutor.shutdownNow();
      timerExecutor.shutdownNow();
    }
  }

  @Test
  public void testGivesUpWhenRetryDeadlineExpires() {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    TaskStateModel stateModel = createStateModel(manager);

    TaskRunner taskRunner = createFastRetryTaskRunner(manager,
        constantTask(new TaskResult(TaskResult.Status.COMPLETED, "done")), stateModel, 60L);
    manager._failuresLeft.set(Integer.MAX_VALUE);
    long start = System.nanoTime();
    taskRunner.run();

    Assert.assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start) < 5_000L);
    Assert.assertNull(accessor.getProperty(
        keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
            RESOURCE_NAME)));
    Assert.assertEquals(stateModel.getCurrentState(), TaskPartitionState.RUNNING.name());
  }

  @Test
  public void testCancelDoesNotInvokeTaskCancelAfterTaskReturns() throws Exception {
    FlakyManager manager = new FlakyManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    Builder keyBuilder = accessor.keyBuilder();
    accessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));
    TaskStateModel stateModel = createStateModel(manager);

    AtomicBoolean cancelCalled = new AtomicBoolean(false);
    CountDownLatch retryEntered = new CountDownLatch(1);
    Task task = new Task() {
      @Override
      public TaskResult run() {
        return new TaskResult(TaskResult.Status.COMPLETED, "done");
      }

      @Override
      public void cancel() {
        cancelCalled.set(true);
      }
    };

    TaskRunner taskRunner = createFastRetryTaskRunner(manager, task, stateModel, 5_000L);
    manager._onFailure = retryEntered;
    manager._failuresLeft.set(Integer.MAX_VALUE);

    Thread runnerThread = new Thread(taskRunner);
    runnerThread.start();
    try {
      Assert.assertTrue(retryEntered.await(5, TimeUnit.SECONDS));
      taskRunner.cancel();
      Assert.assertFalse(cancelCalled.get(),
          "Task.cancel() must not be invoked once Task.run() has already returned.");
      manager._failuresLeft.set(0);
      runnerThread.join(5_000L);
      Assert.assertFalse(runnerThread.isAlive());
      CurrentState currentState = accessor.getProperty(
          keyBuilder.taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
              RESOURCE_NAME));
      Assert.assertNotNull(currentState);
      Assert.assertEquals(currentState.getState(PARTITION_NAME),
          TaskPartitionState.COMPLETED.name());
    } finally {
      taskRunner.reset();
      runnerThread.join(5_000L);
    }
  }
}
