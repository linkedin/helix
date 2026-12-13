package org.apache.helix.messaging.handling;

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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;

import com.google.common.collect.ImmutableList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.helix.HelixConstants;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixDefinedState;
import org.apache.helix.HelixException;
import org.apache.helix.HelixManager;
import org.apache.helix.HelixProperty;
import org.apache.helix.InstanceType;
import org.apache.helix.MockAccessor;
import org.apache.helix.NotificationContext;
import org.apache.helix.PropertyKey;
import org.apache.helix.TestHelper;
import org.apache.helix.examples.OnlineOfflineStateModelFactory;
import org.apache.helix.manager.zk.ZKHelixManager;
import org.apache.helix.messaging.AsyncCallback;
import org.apache.helix.mock.MockClusterMessagingService;
import org.apache.helix.mock.MockManager;
import org.apache.helix.mock.statemodel.MockMasterSlaveStateModel;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.Message;
import org.apache.helix.model.Message.MessageState;
import org.apache.helix.model.Message.MessageType;
import org.apache.helix.monitoring.mbeans.ParticipantMessageMonitor.ProcessedMessageState;
import org.apache.helix.monitoring.mbeans.ParticipantStatusMonitor;
import org.apache.helix.participant.HelixStateMachineEngine;
import org.apache.helix.participant.StateMachineEngine;
import org.apache.helix.participant.statemachine.StateModel;
import org.apache.helix.participant.statemachine.StateModelFactory;
import org.apache.helix.task.TaskConstants;
import org.apache.helix.zookeeper.zkclient.exception.ZkTimeoutException;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.AssertJUnit;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.mockito.Mockito.*;


public class TestHelixTaskExecutor {
  @BeforeClass
  public void beforeClass() {
    System.out.println("START " + TestHelper.getTestClassName());
  }

  @AfterClass
  public void afterClass() {
    System.out.println("End " + TestHelper.getTestClassName());
  }

  public static class MockClusterManager extends MockManager {
    @Override
    public String getSessionId() {
      return "123";
    }
  }

  class TestMessageHandlerFactory implements MultiTypeMessageHandlerFactory {
    final int _messageDelay;
    int _handlersCreated = 0;
    ConcurrentHashMap<String, String> _processedMsgIds = new ConcurrentHashMap<>();
    ConcurrentSkipListSet<String> _completedMsgIds = new ConcurrentSkipListSet<>();

    TestMessageHandlerFactory(int messageDelay) {
      _messageDelay = messageDelay;
    }

    TestMessageHandlerFactory() {
      _messageDelay = 100;
    }

    class TestMessageHandler extends MessageHandler {
      public TestMessageHandler(Message message, NotificationContext context) {
        super(message, context);
      }

      @Override
      public HelixTaskResult handleMessage() throws InterruptedException {
        HelixTaskResult result = new HelixTaskResult();
        _processedMsgIds.put(_message.getMsgId(), _message.getMsgId());
        Thread.sleep(_messageDelay);
        result.setSuccess(true);
        _completedMsgIds.add(_message.getMsgId());
        return result;
      }

      @Override
      public void onError(Exception e, ErrorCode code, ErrorType type) {

      }
    }

    @Override
    public MessageHandler createHandler(Message message, NotificationContext context) {
      if (message.getMsgSubType() != null && message.getMsgSubType().equals("EXCEPTION")) {
        throw new HelixException("Test Message handler exception, can ignore");
      }
      _handlersCreated++;
      return new TestMessageHandler(message, context);
    }

    @Override
    public List<String> getMessageTypes() {
      return Collections.singletonList("TestingMessageHandler");
    }

    @Override
    public void reset() {

    }
  }

  class TestMessageHandlerFactory2 extends TestMessageHandlerFactory {
    @Override
    public List<String> getMessageTypes() {
      return ImmutableList.of("TestingMessageHandler2");
    }
  }

  private class TestMessageHandlerFactory3 extends TestMessageHandlerFactory {
    private boolean _resetDone = false;

    @Override
    public List<String> getMessageTypes() {
      return ImmutableList.of("msgType1", "msgType2", "msgType3");
    }

    @Override
    public void reset() {
      Assert.assertFalse(_resetDone, "reset() should only be triggered once in TestMessageHandlerFactory3");
      _resetDone = true;
    }
  }

  class CancellableHandlerFactory implements MultiTypeMessageHandlerFactory {

    int _handlersCreated = 0;
    ConcurrentHashMap<String, String> _processedMsgIds = new ConcurrentHashMap<String, String>();
    ConcurrentHashMap<String, String> _processingMsgIds = new ConcurrentHashMap<String, String>();
    ConcurrentHashMap<String, String> _timedOutMsgIds = new ConcurrentHashMap<String, String>();

    class CancellableHandler extends MessageHandler {
      public CancellableHandler(Message message, NotificationContext context) {
        super(message, context);
      }

      public boolean _interrupted = false;

      @Override
      public HelixTaskResult handleMessage() throws InterruptedException {
        HelixTaskResult result = new HelixTaskResult();
        int sleepTimes = 15;
        if (_message.getRecord().getSimpleFields().containsKey("Cancelcount")) {
          sleepTimes = 10;
        }
        _processingMsgIds.put(_message.getMsgId(), _message.getMsgId());
        try {
          for (int i = 0; i < sleepTimes; i++) {
            Thread.sleep(100);
          }
        } catch (InterruptedException e) {
          _interrupted = true;
          _timedOutMsgIds.put(_message.getMsgId(), "");
          result.setInterrupted(true);
          if (!_message.getRecord().getSimpleFields().containsKey("Cancelcount")) {
            _message.getRecord().setSimpleField("Cancelcount", "1");
          } else {
            int c = Integer.parseInt(_message.getRecord().getSimpleField("Cancelcount"));
            _message.getRecord().setSimpleField("Cancelcount", "" + (c + 1));
          }
          throw e;
        }
        _processedMsgIds.put(_message.getMsgId(), _message.getMsgId());
        result.setSuccess(true);
        return result;
      }

      @Override
      public void onError(Exception e, ErrorCode code, ErrorType type) {
        _message.getRecord().setSimpleField("exception", e.getMessage());
      }
    }

    @Override
    public MessageHandler createHandler(Message message, NotificationContext context) {
      _handlersCreated++;
      return new CancellableHandler(message, context);
    }

    @Override public List<String> getMessageTypes() {
      return ImmutableList.of("Cancellable");
    }

    @Override
    public void reset() {
      _handlersCreated = 0;
      _processedMsgIds.clear();
      _processingMsgIds.clear();
      _timedOutMsgIds.clear();
    }
  }

  private static class ControlledHandlerFactory implements MultiTypeMessageHandlerFactory {
    final ConcurrentHashMap<String, ControlledHandler> _handlers = new ConcurrentHashMap<>();
    final AtomicInteger _handlersCreated = new AtomicInteger();
    final Set<String> _processedMsgIds = ConcurrentHashMap.newKeySet();
    final Set<String> _timedOutMsgIds = ConcurrentHashMap.newKeySet();

    class ControlledHandler extends MessageHandler {
      final LinkedBlockingQueue<MessageTask> _scheduledTasks = new LinkedBlockingQueue<>();
      final Semaphore _started = new Semaphore(0);
      final CountDownLatch _complete = new CountDownLatch(1);
      final AtomicInteger _attemptCount = new AtomicInteger();
      final AtomicInteger _cancelCount = new AtomicInteger();
      final ConcurrentLinkedQueue<ErrorCode> _errors = new ConcurrentLinkedQueue<>();

      ControlledHandler(Message message, NotificationContext context) {
        super(message, context);
      }

      @Override
      public HelixTaskResult handleMessage() throws InterruptedException {
        _attemptCount.incrementAndGet();
        _started.release();
        try {
          _complete.await();
        } catch (InterruptedException e) {
          _cancelCount.incrementAndGet();
          _timedOutMsgIds.add(_message.getMsgId());
          throw e;
        }
        _processedMsgIds.add(_message.getMsgId());
        HelixTaskResult result = new HelixTaskResult();
        result.setSuccess(true);
        return result;
      }

      MessageTask awaitTask() throws InterruptedException {
        MessageTask task =
            _scheduledTasks.poll(TestHelper.WAIT_DURATION, TimeUnit.MILLISECONDS);
        Assert.assertNotNull(task, "Task was not scheduled for " + _message.getMsgId());
        Assert.assertTrue(_started.tryAcquire(TestHelper.WAIT_DURATION, TimeUnit.MILLISECONDS),
            "Handler did not start for " + _message.getMsgId());
        return task;
      }

      @Override
      public void onError(Exception e, ErrorCode code, ErrorType type) {
        // A timed-out attempt's onError can overlap the next attempt on the same handler.
        _errors.add(code);
      }
    }

    @Override
    public MessageHandler createHandler(Message message, NotificationContext context) {
      ControlledHandler handler = new ControlledHandler(message, context);
      _handlersCreated.incrementAndGet();
      _handlers.put(message.getMsgId(), handler);
      return handler;
    }

    @Override
    public List<String> getMessageTypes() {
      return Collections.singletonList("ControlledCancellable");
    }

    @Override
    public void reset() {
      _handlers.clear();
      _handlersCreated.set(0);
      _processedMsgIds.clear();
      _timedOutMsgIds.clear();
    }
  }

  class TestStateTransitionHandlerFactory implements MultiTypeMessageHandlerFactory {
    ConcurrentHashMap<String, String> _processedMsgIds = new ConcurrentHashMap<String, String>();
    private final String _msgType;
    private final long _delay;
    public TestStateTransitionHandlerFactory(String msgType) {
      this(msgType, -1);
    }

    public TestStateTransitionHandlerFactory(String msgType, long delay) {
      _msgType = msgType;
      _delay = delay;
    }

    class TestStateTransitionMessageHandler extends HelixStateTransitionHandler {

      public TestStateTransitionMessageHandler(Message message, NotificationContext context,
          CurrentState currentStateDelta) {
        super(new StateModelFactory<StateModel>() {
          // Empty no-op state model factory is good enough for the test.
        }, new StateModel() {
          // Empty no-op state model is good enough for the test.
        }, message, context, currentStateDelta);
      }

      @Override
      public HelixTaskResult handleMessage() {
        HelixTaskResult result = new HelixTaskResult();
        _processedMsgIds.put(_message.getMsgId(), _message.getMsgId());
        if (_delay > 0) {
          System.out.println("Sleeping..." + _delay);
          try {
            Thread.sleep(_delay);
          } catch (Exception e) {
            assert (false);
          }
        }
        result.setSuccess(true);
        return result;
      }

      @Override
      public StaleMessageValidateResult staleMessageValidator() {
        return super.staleMessageValidator();
      }
    }

    @Override
    public MessageHandler createHandler(Message message, NotificationContext context) {
      CurrentState currentStateDelta = new CurrentState(message.getResourceName());
      currentStateDelta.setSessionId(message.getTgtSessionId());
      currentStateDelta.setStateModelDefRef(message.getStateModelDef());
      currentStateDelta.setStateModelFactoryName(message.getStateModelFactoryName());
      currentStateDelta.setBucketSize(message.getBucketSize());
      if (!message.getResourceName().equals("testStaledMessageResource")) {
        // set the current state same as from state in the message in test testStaledMessage.
        currentStateDelta.setState(message.getPartitionName(), "SLAVE");
      } else {
        // set the current state same as to state in the message in test testStaledMessage.
        currentStateDelta.setState(message.getPartitionName(), "MASTER");
      }
      return new TestStateTransitionMessageHandler(message, context, currentStateDelta);
    }

    @Override
    public List<String> getMessageTypes() {
      return ImmutableList.of(_msgType);
    }

    @Override
    public void reset() {

    }
  }

  @Test()
  public void testNormalMsgExecution() throws InterruptedException {
    System.out.println("START TestCMTaskExecutor.testNormalMsgExecution()");
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }

    TestMessageHandlerFactory2 factory2 = new TestMessageHandlerFactory2();
    for (String type : factory2.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory2);
    }

    NotificationContext changeContext = new NotificationContext(manager);
    List<Message> msgList = new ArrayList<Message>();

    int nMsgs1 = 5;
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setCorrelationId(UUID.randomUUID().toString());
      msgList.add(msg);
    }

    int nMsgs2 = 6;
    for (int i = 0; i < nMsgs2; i++) {
      Message msg = new Message(factory2.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setCorrelationId(UUID.randomUUID().toString());
      msgList.add(msg);
    }
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("someInstance", msgList, changeContext);

    Thread.sleep(1000);

    AssertJUnit.assertTrue(factory._processedMsgIds.size() == nMsgs1);
    AssertJUnit.assertTrue(factory2._processedMsgIds.size() == nMsgs2);
    AssertJUnit.assertTrue(factory._handlersCreated == nMsgs1);
    AssertJUnit.assertTrue(factory2._handlersCreated == nMsgs2);

    for (Message record : msgList) {
      AssertJUnit.assertTrue(factory._processedMsgIds.containsKey(record.getId())
          || factory2._processedMsgIds.containsKey(record.getId()));
      AssertJUnit.assertFalse(factory._processedMsgIds.containsKey(record.getId())
          && factory2._processedMsgIds.containsKey(record.getId()));

    }
    System.out.println("END TestCMTaskExecutor.testNormalMsgExecution()");
  }

  @Test()
  public void testDuplicatedMessage() throws InterruptedException {
    System.out.println("START TestHelixTaskExecutor.testDuplicatedMessage()");
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name(), 1000);
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);
    List<Message> msgList = new ArrayList<Message>();

    int nMsgs = 3;
    String instanceName = manager.getInstanceName();
    for (int i = 0; i < nMsgs; i++) {
      Message msg =
          new Message(Message.MessageType.STATE_TRANSITION.name(), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setCreateTimeStamp((long) i);
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setPartitionName("Partition");
      msg.setResourceName("Resource");
      msg.setStateModelDef("DummyMasterSlave");
      msg.setFromState("SLAVE");
      msg.setToState("MASTER");
      dataAccessor.setProperty(msg.getKey(keyBuilder, instanceName), msg);
      msgList.add(msg);
    }

    AssertJUnit
        .assertEquals(dataAccessor.getChildValues(keyBuilder.messages(instanceName), true).size(),
            nMsgs);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(instanceName, msgList, changeContext);

    Thread.sleep(200);

    // only 1 message is left over - state transition takes 1sec
    Assert.assertEquals(dataAccessor.getChildValues(keyBuilder.messages(instanceName), true).size(),
        1);

    // While a state transition message is going on, another state transition message for same
    // resource / partition comes in, it should be discarded by message handler

    // Mock accessor is modifying message state in memory so we set it back to NEW
    msgList.get(2).setMsgState(MessageState.NEW);
    dataAccessor.setProperty(msgList.get(2).getKey(keyBuilder, instanceName), msgList.get(2));
    executor.onMessage(instanceName, Arrays.asList(msgList.get(2)), changeContext);
    Thread.sleep(200);
    Assert.assertEquals(dataAccessor.getChildValues(keyBuilder.messages(instanceName), true).size(),
        1);

    Thread.sleep(1000);
    Assert.assertEquals(dataAccessor.getChildValues(keyBuilder.messages(instanceName), true).size(),
        0);
    System.out.println("END TestHelixTaskExecutor.testDuplicatedMessage()");
  }

  @Test()
  public void testStaledMessage() throws InterruptedException {
    System.out.println("START TestHelixTaskExecutor.testStaledMessage()");
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name(), 1000);
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);
    List<Message> msgList = new ArrayList<Message>();

    int nMsgs = 1;
    String instanceName = manager.getInstanceName();
    for (int i = 0; i < nMsgs; i++) {
      Message msg =
          new Message(Message.MessageType.STATE_TRANSITION.name(), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setCreateTimeStamp((long) i);
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setPartitionName("Partition");
      msg.setResourceName("testStaledMessageResource");
      msg.setStateModelDef("DummyMasterSlave");
      msg.setFromState("SLAVE");
      msg.setToState("MASTER");
      dataAccessor.setProperty(msg.getKey(keyBuilder, instanceName), msg);
      msgList.add(msg);
    }

    Assert.assertEquals(dataAccessor.getChildValues(keyBuilder.messages(instanceName), true).size(),
        nMsgs);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(instanceName, msgList, changeContext);

    Thread.sleep(200);

    // The message should be ignored since toState is the same as current state.
    Assert.assertEquals(dataAccessor.getChildValues(keyBuilder.messages(instanceName), true).size(),
        0);

    System.out.println("END TestHelixTaskExecutor.testStaledMessage()");
  }

  @Test()
  public void testUnknownTypeMsgExecution() throws InterruptedException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }

    TestMessageHandlerFactory2 factory2 = new TestMessageHandlerFactory2();

    NotificationContext changeContext = new NotificationContext(manager);
    List<Message> msgList = new ArrayList<Message>();

    int nMsgs1 = 5;
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgList.add(msg);
    }

    int nMsgs2 = 4;
    for (int i = 0; i < nMsgs2; i++) {
      Message msg = new Message(factory2.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgList.add(msg);
    }
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("someInstance", msgList, changeContext);

    Thread.sleep(1000);

    AssertJUnit.assertTrue(factory._processedMsgIds.size() == nMsgs1);
    AssertJUnit.assertTrue(factory2._processedMsgIds.size() == 0);
    AssertJUnit.assertTrue(factory._handlersCreated == nMsgs1);
    AssertJUnit.assertTrue(factory2._handlersCreated == 0);

    for (Message message : msgList) {
      if (factory.getMessageTypes().contains(message.getMsgType())) {
        AssertJUnit.assertTrue(factory._processedMsgIds.containsKey(message.getId()));
      }
    }
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test()
  public void testMsgSessionId() throws InterruptedException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }

    TestMessageHandlerFactory2 factory2 = new TestMessageHandlerFactory2();
    for (String type : factory2.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory2);
    }

    NotificationContext changeContext = new NotificationContext(manager);
    List<Message> msgList = new ArrayList<Message>();

    int nMsgs1 = 5;
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msg.setTgtName("");
      msgList.add(msg);
    }

    int nMsgs2 = 4;
    for (int i = 0; i < nMsgs2; i++) {
      Message msg = new Message(factory2.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("some other session id");
      msg.setTgtName("");
      msgList.add(msg);
    }
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("someInstance", msgList, changeContext);

    Thread.sleep(1000);

    AssertJUnit.assertTrue(factory._processedMsgIds.size() == nMsgs1);
    AssertJUnit.assertTrue(factory2._processedMsgIds.size() == 0);
    AssertJUnit.assertTrue(factory._handlersCreated == nMsgs1);
    AssertJUnit.assertTrue(factory2._handlersCreated == 0);

    for (Message message : msgList) {
      if (factory.getMessageTypes().contains(message.getMsgType())) {
        AssertJUnit.assertTrue(factory._processedMsgIds.containsKey(message.getId()));
      }
    }
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test()
  public void testCreateHandlerException() throws Exception {
    System.out.println("START TestCMTaskExecutor.testCreateHandlerException()");
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();
    NotificationContext changeContext = new NotificationContext(manager);
    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();

    // Sending message without registering the factory.
    // The message won't be processed since creating handler returns null.
    int nMsgs1 = 5;
    List<Message> msgList = new ArrayList<>();
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setCorrelationId(UUID.randomUUID().toString());
      dataAccessor.setProperty(keyBuilder.message(manager.getInstanceName(), msg.getMsgId()), msg);
      msgList.add(msg);
    }

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.emptyList(), changeContext);

    for (Message message : msgList) {
      message = dataAccessor
          .getProperty(keyBuilder.message(manager.getInstanceName(), message.getMsgId()));
      Assert.assertNotNull(message);
      Assert.assertEquals(message.getMsgState(), MessageState.NEW);
      Assert.assertEquals(message.getRetryCount(), 0);
    }

    // Test with a factory that throws Exception on certain message. The invalid message will be
    // remain UNPROCESSABLE due to the Exception.
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }

    Message exceptionMsg =
        new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
    exceptionMsg.setTgtSessionId(manager.getSessionId());
    exceptionMsg.setMsgSubType("EXCEPTION");
    exceptionMsg.setTgtName("Localhost_1123");
    exceptionMsg.setSrcName("127.101.1.23_2234");
    exceptionMsg.setCorrelationId(UUID.randomUUID().toString());
    dataAccessor.setProperty(keyBuilder.message(manager.getInstanceName(), exceptionMsg.getMsgId()),
        exceptionMsg);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.emptyList(), changeContext);

    Assert.assertTrue(TestHelper.verify(() -> {
          Message tmpExceptionMsg = dataAccessor
              .getProperty(keyBuilder.message(manager.getInstanceName(), exceptionMsg.getMsgId()));
          if (tmpExceptionMsg == null || !tmpExceptionMsg.getMsgState()
              .equals(MessageState.UNPROCESSABLE) || tmpExceptionMsg.getRetryCount() != -1) {
            return false;
          }
          return true;
        }, TestHelper.WAIT_DURATION),
        "The exception message should be retied once and in UNPROCESSABLE state.");

    Assert.assertTrue(TestHelper.verify(() -> {
      for (Message message : msgList) {
        message = dataAccessor
            .getProperty(keyBuilder.message(manager.getInstanceName(), message.getMsgId()));
        if (message != null) {
          return false;
        }
      }
      return true;
    }, TestHelper.WAIT_DURATION), "The normal messages should be all processed normally.");
    Assert.assertEquals(factory._processedMsgIds.size(), nMsgs1);
    Assert.assertEquals(factory._handlersCreated, nMsgs1);

    System.out.println("END TestCMTaskExecutor.testCreateHandlerException()");
  }

  @DataProvider(name = "replyMessageChangeTypes")
  public static Object[][] replyMessageChangeTypes() {
    // Replies to a participant go to its MESSAGES folder, replies to a controller go to
    // CONTROLLER/MESSAGES.
    return new Object[][] {
        { HelixConstants.ChangeType.MESSAGE },
        { HelixConstants.ChangeType.MESSAGES_CONTROLLER }
    };
  }

  @Test(dataProvider = "replyMessageChangeTypes")
  public void testDiscardReplyMessageWithoutCallback(HelixConstants.ChangeType changeType) {
    System.out.println("START " + TestHelper.getTestMethodName());
    ParticipantStatusMonitor monitor = mock(ParticipantStatusMonitor.class);
    HelixTaskExecutor executor = new HelixTaskExecutor(monitor);
    executor.registerMessageHandlerFactory(MessageType.TASK_REPLY.name(),
        new AsyncCallbackService());
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();

    // No callback is registered for the correlation id, as after a restart of the sender.
    Message reply = createReplyMessage(manager, changeType, UUID.randomUUID().toString());
    PropertyKey replyKey = reply.getKey(accessor.keyBuilder(), manager.getInstanceName());
    accessor.setProperty(replyKey, reply);

    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(changeType);
    executor.onMessage(manager.getInstanceName(), Collections.emptyList(), changeContext);

    Assert.assertNull(accessor.getProperty(replyKey),
        "A reply without a registered callback should be removed, not kept as UNPROCESSABLE.");
    verify(monitor).reportProcessedMessage(argThat(msg -> msg.getId().equals(reply.getId())),
        eq(ProcessedMessageState.DISCARDED));
    executor.shutdown();
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dataProvider = "replyMessageChangeTypes")
  public void testRemoveUnprocessableReplyMessageWithoutCallback(
      HelixConstants.ChangeType changeType) {
    System.out.println("START " + TestHelper.getTestMethodName());
    ParticipantStatusMonitor monitor = mock(ParticipantStatusMonitor.class);
    HelixTaskExecutor executor = new HelixTaskExecutor(monitor);
    executor.registerMessageHandlerFactory(MessageType.TASK_REPLY.name(),
        new AsyncCallbackService());
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();

    // A reply that an earlier version marked UNPROCESSABLE and kept.
    Message reply = createReplyMessage(manager, changeType, UUID.randomUUID().toString());
    reply.setMsgState(MessageState.UNPROCESSABLE);
    PropertyKey replyKey = reply.getKey(accessor.keyBuilder(), manager.getInstanceName());
    accessor.setProperty(replyKey, reply);

    // Other UNPROCESSABLE messages are still kept.
    Message otherMsg = new Message("TestingMessageHandler", UUID.randomUUID().toString());
    otherMsg.setTgtSessionId("*");
    otherMsg.setTgtName(reply.getTgtName());
    otherMsg.setSrcName("127.101.1.23_2234");
    otherMsg.setCorrelationId(UUID.randomUUID().toString());
    otherMsg.setMsgState(MessageState.UNPROCESSABLE);
    PropertyKey otherMsgKey = otherMsg.getKey(accessor.keyBuilder(), manager.getInstanceName());
    accessor.setProperty(otherMsgKey, otherMsg);

    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(changeType);
    executor.onMessage(manager.getInstanceName(), Collections.emptyList(), changeContext);

    Assert.assertNull(accessor.getProperty(replyKey),
        "An UNPROCESSABLE reply without a registered callback should be removed.");
    verify(monitor).reportProcessedMessage(argThat(msg -> msg.getId().equals(reply.getId())),
        eq(ProcessedMessageState.DISCARDED));
    Message keptMsg = accessor.getProperty(otherMsgKey);
    Assert.assertNotNull(keptMsg);
    Assert.assertEquals(keptMsg.getMsgState(), MessageState.UNPROCESSABLE);
    executor.shutdown();
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dataProvider = "replyMessageChangeTypes")
  public void testProcessReplyMessageWithCallback(HelixConstants.ChangeType changeType)
      throws Exception {
    System.out.println("START " + TestHelper.getTestMethodName());
    ParticipantStatusMonitor monitor = mock(ParticipantStatusMonitor.class);
    HelixTaskExecutor executor = new HelixTaskExecutor(monitor);
    AsyncCallbackService callbackService = new AsyncCallbackService();
    executor.registerMessageHandlerFactory(MessageType.TASK_REPLY.name(), callbackService);
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor accessor = manager.getHelixDataAccessor();

    String correlationId = UUID.randomUUID().toString();
    SingleReplyCallback callback = new SingleReplyCallback();
    callbackService.registerAsyncCallback(correlationId, callback);
    Message reply = createReplyMessage(manager, changeType, correlationId);
    PropertyKey replyKey = reply.getKey(accessor.keyBuilder(), manager.getInstanceName());
    accessor.setProperty(replyKey, reply);

    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(changeType);
    executor.onMessage(manager.getInstanceName(), Collections.emptyList(), changeContext);

    Assert.assertTrue(TestHelper.verify(
        () -> callback.isDone() && accessor.getProperty(replyKey) == null,
        TestHelper.WAIT_DURATION), "The reply should be handled by its callback and removed.");
    Assert.assertEquals(callback.getMessageReplied().get(0).getId(), reply.getId());
    verify(monitor, never()).reportProcessedMessage(any(), eq(ProcessedMessageState.DISCARDED));
    executor.shutdown();
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  private static Message createReplyMessage(HelixManager manager,
      HelixConstants.ChangeType changeType, String correlationId) {
    Message request = new Message("TestingMessageHandler", UUID.randomUUID().toString());
    request.setSrcName(manager.getInstanceName());
    request.setSrcInstanceType(
        changeType == HelixConstants.ChangeType.MESSAGES_CONTROLLER ? InstanceType.CONTROLLER
            : InstanceType.PARTICIPANT);
    request.setCorrelationId(correlationId);
    return Message.createReplyMessage(request, "127.101.1.23_2234", new HashMap<>());
  }

  // The request is not sent through a messaging service here, so one reply completes it.
  private static class SingleReplyCallback extends AsyncCallback {
    @Override
    public boolean isDone() {
      return !getMessageReplied().isEmpty();
    }

    @Override
    public void onTimeOut() {
    }

    @Override
    public void onReplyMessage(Message message) {
    }
  }

  @Test()
  public void testTaskCancellation() throws InterruptedException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    CancellableHandlerFactory factory = new CancellableHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }
    NotificationContext changeContext = new NotificationContext(manager);
    List<Message> msgList = new ArrayList<Message>();

    int nMsgs1 = 0;
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgList.add(msg);
    }

    List<Message> msgListToCancel = new ArrayList<Message>();
    int nMsgs2 = 4;
    for (int i = 0; i < nMsgs2; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msgList.add(msg);
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgListToCancel.add(msg);
    }
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("someInstance", msgList, changeContext);
    Thread.sleep(500);
    for (int i = 0; i < nMsgs2; i++) {
      // executor.cancelTask(msgListToCancel.get(i), changeContext);
      HelixTask task = new HelixTask(msgListToCancel.get(i), changeContext, null, null);
      executor.cancelTask(task);
    }
    Thread.sleep(1500);

    AssertJUnit.assertTrue(factory._processedMsgIds.size() == nMsgs1);
    AssertJUnit.assertTrue(factory._handlersCreated == nMsgs1 + nMsgs2);

    AssertJUnit.assertTrue(factory._processingMsgIds.size() == nMsgs1 + nMsgs2);

    for (Message message : msgList) {
      if (factory.getMessageTypes().contains(message.getMsgType())) {
        AssertJUnit.assertTrue(factory._processingMsgIds.containsKey(message.getId()));
      }
    }
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test()
  public void testShutdown() throws InterruptedException {
    System.out.println("START TestCMTaskExecutor.testShutdown()");
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }
    TestMessageHandlerFactory2 factory2 = new TestMessageHandlerFactory2();
    for (String type : factory2.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory2);
    }
    CancellableHandlerFactory factory3 = new CancellableHandlerFactory();
    for (String type : factory3.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory3);
    }

    int nMsg1 = 10, nMsg2 = 10, nMsg3 = 10;
    List<Message> msgList = new ArrayList<Message>();

    for (int i = 0; i < nMsg1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgList.add(msg);
    }

    for (int i = 0; i < nMsg2; i++) {
      Message msg = new Message(factory2.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msgList.add(msg);
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgList.add(msg);
    }

    for (int i = 0; i < nMsg3; i++) {
      Message msg = new Message(factory3.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msgList.add(msg);
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msgList.add(msg);
    }
    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("some", msgList, changeContext);
    Thread.sleep(500);
    for (ExecutorService svc : executor._executorMap.values()) {
      Assert.assertFalse(svc.isShutdown());
    }
    Assert.assertTrue(factory._processedMsgIds.size() > 0);
    executor.shutdown();
    for (ExecutorService svc : executor._executorMap.values()) {
      Assert.assertTrue(svc.isShutdown());
    }
    System.out.println("END TestCMTaskExecutor.testShutdown()");
  }

  @Test(dependsOnMethods = "testShutdown")
  public void testHandlerResetTimeout() throws Exception {
    System.out.println("START TestCMTaskExecutor.testHandlerResetTimeout()");
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    int messageDelay = 2 * 1000; // 2 seconds
    TestMessageHandlerFactory factory = new TestMessageHandlerFactory(messageDelay);

    // Execute a message with short reset timeout
    int shortTimeout = 100; // 100 ms
    executor.registerMessageHandlerFactory(factory, HelixTaskExecutor.DEFAULT_PARALLEL_TASKS, shortTimeout);

    final Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
    msg.setTgtSessionId("*");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");

    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("some", Arrays.asList(msg), changeContext);
    Assert.assertTrue(
        TestHelper.verify(() -> factory._processedMsgIds.containsKey(msg.getMsgId()), TestHelper.WAIT_DURATION));
    executor.shutdown();
    for (ExecutorService svc : executor._executorMap.values()) {
      Assert.assertTrue(svc.isShutdown());
    }
    Assert.assertEquals(factory._completedMsgIds.size(), 0);

    // Execute a message with proper reset timeout, so it will wait enough time until the message is processed.
    executor = new HelixTaskExecutor();
    int longTimeout = messageDelay * 2; // 4 seconds
    executor.registerMessageHandlerFactory(factory, HelixTaskExecutor.DEFAULT_PARALLEL_TASKS, longTimeout);

    final Message msg2 = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
    msg2.setTgtSessionId("*");
    msg2.setTgtName("Localhost_1123");
    msg2.setSrcName("127.101.1.23_2234");
    executor.onMessage("some", Arrays.asList(msg2), changeContext);

    Assert.assertTrue(
        TestHelper.verify(() -> factory._processedMsgIds.containsKey(msg2.getMsgId()), TestHelper.WAIT_DURATION));
    executor.shutdown();
    for (ExecutorService svc : executor._executorMap.values()) {
      Assert.assertTrue(svc.isShutdown());
    }
    Assert.assertEquals(factory._completedMsgIds.size(), 1);
    Assert.assertTrue(factory._completedMsgIds.contains(msg2.getMsgId()));

    System.out.println("END TestCMTaskExecutor.testHandlerResetTimeout()");
  }

  @Test
  public void testMsgHandlerRegistryAndShutdown() {
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    TestMessageHandlerFactory3 factoryMulti = new TestMessageHandlerFactory3();
    executor.registerMessageHandlerFactory(factory, HelixTaskExecutor.DEFAULT_PARALLEL_TASKS, 200);
    executor.registerMessageHandlerFactory(factoryMulti, HelixTaskExecutor.DEFAULT_PARALLEL_TASKS, 200);

    final Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
    msg.setTgtSessionId("*");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");

    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("some", Collections.singletonList(msg), changeContext);
    Assert.assertEquals(executor._hdlrFtyRegistry.size(), 4);
    // Ensure TestMessageHandlerFactory3 instance is reset and reset exactly once
    executor.shutdown();
    Assert.assertTrue(factoryMulti._resetDone, "TestMessageHandlerFactory3 should be reset");
  }

  @Test
  public void testResetWhileTasksFinish() {
    HelixTaskExecutor executor = new HelixTaskExecutor();
    try {
      NotificationContext context = new NotificationContext(new MockClusterManager());
      context.setChangeType(HelixConstants.ChangeType.MESSAGE);
      executor.onMessage("someInstance", Collections.emptyList(), context);

      Message message = new Message("Test", "task");
      MessageTask task = mock(MessageTask.class);
      AtomicInteger descriptions = new AtomicInteger();
      when(task.getMessage()).thenAnswer(invocation -> {
        descriptions.incrementAndGet();
        // Complete tasks after reset's iterator has selected an entry to report.
        executor._taskMap.clear();
        return message;
      });
      executor._taskMap.put("task-1", new MessageTaskInfo(task, null, null));
      executor._taskMap.put("task-2", new MessageTaskInfo(task, null, null));

      executor.reset();

      Assert.assertTrue(descriptions.get() > 0, "Reset must inspect the pending tasks");
      Assert.assertTrue(executor._taskMap.isEmpty());
    } finally {
      executor._taskMap.clear();
      executor.shutdown();
    }
  }

  @Test()
  public void testNoRetry() throws InterruptedException {
    verifyTimeoutRetries(0);
  }

  @Test()
  public void testRetryOnce() throws InterruptedException {
    verifyTimeoutRetries(1);
  }

  private void verifyTimeoutRetries(int retryCount) throws InterruptedException {
    ControlledHandlerFactory factory = new ControlledHandlerFactory();
    HelixTaskExecutor executor = new HelixTaskExecutor() {
      @Override
      public boolean scheduleTask(MessageTask task) {
        boolean scheduled = super.scheduleTask(task);
        if (scheduled) {
          // Handler entry alone does not guarantee scheduleTask has populated _taskMap.
          factory._handlers.get(task.getTaskId())._scheduledTasks.add(task);
        }
        return scheduled;
      }
    };
    try {
      // MockBaseDataAccessor uses an unsynchronized HashMap for concurrent status/cleanup writes.
      HelixManager manager = spy(new MockClusterManager());
      HelixDataAccessor accessor = mock(HelixDataAccessor.class);
      PropertyKey.Builder keyBuilder = new PropertyKey.Builder(manager.getClusterName());
      when(manager.getHelixDataAccessor()).thenReturn(accessor);
      when(accessor.keyBuilder()).thenReturn(keyBuilder);
      when(accessor.getChildNames(any(PropertyKey.class))).thenReturn(Collections.emptyList());
      when(accessor.updateChildren(anyList(), anyList(), anyInt()))
          .thenReturn(new boolean[] {true, true, true, true});
      when(accessor.removeProperty(any(PropertyKey.class))).thenReturn(true);

      String messageType = factory.getMessageTypes().get(0);
      executor.registerMessageHandlerFactory(messageType, factory, 4);
      NotificationContext changeContext = new NotificationContext(manager);
      changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
      List<Message> messages = new ArrayList<>();
      for (int i = 0; i < 4; i++) {
        Message message = new Message(messageType, UUID.randomUUID().toString());
        // Retry startup can overlap the preceding task's final status logging.
        message.getRecord().setSimpleFields(
            new ConcurrentHashMap<>(message.getRecord().getSimpleFields()));
        message.setTgtSessionId("*");
        message.setTgtName("Localhost_1123");
        message.setSrcName("127.101.1.23_2234");
        message.setRetryCount(retryCount);
        // Invoke the real timeout callback ourselves, without a competing wall-clock timer.
        message.setExecutionTimeout(0);
        messages.add(message);
      }
      executor.onMessage("someInstance", messages, changeContext);
      Assert.assertEquals(factory._handlers.size(), messages.size());

      List<MessageTask> initialTasks = new ArrayList<>();
      for (Message message : messages) {
        initialTasks.add(factory._handlers.get(message.getMsgId()).awaitTask());
      }
      for (int i = 0; i < 2; i++) {
        ControlledHandlerFactory.ControlledHandler handler =
            factory._handlers.get(messages.get(i).getMsgId());
        new MessageTimeoutTask(executor, initialTasks.get(i)).run();
        if (retryCount > 0) {
          MessageTask retry = handler.awaitTask();
          Assert.assertNotSame(retry, initialTasks.get(i), "Retry must create a new task");
          Assert.assertEquals(retry.getMessage().getRetryCount(), 0);
          if (i == 0) {
            new MessageTimeoutTask(executor, retry).run();
          } else {
            handler._complete.countDown();
          }
        }
      }
      for (int i = 2; i < messages.size(); i++) {
        factory._handlers.get(messages.get(i).getMsgId())._complete.countDown();
      }

      // A cancelled Future is done before HelixTask finishes cleanup and onError.
      ExecutorService pool = executor._executorMap.get(messageType);
      pool.shutdown();
      Assert.assertTrue(pool.awaitTermination(TestHelper.WAIT_DURATION, TimeUnit.MILLISECONDS),
          "Message tasks did not finish");

      Assert.assertEquals(factory._handlersCreated.get(), messages.size());
      Assert.assertEquals(factory._processedMsgIds.size(), 2 + retryCount);
      Assert.assertEquals(factory._timedOutMsgIds.size(), 2);
      for (int i = 0; i < messages.size(); i++) {
        String messageId = messages.get(i).getMsgId();
        ControlledHandlerFactory.ControlledHandler handler = factory._handlers.get(messageId);
        int cancellations = i == 0 ? 1 + retryCount : i == 1 ? 1 : 0;
        Assert.assertEquals(handler._cancelCount.get(), cancellations, messageId);
        Assert.assertEquals(handler._attemptCount.get(), i < 2 ? 1 + retryCount : 1, messageId);
        Assert.assertEquals(new ArrayList<>(handler._errors),
            Collections.nCopies(cancellations, MessageHandler.ErrorCode.TIMEOUT), messageId);
        Assert.assertEquals(factory._timedOutMsgIds.contains(messageId), i < 2, messageId);
        Assert.assertEquals(factory._processedMsgIds.contains(messageId),
            i >= 2 || (i == 1 && retryCount > 0), messageId);
        Assert.assertTrue(handler._scheduledTasks.isEmpty(), "Unexpected retry for " + messageId);
      }
      Assert.assertTrue(executor._taskMap.isEmpty(), "All tasks must be cleaned up");
      Assert.assertTrue(executor._messageTaskMap.isEmpty(), "All message tasks must be cleaned up");
      Assert.assertTrue(executor._knownMessageIds.isEmpty(), "All messages must be cleaned up");
    } finally {
      factory._handlers.values().forEach(handler -> handler._complete.countDown());
      executor.shutdown();
    }
  }

  @Test
  public void testStateTransitionCancellationMsg() throws InterruptedException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    TestStateTransitionHandlerFactory stateTransitionFactory = new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name());
    TestStateTransitionHandlerFactory cancelFactory = new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION_CANCELLATION
        .name());
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(), stateTransitionFactory);
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION_CANCELLATION.name(), cancelFactory);


    NotificationContext changeContext = new NotificationContext(manager);

    List<Message> msgList = new ArrayList<Message>();
    Message msg1 = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
    msg1.setTgtSessionId("*");
    msg1.setPartitionName("P1");
    msg1.setResourceName("R1");
    msg1.setTgtName("Localhost_1123");
    msg1.setSrcName("127.101.1.23_2234");
    msg1.setFromState("SLAVE");
    msg1.setToState("MASTER");
    msgList.add(msg1);

    Message msg2 = new Message(Message.MessageType.STATE_TRANSITION_CANCELLATION, UUID.randomUUID().toString());
    msg2.setTgtSessionId("*");
    msg2.setPartitionName("P1");
    msg2.setResourceName("R1");
    msg2.setTgtName("Localhost_1123");
    msg2.setSrcName("127.101.1.23_2234");
    msg2.setFromState("SLAVE");
    msg2.setToState("MASTER");
    msgList.add(msg2);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("someInstance", msgList, changeContext);

    Thread.sleep(3000);
    AssertJUnit.assertEquals(cancelFactory._processedMsgIds.size(), 0);
    AssertJUnit.assertEquals(stateTransitionFactory._processedMsgIds.size(), 0);
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test
  public void testMessageReadOptimization() throws InterruptedException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();

    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }

    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = accessor.keyBuilder();

    List<String> messageIds = new ArrayList<>();
    int nMsgs1 = 5;
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setCorrelationId(UUID.randomUUID().toString());
      accessor.setProperty(keyBuilder.message("someInstance", msg.getId()), msg);
      messageIds.add(msg.getId());
    }

    NotificationContext changeContext = new NotificationContext(manager);
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);

    // Simulate read message already, then processing message. Should read and handle no message.
    executor._knownMessageIds.addAll(messageIds);
    executor.onMessage("someInstance", Collections.EMPTY_LIST, changeContext);
    Thread.sleep(3000);
    AssertJUnit.assertEquals(0, factory._processedMsgIds.size());
    executor._knownMessageIds.clear();

    // Processing message normally
    executor.onMessage("someInstance", Collections.EMPTY_LIST, changeContext);
    Thread.sleep(3000);
    AssertJUnit.assertEquals(nMsgs1, factory._processedMsgIds.size());
    // After all messages are processed, _knownMessageIds should be empty.
    Assert.assertTrue(executor._knownMessageIds.isEmpty());
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test
  public void testNoWriteReadStateForRemovedMessage()
      throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();

    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }

    HelixDataAccessor accessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = accessor.keyBuilder();
    String instanceName = "someInstance";

    List<String> messageIds = new ArrayList<>();
    List<Message> messages = new ArrayList<>();
    int nMsgs1 = 5;
    for (int i = 0; i < nMsgs1; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId(manager.getSessionId());
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setCorrelationId(UUID.randomUUID().toString());
      accessor.setProperty(keyBuilder.message(instanceName, msg.getId()), msg);

      messageIds.add(msg.getId());
      // Set for testing the update operation later
      msg.setMsgState(MessageState.READ);
      messages.add(msg);
    }

    Method updateMessageState = HelixTaskExecutor.class
        .getDeclaredMethod("updateMessageState", Collection.class, HelixDataAccessor.class,
            String.class);
    updateMessageState.setAccessible(true);

    updateMessageState.invoke(executor, messages, accessor, instanceName);
    Assert.assertEquals(accessor.getChildNames(keyBuilder.messages(instanceName)).size(), nMsgs1);

    accessor.removeProperty(keyBuilder.message(instanceName, messageIds.get(0)));
    System.out.println(accessor.getChildNames(keyBuilder.messages(instanceName)).size());

    for (Message message : messages) {
      // Mock a change to ensure there will be some delta on the message node after update
      message.setCorrelationId(UUID.randomUUID().toString());
    }
    updateMessageState.invoke(executor, messages, accessor, instanceName);
    Assert
        .assertEquals(accessor.getChildNames(keyBuilder.messages(instanceName)).size(), nMsgs1 - 1);
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dependsOnMethods = "testStateTransitionCancellationMsg")
  public void testStateTransitionMsgScheduleFailure() {
    System.out.println("START " + TestHelper.getTestMethodName());

    // Create a mock executor that fails the task scheduling.
    HelixTaskExecutor executor = new HelixTaskExecutor() {
      @Override
      public boolean scheduleTask(MessageTask task) {
        return false;
      }
    };
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name());
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);

    // Register this instance as a live cluster member: HelixStateTransitionHandler#onError()
    // guards its ERROR current-state write against dropped/never-registered instances, so this
    // test's instance needs an InstanceConfig, matching what a real participant would always
    // have in place by the time it can receive and fail a STATE_TRANSITION message.
    dataAccessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));

    Message msg = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
    msg.setTgtSessionId(manager.getSessionId());
    msg.setPartitionName("P1");
    msg.setResourceName("R1");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");
    msg.setFromState("SLAVE");
    msg.setToState("MASTER");
    dataAccessor.setProperty(keyBuilder.message(manager.getInstanceName(), msg.getMsgId()), msg);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.emptyList(), changeContext);

    Assert.assertEquals(stateTransitionFactory._processedMsgIds.size(), 0);
    // Message should have been removed
    Assert.assertNull(
        dataAccessor.getProperty(keyBuilder.message(manager.getInstanceName(), msg.getMsgId())));
    // Current state would be ERROR due to the failure of task scheduling.
    CurrentState currentState = dataAccessor.getProperty(keyBuilder
        .currentState(manager.getInstanceName(), manager.getSessionId(), msg.getResourceName()));
    Assert.assertNotNull(currentState);
    Assert.assertEquals(currentState.getState(msg.getPartitionName()),
        HelixDefinedState.ERROR.toString());
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dependsOnMethods = "testStateTransitionMsgScheduleFailure")
  public void testCurStateMetaCreationSkippedWhenInstanceDropped() {
    System.out.println("START " + TestHelper.getTestMethodName());

    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name());
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);

    // Deliberately do NOT register an InstanceConfig for this instance: this simulates the
    // instance having been cleanly dropped (e.g. by ACM) after the message was assigned but
    // before HelixTaskExecutor#onMessage() reaches the cur-state metadata creation step
    // (accessor.createChildren(createCurStateKeys, metaCurStates)).
    Message msg = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
    msg.setTgtSessionId(manager.getSessionId());
    msg.setPartitionName("P1");
    msg.setResourceName("testCurStateMetaCreationSkippedWhenInstanceDropped");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");
    // Matches TestStateTransitionHandlerFactory's hardcoded currentStateDelta state ("SLAVE"
    // for any resource other than "testStaledMessageResource"), so the message passes
    // staleMessageValidator() and is actually scheduled instead of being discarded as stale.
    msg.setFromState("SLAVE");
    msg.setToState("MASTER");
    msg.setStateModelDef("DummyMasterSlave");

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.singletonList(msg), changeContext);

    // The cur-state metadata znode must not have been created: creating it would have
    // recursively recreated the dropped instance's /INSTANCES/{instance} subtree as an orphan.
    CurrentState currentState = dataAccessor.getProperty(keyBuilder
        .currentState(manager.getInstanceName(), manager.getSessionId(), msg.getResourceName()));
    Assert.assertNull(currentState);
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dependsOnMethods = "testCurStateMetaCreationSkippedWhenInstanceDropped")
  public void testTaskCurStateMetaCreationSkippedWhenInstanceDropped() {
    System.out.println("START " + TestHelper.getTestMethodName());

    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name());
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);

    // Same scenario as testCurStateMetaCreationSkippedWhenInstanceDropped, but for the Task
    // current-state path (TASKCURRENTSTATES) -- the second cur-state metadata path that shares
    // the same unguarded accessor.createChildren() call.
    Message msg = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
    msg.setTgtSessionId(manager.getSessionId());
    msg.setPartitionName("P1");
    msg.setResourceName("testTaskCurStateMetaCreationSkippedWhenInstanceDropped");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");
    msg.setFromState("SLAVE");
    msg.setToState("MASTER");
    msg.setStateModelDef(TaskConstants.STATE_MODEL_NAME);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.singletonList(msg), changeContext);

    CurrentState taskCurrentState = dataAccessor.getProperty(keyBuilder
        .taskCurrentState(manager.getInstanceName(), manager.getSessionId(),
            msg.getResourceName()));
    Assert.assertNull(taskCurrentState);
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dependsOnMethods = "testTaskCurStateMetaCreationSkippedWhenInstanceDropped")
  public void testCurStateMetaCreatedWhenInstanceRegistered() {
    System.out.println("START " + TestHelper.getTestMethodName());

    HelixTaskExecutor executor = new HelixTaskExecutor();
    HelixManager manager = new MockClusterManager();
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name());
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);

    // Sanity-check the inverse: a still-registered instance must not have its cur-state
    // metadata creation blocked by the new guard.
    dataAccessor.setProperty(keyBuilder.instanceConfig(manager.getInstanceName()),
        new InstanceConfig(manager.getInstanceName()));

    Message msg = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
    msg.setTgtSessionId(manager.getSessionId());
    msg.setPartitionName("P1");
    msg.setResourceName("testCurStateMetaCreatedWhenInstanceRegistered");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");
    msg.setFromState("SLAVE");
    msg.setToState("MASTER");
    msg.setStateModelDef("DummyMasterSlave");

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.singletonList(msg), changeContext);

    CurrentState currentState = dataAccessor.getProperty(keyBuilder
        .currentState(manager.getInstanceName(), manager.getSessionId(), msg.getResourceName()));
    Assert.assertNotNull(currentState);
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dependsOnMethods = "testCurStateMetaCreatedWhenInstanceRegistered")
  public void testCurStateMetaCreationFailureDoesNotAbortMessageProcessing() throws Exception {
    System.out.println("START " + TestHelper.getTestMethodName());

    HelixTaskExecutor executor = new HelixTaskExecutor();
    // Simulate a failed registration-check read (e.g. a ZK read timeout), which is not caught
    // inside InstanceValidationUtil#isInstanceRegistered(). This must be handled the same way a
    // createChildren() failure always was: logged and swallowed, not propagated out of
    // onMessage() and aborting message-state updates / task scheduling for the rest of the batch.
    HelixManager manager = new MockClusterManager() {
      private final HelixDataAccessor _throwingAccessor = new MockAccessor() {
        @Override
        public HelixProperty.Stat getPropertyStat(PropertyKey key) {
          throw new ZkTimeoutException("Simulated ZK read timeout");
        }
      };

      @Override
      public HelixDataAccessor getHelixDataAccessor() {
        return _throwingAccessor;
      }
    };
    HelixDataAccessor dataAccessor = manager.getHelixDataAccessor();
    PropertyKey.Builder keyBuilder = dataAccessor.keyBuilder();

    TestStateTransitionHandlerFactory stateTransitionFactory =
        new TestStateTransitionHandlerFactory(Message.MessageType.STATE_TRANSITION.name());
    executor.registerMessageHandlerFactory(Message.MessageType.STATE_TRANSITION.name(),
        stateTransitionFactory);

    NotificationContext changeContext = new NotificationContext(manager);

    Message msg = new Message(Message.MessageType.STATE_TRANSITION, UUID.randomUUID().toString());
    msg.setTgtSessionId(manager.getSessionId());
    msg.setPartitionName("P1");
    msg.setResourceName("testCurStateMetaCreationFailureDoesNotAbortMessageProcessing");
    msg.setTgtName("Localhost_1123");
    msg.setSrcName("127.101.1.23_2234");
    msg.setFromState("SLAVE");
    msg.setToState("MASTER");
    msg.setStateModelDef("DummyMasterSlave");
    dataAccessor.setProperty(msg.getKey(keyBuilder, manager.getInstanceName()), msg);

    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage(manager.getInstanceName(), Collections.singletonList(msg), changeContext);

    // Despite the registration check throwing, the message must still have been scheduled and
    // processed: the failure is scoped to the (skipped) metadata creation only. onMessage()
    // schedules the handler asynchronously, so poll instead of using a fixed sleep (a loaded
    // worker could otherwise take longer than a short fixed wait).
    Assert.assertTrue(
        TestHelper.verify(() -> stateTransitionFactory._processedMsgIds.containsKey(msg.getMsgId()),
            TestHelper.WAIT_DURATION));
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test
  public void testUpdateAndFindMessageThreadpool() throws Exception {
    // Using ThreadPoolExecutor interface because it allows counting task number
    ThreadPoolExecutor executor0 =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<Runnable>());
    ThreadPoolExecutor executor1 =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<Runnable>());
    ThreadPoolExecutor executor2 =
        new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<Runnable>());

    class MockStateModelFactory_ResourceName
        extends StateModelFactory<OnlineOfflineStateModelFactory.OnlineOfflineStateModel> {
      @Override
      public ExecutorService getExecutorService(String resourceName) {
        return executor0;
      }
    }

    class MockStateModelFactory_STType
        extends StateModelFactory<OnlineOfflineStateModelFactory.OnlineOfflineStateModel> {
      @Override
      public ExecutorService getExecutorService(String resourceName, String fromState, String toState) {
        return executor1;
      }
    }

    class MockStateModelFactory_MsgInfo
        extends StateModelFactory<OnlineOfflineStateModelFactory.OnlineOfflineStateModel> {
      @Override
      public CustomizedExecutorService getExecutorService(Message.MessageInfo msgInfo) {
        return new CustomizedExecutorService(Message.MessageInfo.MessageIdentifierBase.PER_REBALANCE_TYPE, executor2);
      }
    }

    System.out.println("START " + TestHelper.getTestMethodName());
    String sessionId = UUID.randomUUID().toString();
    String resourceName = "testDB";
    String msgId = "testMsgId";
    String fromState = "Offline";
    String toState = "Online";
    String stateModelDef = "OnlineOffline";
    HelixManager manager = mock(ZKHelixManager.class);
    StateMachineEngine engine = mock(HelixStateMachineEngine.class);
    when(manager.getStateMachineEngine()).thenReturn(engine);
    when(manager.getInstanceType()).thenReturn(InstanceType.PARTICIPANT);
    when(manager.getHelixDataAccessor()).thenReturn(new MockAccessor());
    when(manager.getSessionId()).thenReturn(sessionId);
    when(manager.getInstanceName()).thenReturn("TestInstance");
    when(manager.getMessagingService()).thenReturn(new MockClusterMessagingService());
    when(manager.getClusterName()).thenReturn(TestHelper.getTestMethodName());
    StateModel stateModel = new MockMasterSlaveStateModel();
    NotificationContext context = new NotificationContext(manager);
    Message message = new Message(Message.MessageType.STATE_TRANSITION, msgId);
    message.setFromState(fromState);
    message.setToState(toState);
    message.setResourceName(resourceName);
    message.setSTRebalanceType(Message.STRebalanceType.LOAD_REBALANCE);
    message.setStateModelDef(stateModelDef);
    message.setPartitionName("TestPartition");
    message.setTgtName("TgtInstance");
    message.setStateModelFactoryName("DEFAULT");
    message.setTgtSessionId(sessionId);

    // State transition type based
    HelixTaskExecutor executor =
        new HelixTaskExecutor();
    StateModelFactory<? extends StateModel> factory = new MockStateModelFactory_STType();
    Mockito.doReturn(factory)
        .when(engine)
        .getStateModelFactory(stateModelDef, HelixConstants.DEFAULT_STATE_MODEL_FACTORY);
    HelixStateTransitionHandler handler = new HelixStateTransitionHandler(factory, stateModel, message, context, new CurrentState(resourceName));
    HelixTask task = new HelixTask(message, context, handler, executor);
    executor.scheduleTask(task);
    Assert.assertTrue(TestHelper.verify(() -> {
      return executor1.getTaskCount() == 1;
    }, TestHelper.WAIT_DURATION));
    System.out.println(TestHelper.getTestMethodName() + ": State transition based test passed.");

    // Resource name based
    executor = new HelixTaskExecutor(); // Re-initialize it because if the message exists in _taskMap, it won't be assigned again
    factory = new MockStateModelFactory_ResourceName();
    Mockito.doReturn(factory)
        .when(engine)
        .getStateModelFactory(stateModelDef, HelixConstants.DEFAULT_STATE_MODEL_FACTORY);
    handler = new HelixStateTransitionHandler(factory, stateModel, message, context, new CurrentState(resourceName));
    engine.registerStateModelFactory(stateModelDef, factory);
    task = new HelixTask(message, context, handler, executor);
    executor.scheduleTask(task);
    Assert.assertTrue(TestHelper.verify(() -> {
      return executor0.getTaskCount() == 1;
    }, TestHelper.WAIT_DURATION));
    System.out.println(TestHelper.getTestMethodName() + ": Resource name based test passed.");

    // Message Info based
    executor = new HelixTaskExecutor();
    factory = new MockStateModelFactory_MsgInfo();
    handler =
        new HelixStateTransitionHandler(factory, stateModel, message, context, new CurrentState(resourceName));
    Mockito.doReturn(factory)
        .when(engine)
        .getStateModelFactory(stateModelDef, HelixConstants.DEFAULT_STATE_MODEL_FACTORY);
    task = new HelixTask(message, context, handler, executor);
    executor.scheduleTask(task);
    Assert.assertTrue(TestHelper.verify(() -> {
      return executor2.getTaskCount() == 1;
    }, TestHelper.WAIT_DURATION));
    System.out.println(TestHelper.getTestMethodName() + ": Message Info based test passed.");

    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @Test(dataProvider = "throwableClass")
  public void testHandleThrowableErrors(Class throwable) throws InterruptedException {
    System.out.println("START " + TestHelper.getTestMethodName());
    HelixTaskExecutor executor = spy(new HelixTaskExecutor());
    doThrow(throwable).when(executor).updateStateTransitionMessageThreadPool(any(), any());

    HelixManager manager = new MockClusterManager();

    TestMessageHandlerFactory factory = new TestMessageHandlerFactory();
    for (String type : factory.getMessageTypes()) {
      executor.registerMessageHandlerFactory(type, factory);
    }
    NotificationContext changeContext = new NotificationContext(manager);

    List<Message> msgList = new ArrayList<Message>();

    // Test the case that the message are executed for the second time
    int nMsgs = 2;
    for (int i = 0; i < nMsgs; i++) {
      Message msg = new Message(factory.getMessageTypes().get(0), UUID.randomUUID().toString());
      msg.setTgtSessionId("*");
      msg.setTgtName("Localhost_1123");
      msg.setSrcName("127.101.1.23_2234");
      msg.setExecutionTimeout((i + 1) * 600);
      msg.setRetryCount(1);
      msgList.add(msg);
    }
    changeContext.setChangeType(HelixConstants.ChangeType.MESSAGE);
    executor.onMessage("someInstance", msgList, changeContext);

    Thread.sleep(1000);

    AssertJUnit.assertTrue(executor._taskMap.size() == 0);
    verify(executor, times(2)).updateStateTransitionMessageThreadPool(any(), any());
    System.out.println("END " + TestHelper.getTestMethodName());
  }

  @DataProvider(name = "throwableClass")
  public static Object[][] throwableClass() {
    return new Object[][] {
        { OutOfMemoryError.class },
        { IllegalStateException.class }
    };
  }

}
